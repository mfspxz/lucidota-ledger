#!/usr/bin/env python3
"""Append-only ledger writer/reader. Refuses writes at >=10GB (rotation rule).

v2: atomic content-derived IDs (sha256 of canonical JSON), simple RBAC
access labels (private/operator/shareable, default private), and a local
embedding sidecar for similarity search over entry bodies.

Write:  ledger.py '<json entry>'            (unchanged contract)
        ledger.py append '<json entry>' | --file PATH | --file - (stdin)
                (Lane H3: named subcommand, same single write path —
                cmd_write -> append_locked; no second writer exists)
Read:   ledger.py read --as owner|operator|shareable [--seq N] [--id HEX]
                [--grep STR] [--limit N]
Search: ledger.py search "query" --as ROLE [--top-k 5]
Admin:  ledger.py id-backfill | ledger.py embed-backfill [--limit N]
        ledger.py verify   (read-only parse/chain scan; modifies nothing)

Live mirror: after every successful local append, fires
~/workspace/system/ledger-sync.py in the background (watermarked, idempotent)
so the D1 mirror on CuteCity stays live. The 30-min cron is the backstop.
The push NEVER breaks the local append: all errors swallowed.

Telemetry (Lane B, 2026-12-01): every successful append_locked also emits
one cost/supervision event in the Abolish P1 schema (see
abolish-bureaucracy/instrumentation/INSTRUMENTATION.md). Best-effort like
the mirror: a telemetry failure writes a stderr note and NEVER breaks the
append — ledger integrity outranks metering.
"""
import argparse
import fcntl
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone

LEDGER_DIR = os.environ.get("LEDGER_DIR", os.path.expanduser("~/ledger"))
TEN_GB = 10 * 1024**3
ID_DB = os.path.join(LEDGER_DIR, "id-index.sqlite")
EMB_DB = os.path.join(LEDGER_DIR, "embeddings.sqlite")
EMBED_MODEL = "BAAI/bge-small-en-v1.5-onnx-Q"
EMBED_DIM = 384

# Assigned fields are excluded from identity; EVERYTHING else a writer puts
# on the entry is content (denylist, not allowlist — future-proof for miners
# adding new fields like text/chat_id/body).
ASSIGNED_FIELDS = {"ts", "seq", "id"}

ACCESS_LEVELS = {"private": 0, "operator": 1, "shareable": 2}
ROLE_CLEARANCE = {"owner": 0, "operator": 1, "shareable": 2}


class LedgerError(Exception):
    """Fatal ledger integrity problem. The message always names the
    file, and where applicable the line number and byte offset, so a
    failure is diagnosable without a traceback."""


def canonical_id(entry):
    """Atomic content-derived ID: sha256 over canonical JSON of content
    fields. Same content -> same ID (idempotent writes for miners).
    ts/seq/id excluded: they disambiguate instances, not content."""
    content = {k: v for k, v in entry.items() if k not in ASSIGNED_FIELDS}
    blob = json.dumps(content, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def can_see(role, access):
    """RBAC: owner sees all; operator sees operator+shareable;
    shareable sees shareable only. Missing label defaults to private."""
    lvl = ACCESS_LEVELS.get(access or "private", 0)
    return lvl >= ROLE_CLEARANCE[role]


def _s(v):
    if v is None:
        return ""
    return v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)


def embed_text_of(entry):
    body = entry.get("body")
    if body:
        return _s(body)
    return _s(entry.get("summary")) + "\n" + _s(entry.get("detail"))


# ---------- storage ----------

def _unterminated_tail(fd, size):
    """(offset, bytes) of the final unterminated line: everything after
    the last newline in the file (the whole file if it has none)."""
    pos = size
    while pos > 0:
        start = max(0, pos - 65536)
        buf = os.pread(fd, pos - start, start)
        idx = buf.rfind(b"\n")
        if idx != -1:
            off = start + idx + 1
            return off, os.pread(fd, size - off, off)
        pos = start
    return 0, os.pread(fd, size, 0)


def _emit_append_telemetry(entry, seq, path, wall_s, cpu_s):
    """Emit one P1-schema event for a completed append (Lane B).

    Guarded exactly like the live mirror: any failure is a stderr note,
    never an append failure. The emitter is the single canonical
    implementation (abolish-bureaucracy/instrumentation/instrument.py);
    no second schema lives here.
    """
    try:
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "abolish_instrument",
            os.path.expanduser(
                "~/workspace/abolish-bureaucracy/instrumentation/instrument.py"))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        ins = mod.Instrument(
            task_id=os.environ.get("ABOLISH_TASK_ID", "ledger-append"),
            entry_point="ledger/ledger.py", tier="L1")
        ins.emit("append", kind="event", outcome="verified",
                 wall_s=round(wall_s, 6), cpu_s=round(cpu_s, 6),
                 ledger_seq=seq, ledger_file=os.path.basename(path),
                 entry_kind=entry.get("kind"), entry_actor=entry.get("actor"))
    except Exception as ex:  # telemetry must never break the ledger
        sys.stderr.write(f"ledger telemetry emit failed: {ex}\n")


def append_locked(entry):
    """Pick the active ledger file, assign seq, and append — all under an
    exclusive flock. Without this, concurrent agents race the line-count
    and mint duplicate seq numbers (proven under fleet bursts)."""
    _t0, _c0 = time.perf_counter(), time.process_time()
    n = 1
    while True:
        path = os.path.join(LEDGER_DIR, f"ledger-{n:04d}.jsonl")
        with open(path, "a+") as f:  # O_APPEND: writes always land at end
            fcntl.flock(f.fileno(), fcntl.LOCK_EX)
            try:
                if os.path.getsize(path) >= TEN_GB:
                    n += 1
                    continue
                f.seek(0)
                seq = sum(1 for _ in f) + 1
                # Heal an unterminated tail before appending: a prior raw
                # or interrupted append may have left the last record
                # without its trailing newline. Terminating it preserves
                # that record's bytes exactly and stops this append from
                # gluing onto it (the torn-line defect class repaired
                # 2026-11-27: lines 22666/22753/22755/22797 held two
                # complete records each). The line count above already
                # counts an unterminated tail as one line, so seq is
                # unaffected.
                #
                # But termination is only safe when the tail is a
                # COMPLETE record that lost its newline. If the tail
                # does not parse, it is a crash-torn partial record, and
                # terminating it would entomb it as a permanent
                # unparseable line that crashes every later full read.
                # So: parse-check the tail first. Parses -> terminate as
                # above. Does not parse -> STOP, write nothing, and say
                # exactly where the damage is; the torn bytes stay
                # byte-preserved for a receipted lossless repair.
                size_now = os.fstat(f.fileno()).st_size
                if size_now > 0 and \
                        os.pread(f.fileno(), 1, size_now - 1) != b"\n":
                    tail_off, tail = _unterminated_tail(f.fileno(), size_now)
                    try:
                        json.loads(tail.decode("utf-8"))
                    except (UnicodeDecodeError, json.JSONDecodeError) as ex:
                        raise LedgerError(
                            f"{path}: unterminated tail at byte offset "
                            f"{tail_off} does not parse ({ex}); refusing "
                            f"to append — the torn record is left "
                            f"byte-preserved; run `ledger.py verify` and "
                            f"repair losslessly before appending")
                    f.write("\n")
                    f.flush()
                entry.setdefault("access", "private")
                entry["id"] = canonical_id(entry)  # atomic ID, always recomputed
                entry.setdefault("ts", datetime.now(timezone.utc).isoformat())
                entry["seq"] = seq
                f.write(json.dumps(entry) + "\n")
                f.flush()
                os.fsync(f.fileno())
                _emit_append_telemetry(entry, seq, path,
                                       time.perf_counter() - _t0,
                                       time.process_time() - _c0)
                return path, n, seq, os.path.getsize(path)
            finally:
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)


def id_db():
    os.makedirs(LEDGER_DIR, exist_ok=True)
    c = sqlite3.connect(ID_DB)
    # Composite key: one content-ID can have many instances (same body
    # written at different times). Every instance is indexed.
    c.execute("CREATE TABLE IF NOT EXISTS ids("
              "id TEXT, file TEXT, seq INT, PRIMARY KEY(id, seq))")
    return c


def index_id(item_id, fname, seq):
    c = id_db()
    try:
        c.execute("INSERT OR IGNORE INTO ids(id, file, seq) VALUES (?,?,?)",
                  (item_id, fname, seq))
        c.commit()
    finally:
        c.close()


def emb_db():
    os.makedirs(LEDGER_DIR, exist_ok=True)
    c = sqlite3.connect(EMB_DB)
    c.execute("CREATE TABLE IF NOT EXISTS embeddings("
              "id TEXT PRIMARY KEY, model TEXT, dim INT, vec BLOB)")
    return c


def iter_entries(files=None):
    """Yield (file, entry) for every ledger row, oldest first.

    An unparseable line raises LedgerError naming the file, the line
    number, and the byte offset — never a bare JSONDecodeError whose
    traceback says neither where the damage is nor in which file."""
    if files is None:
        files = sorted(f for f in os.listdir(LEDGER_DIR)
                       if f.startswith("ledger-") and f.endswith(".jsonl"))
    for fname in files:
        path = os.path.join(LEDGER_DIR, fname)
        with open(path, "rb") as f:
            offset = 0
            for lineno, raw in enumerate(f, 1):
                line_off = offset
                offset += len(raw)
                line = raw.decode("utf-8", errors="replace").strip()
                if not line:
                    continue
                try:
                    yield fname, json.loads(line)
                except json.JSONDecodeError as ex:
                    raise LedgerError(
                        f"{path}: line {lineno} at byte offset "
                        f"{line_off}: unparseable JSON ({ex})") from ex


# ---------- commands ----------

def cmd_append(args):
    """`ledger.py append` — the named-subcommand form of the bare-JSON
    write path. Thin by construction: it only loads the entry and hands
    it to cmd_write, which is the one call into append_locked. There is
    no second write path (Lane H3, Estate Completion Directive)."""
    raw = None
    if args.file:
        if args.file == "-":
            raw = sys.stdin.read()
        else:
            with open(args.file, "r", encoding="utf-8") as f:
                raw = f.read()
    elif args.entry is not None:
        raw = args.entry
    else:
        print("usage: ledger.py append '<json entry>' | --file PATH | "
              "--file -", file=sys.stderr)
        sys.exit(2)
    try:
        entry = json.loads(raw)
    except json.JSONDecodeError:
        print("ledger.py append: entry is not valid JSON",
              file=sys.stderr)
        sys.exit(2)
    if not isinstance(entry, dict):
        print("ledger.py append: entry must be a JSON object",
              file=sys.stderr)
        sys.exit(2)
    cmd_write(entry)


def cmd_write(entry):
    path, n, seq, size = append_locked(entry)
    index_id(entry["id"], f"ledger-{n:04d}.jsonl", seq)
    print(f"ok seq={seq} id={entry['id'][:16]} file=ledger-{n:04d}.jsonl size={size}")
    # Live mirror: best-effort background push to D1. Never breaks local append.
    # Throttled: at most one spawn per 90s (D1 read-budget defense 2026-10-07 —
    # per-append spawning during agent-fleet bursts was a suspected contributor
    # to the 5M row-read blowout; the 30-min cron remains the backstop).
    try:
        sync = os.path.expanduser("~/workspace/system/ledger-sync.py")
        throttle = "/tmp/ledger-sync-throttle"
        now_t = time.time()
        try:
            last = float(open(throttle).read().strip())
        except (OSError, ValueError):
            last = 0
        if os.path.exists(sync) and now_t - last >= 90:
            with open(throttle, "w") as f:
                f.write(str(now_t))
            subprocess.Popen(
                [sys.executable, sync],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                stdin=subprocess.DEVNULL, start_new_session=True)
    except Exception:
        pass


def cmd_read(args):
    role = args.as_role
    if role not in ROLE_CLEARANCE:
        print(f"unknown role: {role}", file=sys.stderr)
        sys.exit(2)
    shown = 0
    for fname, e in iter_entries():
        if not can_see(role, e.get("access")):
            continue
        if args.seq is not None and e.get("seq") != args.seq:
            continue
        if args.id and not e.get("id", "").startswith(args.id):
            continue
        if args.grep:
            blob = json.dumps(e, ensure_ascii=False).lower()
            if args.grep.lower() not in blob:
                continue
        print(json.dumps(e, ensure_ascii=False))
        shown += 1
        if args.limit and shown >= args.limit:
            break


def cmd_search(args):
    role = args.as_role
    if role not in ROLE_CLEARANCE:
        print(f"unknown role: {role}", file=sys.stderr)
        sys.exit(2)
    if not os.path.exists(EMB_DB):
        print("no embeddings yet: run `ledger.py embed-backfill` first",
              file=sys.stderr)
        sys.exit(3)
    sys.path.insert(0, os.path.expanduser("~/workspace/ledger-upgrade"))
    from embed import embed_one
    import numpy as np
    q = embed_one(args.query)
    c = sqlite3.connect(EMB_DB)
    rows = c.execute("SELECT id, vec FROM embeddings").fetchall()
    c.close()
    if not rows:
        print("no embeddings yet: run `ledger.py embed-backfill` first",
              file=sys.stderr)
        sys.exit(3)
    ids = [r[0] for r in rows]
    mat = np.vstack([np.frombuffer(r[1], dtype=np.float32) for r in rows])
    sims = mat @ q
    order = np.argsort(-sims)
    # entry lookup by id for RBAC + display
    by_id = {}
    for _, e in iter_entries():
        eid = e.get("id")
        if eid:
            by_id[eid] = e
    out = 0
    for i in order[:args.top_k * 4]:  # oversample, RBAC may filter
        eid = ids[i]
        e = by_id.get(eid)
        if e is None or not can_see(role, e.get("access")):
            continue
        print(json.dumps({
            "id": eid, "seq": e.get("seq"), "score": round(float(sims[i]), 4),
            "access": e.get("access", "private"),
            "summary": e.get("summary"),
            "ts": e.get("ts"),
        }, ensure_ascii=False))
        out += 1
        if out >= args.top_k:
            break


def cmd_id_backfill(args):
    c = id_db()
    total, seen = 0, set()
    dup = 0
    for fname, e in iter_entries():
        eid = canonical_id(e)
        total += 1
        if eid in seen:
            dup += 1
        seen.add(eid)
        c.execute("INSERT OR IGNORE INTO ids(id, file, seq) VALUES (?,?,?)",
                  (eid, fname, e.get("seq")))
    c.commit()
    c.close()
    print(json.dumps({"entries": total, "unique_ids": len(seen),
                      "content_dupes": dup, "collisions": "none (sha256)"}))


def cmd_embed_backfill(args):
    sys.path.insert(0, os.path.expanduser("~/workspace/ledger-upgrade"))
    from embed import embed
    import numpy as np
    c = emb_db()
    have = {r[0] for r in c.execute("SELECT id FROM embeddings").fetchall()}
    todo = []
    for _, e in iter_entries():
        eid = e.get("id") or canonical_id(e)
        if eid not in have:
            todo.append((eid, embed_text_of(e)))
    done = 0
    for i in range(0, len(todo), 32):
        chunk = todo[i:i + 32]
        vecs = embed([t for _, t in chunk])
        for (eid, _), v in zip(chunk, vecs):
            c.execute("INSERT OR REPLACE INTO embeddings(id, model, dim, vec)"
                      " VALUES (?,?,?,?)",
                      (eid, EMBED_MODEL, EMBED_DIM, v.astype(np.float32).tobytes()))
        c.commit()
        done += len(chunk)
        if args.limit and done >= args.limit:
            break
        print(f"embedded {done}/{len(todo)}", file=sys.stderr)
    c.close()
    print(json.dumps({"embedded": done, "remaining": len(todo) - done}))


def scan_ledger_file(path):
    """Read-only integrity scan of one ledger file: the parse state of
    every line, plus chain observations (seq continuity among
    seq-bearing entries, entries with no seq, stored ids that no longer
    recompute to canonical_id — pre-v2 historical drift). Modifies
    nothing; reports every problem found, not just the first."""
    rep = {"lines": 0, "entries": 0, "problems": [], "missing_seq": 0,
           "seq_discontinuities": [], "id_mismatches": 0,
           "unterminated_tail": False}
    last_seq = None
    size = 0
    with open(path, "rb") as f:
        offset = 0
        for raw in f:
            rep["lines"] += 1
            line_off = offset
            offset += len(raw)
            line = raw.decode("utf-8", errors="replace").strip()
            if not line:
                continue
            rep["entries"] += 1
            try:
                e = json.loads(line)
            except json.JSONDecodeError as ex:
                rep["problems"].append(
                    f"line {rep['lines']} at byte offset {line_off}: "
                    f"unparseable JSON ({ex})")
                continue
            if not isinstance(e, dict):
                rep["problems"].append(
                    f"line {rep['lines']} at byte offset {line_off}: "
                    f"not a JSON object")
                continue
            seq = e.get("seq")
            if isinstance(seq, int):
                if last_seq is not None and seq != last_seq + 1:
                    rep["seq_discontinuities"].append(
                        f"line {rep['lines']}: seq {seq} follows {last_seq}")
                last_seq = seq
            else:
                rep["missing_seq"] += 1
            if e.get("id") != canonical_id(e):
                rep["id_mismatches"] += 1
        size = offset
    if size > 0:
        with open(path, "rb") as f:
            f.seek(-1, os.SEEK_END)
            rep["unterminated_tail"] = f.read(1) != b"\n"
    return rep


def cmd_verify(args):
    """Whole-ledger read-only scan. Exit 0 when every line parses;
    exit 5 when parse damage is found. Either way, nothing is
    modified — the report is the input a lossless-repair receipt
    needs (file, line, byte offset for every bad line)."""
    files = sorted(f for f in os.listdir(LEDGER_DIR)
                   if f.startswith("ledger-") and f.endswith(".jsonl"))
    damage = 0
    for fname in files:
        rep = scan_ledger_file(os.path.join(LEDGER_DIR, fname))
        print(f"{fname}: {rep['entries']} entries, {rep['lines']} lines, "
              f"{len(rep['problems'])} unparseable, "
              f"{rep['missing_seq']} missing seq, "
              f"{len(rep['seq_discontinuities'])} seq discontinuities, "
              f"{rep['id_mismatches']} id mismatches"
              + (", final line unterminated"
                 if rep["unterminated_tail"] else ""))
        for p in rep["problems"]:
            print(f"  DAMAGE {p}")
        for d in rep["seq_discontinuities"][:10]:
            print(f"  chain {d}")
        if len(rep["seq_discontinuities"]) > 10:
            print(f"  chain ... and "
                  f"{len(rep['seq_discontinuities']) - 10} more")
        damage += len(rep["problems"])
    if damage:
        print(f"verify: DAMAGE — {damage} unparseable line(s); "
              f"nothing modified")
        return 5
    print("verify: HEALTHY — every line parses; chain observations "
          "above; nothing modified")
    return 0


def main():
    if len(sys.argv) > 1 and sys.argv[1].strip().startswith("{"):
        try:
            entry = json.loads(sys.argv[1])
        except json.JSONDecodeError:
            print("usage: ledger.py '<json entry>'", file=sys.stderr)
            sys.exit(2)
        os.makedirs(LEDGER_DIR, exist_ok=True)
        try:
            cmd_write(entry)
        except LedgerError as ex:
            print(f"ledger.py: {ex}", file=sys.stderr)
            sys.exit(4)
        return
    p = argparse.ArgumentParser(prog="ledger.py")
    sub = p.add_subparsers(dest="cmd", required=True)

    a = sub.add_parser("append")
    a.add_argument("entry", nargs="?", default=None,
                   help="entry as a JSON object string")
    a.add_argument("--file", default=None,
                   help="read the entry JSON from PATH ('-' = stdin)")

    r = sub.add_parser("read")
    r.add_argument("--as", dest="as_role", required=True,
                   choices=list(ROLE_CLEARANCE))
    r.add_argument("--seq", type=int, default=None)
    r.add_argument("--id", default=None)
    r.add_argument("--grep", default=None)
    r.add_argument("--limit", type=int, default=0)

    s = sub.add_parser("search")
    s.add_argument("query")
    s.add_argument("--as", dest="as_role", required=True,
                   choices=list(ROLE_CLEARANCE))
    s.add_argument("--top-k", type=int, default=5)

    sub.add_parser("id-backfill")
    e = sub.add_parser("embed-backfill")
    e.add_argument("--limit", type=int, default=0)

    sub.add_parser("verify")

    args = p.parse_args()
    os.makedirs(LEDGER_DIR, exist_ok=True)
    try:
        if args.cmd == "append":
            cmd_append(args)
        elif args.cmd == "read":
            cmd_read(args)
        elif args.cmd == "search":
            cmd_search(args)
        elif args.cmd == "id-backfill":
            cmd_id_backfill(args)
        elif args.cmd == "embed-backfill":
            cmd_embed_backfill(args)
        elif args.cmd == "verify":
            sys.exit(cmd_verify(args))
    except LedgerError as ex:
        print(f"ledger.py: {ex}", file=sys.stderr)
        sys.exit(4)


if __name__ == "__main__":
    main()
