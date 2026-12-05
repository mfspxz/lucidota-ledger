# Ledger v2 — atomic IDs, RBAC, embeddings (2026-10-11)

## Schema changes (additive only — append-only invariant intact)
- `id`: sha256 hex of canonical JSON over every field except `ts`/`seq`/`id`
  (denylist, not allowlist — new miner fields are automatically part of identity).
  Same content → same ID → idempotent writes. Computed server-side at write;
  a writer-supplied `id` is always recomputed, never trusted.
- `access`: `private` | `operator` | `shareable`. Default `private`.
- `body` (optional): full message text. Miners ledgering message bodies put
  them here; `summary` stays a one-liner, `detail` stays structured notes.

Existing 6,384 entries were NOT rewritten. Their IDs live in the sidecar
`id-index.sqlite` (id → every (file, seq) instance). 4,522 unique content-IDs;
1,862 are genuine same-content repeats (heartbeats, checks) — the idempotency
feature, not a bug. Zero sha256 collisions.

## RBAC policy (3 lines)
1. `owner` sees everything; `operator` sees operator+shareable; `shareable` sees shareable only. Missing label = private.
2. Labels are set at write time and never change (append-only); to widen access, write a new shareable entry referencing the original.
3. Enforcement is at read time: `ledger.py read --as <role>` and `ledger.py search ... --as <role>` filter; never bypass the gate.

## Embeddings
- Model: BAAI/bge-small-en-v1.5 (Qdrant ONNX quantized, 384-dim, CPU),
  at `~/workspace/ledger-upgrade/model/`. Python glue only (`embed.py`);
  everything else is deterministic.
- Vectors in `~/ledger/embeddings.sqlite` (id → float32 blob), keyed by
  atomic ID. Embed text = `body` if present, else `summary` + `detail`.
- Search: `ledger.py search "query" --as <role> --top-k 5` → cosine similarity,
  RBAC-filtered, JSON lines with id/seq/score/summary.
- Backfill: `ledger.py embed-backfill`. New writes are NOT auto-embedded
  (keeps the write path fast); miners embedding message bodies should call
  `ledger.py embed-backfill` after a batch, or embed-on-write in their lane.

## Miner guidance (message bodies from now on)
```json
{"actor": "...", "type": "chat", "summary": "one line",
 "body": "<full message text>", "access": "private",
 "verdict": "proven", "refs": ["<atomic id of parent>"]}
```
- `body` holds the ledgered message; it is what gets embedded.
- `refs` should carry atomic IDs (not seqs) — stable across rotations.
- Default `access` is `private`. Mark `shareable` only for content cleared
  to leave the vault. When in doubt, private.
- To check for an existing item before writing, recompute its ID with the
  same canonical scheme, or `ledger.py read --as owner --id <prefix>`.
