#!/usr/bin/env python3
"""Lane H3 tests for `ledger.py append` (Estate Completion Directive).

Covers:
  1. Round-trip: CLI append -> CLI read -> hash/sequence continuity.
  2. Input forms: positional JSON, --file PATH, --file - (stdin);
     malformed JSON / non-object / missing entry all exit 2 and
     write nothing.
  3. Concurrency property: 1,000 appends from 10 concurrent worker
     processes mixing the CLI subcommand and the library call
     (append_locked via cmd_write) produce exactly seq 1..1000 —
     continuous, no duplicates, no losses, every line parseable.

All tests run against a throwaway LEDGER_DIR (env override); the real
~/ledger is never touched by this suite.
"""
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import unittest

LEDGER_PY = os.path.expanduser("~/ledger/ledger.py")
PY = sys.executable


def load_ledger_module():
    spec = importlib.util.spec_from_file_location("ledger_mod", LEDGER_PY)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class AppendCliTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ledger-h3-")
        self.env = dict(os.environ, LEDGER_DIR=self.tmp)

    def run_cli(self, *argv, stdin=None):
        return subprocess.run(
            [PY, LEDGER_PY, *argv], env=self.env, input=stdin,
            capture_output=True, text=True, timeout=120)

    def ledger_lines(self):
        path = os.path.join(self.tmp, "ledger-0001.jsonl")
        if not os.path.exists(path):
            return []
        with open(path, "r", encoding="utf-8") as f:
            return [json.loads(line) for line in f if line.strip()]

    def test_round_trip_positional(self):
        r = self.run_cli("append", '{"kind":"h3-roundtrip","n":1}')
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("ok seq=1", r.stdout)
        out = self.run_cli("read", "--as", "owner", "--seq", "1")
        self.assertEqual(out.returncode, 0, out.stderr)
        entry = json.loads(out.stdout.strip())
        self.assertEqual(entry["kind"], "h3-roundtrip")
        self.assertEqual(entry["n"], 1)
        self.assertEqual(entry["seq"], 1)
        mod = load_ledger_module()
        self.assertEqual(entry["id"], mod.canonical_id(entry))

    def test_file_and_stdin_forms(self):
        p = os.path.join(self.tmp, "entry.json")
        with open(p, "w", encoding="utf-8") as f:
            json.dump({"kind": "h3-file-form"}, f)
        r = self.run_cli("append", "--file", p)
        self.assertEqual(r.returncode, 0, r.stderr)
        r = self.run_cli("append", "--file", "-",
                         stdin='{"kind":"h3-stdin-form"}')
        self.assertEqual(r.returncode, 0, r.stderr)
        kinds = [e["kind"] for e in self.ledger_lines()]
        self.assertEqual(kinds, ["h3-file-form", "h3-stdin-form"])

    def test_rejects_bad_input_and_writes_nothing(self):
        for argv in (("append", "{not json"),
                     ("append", '["not", "an", "object"]'),
                     ("append",)):
            r = self.run_cli(*argv)
            self.assertEqual(r.returncode, 2, (argv, r.stdout, r.stderr))
        self.assertEqual(self.ledger_lines(), [])

    def test_bare_json_path_still_works(self):
        r = self.run_cli('{"kind":"h3-legacy-path"}')
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.ledger_lines()[0]["kind"], "h3-legacy-path")


WORKER_SRC = r'''
import importlib.util, json, os, subprocess, sys
spec = importlib.util.spec_from_file_location("ledger_mod", sys.argv[1])
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
worker, count = int(sys.argv[2]), int(sys.argv[3])
for i in range(count):
    entry = {"kind": "h3-concurrency", "worker": worker, "i": i}
    if i % 4 == 0:
        # CLI subcommand path (a real subprocess per append)
        r = subprocess.run(
            [sys.executable, sys.argv[1], "append", json.dumps(entry)],
            capture_output=True, text=True, timeout=120)
        assert r.returncode == 0, r.stderr
    else:
        # Library path (the same cmd_write -> append_locked)
        mod.cmd_write(dict(entry))
print("worker done", worker)
'''


class ConcurrencyPropertyTest(unittest.TestCase):
    def test_1000_mixed_appends_continuous_sequence(self):
        tmp = tempfile.mkdtemp(prefix="ledger-h3-conc-")
        env = dict(os.environ, LEDGER_DIR=tmp)
        driver = os.path.join(tmp, "worker.py")
        with open(driver, "w", encoding="utf-8") as f:
            f.write(WORKER_SRC)
        workers, per_worker = 10, 100
        procs = [
            subprocess.Popen(
                [PY, driver, LEDGER_PY, str(w), str(per_worker)],
                env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True)
            for w in range(workers)
        ]
        for p in procs:
            _, err = p.communicate(timeout=900)
            self.assertEqual(p.returncode, 0, err)
        path = os.path.join(tmp, "ledger-0001.jsonl")
        with open(path, "r", encoding="utf-8") as f:
            entries = [json.loads(line) for line in f if line.strip()]
        self.assertEqual(len(entries), workers * per_worker)
        seqs = sorted(e["seq"] for e in entries)
        self.assertEqual(seqs, list(range(1, workers * per_worker + 1)))
        seen = {(e["worker"], e["i"]) for e in entries}
        self.assertEqual(len(seen), workers * per_worker)


if __name__ == "__main__":
    unittest.main(verbosity=2)
