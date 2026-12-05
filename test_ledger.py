#!/usr/bin/env python3
"""Test suite for ledger.py — torn-tail discrimination (P2), writer/reader
invariant symmetry (P1), and the read-only `verify` subcommand.

Stdlib only. Run: python3 ~/ledger/test_ledger.py [-v]

All tests run against a scratch LEDGER_DIR; the real ~/ledger/*.jsonl
files are never touched.
"""
import argparse
import hashlib
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ledger


class LedgerCase(unittest.TestCase):
    def setUp(self):
        self._saved_dir = ledger.LEDGER_DIR
        self.dir = tempfile.mkdtemp(prefix="ledger-test-")
        ledger.LEDGER_DIR = self.dir
        self.path = os.path.join(self.dir, "ledger-0001.jsonl")

    def tearDown(self):
        ledger.LEDGER_DIR = self._saved_dir

    # -- helpers ------------------------------------------------------
    def seed(self, n=1):
        for i in range(n):
            ledger.append_locked({"actor": "test", "summary": f"seed {i}"})

    def raw_append(self, blob):
        with open(self.path, "ab") as f:
            f.write(blob)

    def file_bytes(self):
        with open(self.path, "rb") as f:
            return f.read()

    def file_sha(self):
        return hashlib.sha256(self.file_bytes()).hexdigest()


class TornTailWriterTests(LedgerCase):
    def test_torn_tail_unparseable_refuses_and_preserves_file(self):
        """A crash-torn partial record at the tail must STOP the writer:
        no terminating newline is written over it (no entombment), the
        append does not happen, and the file stays byte-identical."""
        self.seed(1)
        self.raw_append(b'{"actor":"test","summary":"partial rec')  # torn
        before = self.file_bytes()
        with self.assertRaises(ledger.LedgerError) as cm:
            ledger.append_locked({"actor": "test", "summary": "next"})
        msg = str(cm.exception)
        self.assertIn("ledger-0001.jsonl", msg)
        self.assertIn("byte offset", msg)
        self.assertEqual(self.file_bytes(), before,
                         "refused append must leave the file byte-identical")

    def test_torn_tail_parseable_terminates_and_appends_continue(self):
        """The documented glued-lines case: a complete record whose
        writer died before its newline. It parses, so the writer
        terminates it exactly as before and appends continue."""
        self.seed(1)
        good = {"actor": "test", "summary": "complete but unterminated",
                "seq": 2, "id": "x" * 64, "ts": "2026-01-01T00:00:00+00:00",
                "access": "private"}
        self.raw_append(json.dumps(good).encode())  # no trailing newline
        path, n, seq, _ = ledger.append_locked({"actor": "test",
                                                "summary": "third"})
        self.assertEqual(seq, 3)
        data = self.file_bytes()
        self.assertTrue(data.endswith(b"\n"))
        lines = [ln for ln in data.split(b"\n") if ln.strip()]
        self.assertEqual(len(lines), 3)
        for ln in lines:
            json.loads(ln)  # every line parses
        self.assertEqual(json.loads(lines[-1])["seq"], 3)


class ReaderDiagnosticTests(LedgerCase):
    def test_reader_diagnostic_names_file_line_and_offset(self):
        """An unparseable line must surface as a LedgerError naming the
        file, the line number, and the byte offset — not a bare
        json.JSONDecodeError traceback."""
        self.seed(1)
        line1_len = len(self.file_bytes())
        self.raw_append(b"this is not json{\n")
        self.raw_append(b'{"actor":"test","seq":3}\n')
        with self.assertRaises(ledger.LedgerError) as cm:
            list(ledger.iter_entries())
        msg = str(cm.exception)
        self.assertIn("ledger-0001.jsonl", msg)
        self.assertIn("line 2", msg)
        self.assertIn(f"byte offset {line1_len}", msg)


class VerifyTests(LedgerCase):
    def run_verify(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = ledger.cmd_verify(argparse.Namespace())
        return rc, buf.getvalue()

    def test_verify_healthy_log(self):
        self.seed(3)
        rc, out = self.run_verify()
        self.assertEqual(rc, 0, out)
        self.assertIn("HEALTHY", out)
        self.assertIn("3 entries", out)

    def test_verify_reports_entombed_bad_line_without_modifying(self):
        """The entombed shape: a complete, newline-terminated,
        unparseable line mid-file. verify reports it with line number
        and byte offset, exits nonzero, and modifies nothing."""
        self.seed(1)
        line1_len = len(self.file_bytes())
        self.raw_append(b'{"actor":"test","summary":"torn but terminated\n')
        self.raw_append(b'{"actor":"test","seq":3}\n')
        before = self.file_sha()
        rc, out = self.run_verify()
        self.assertNotEqual(rc, 0, out)
        self.assertIn("line 2", out)
        self.assertIn(f"byte offset {line1_len}", out)
        self.assertIn("DAMAGE", out)
        self.assertEqual(self.file_sha(), before,
                         "verify must never modify the ledger")


if __name__ == "__main__":
    unittest.main()
