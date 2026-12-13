"""Storage, causality and offline CLI proofs for G3."""
import hashlib
from contextlib import redirect_stderr
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from lab.trade_flow import archive
from lab.trade_flow.__main__ import main
from lab.trade_flow.flow import Invalid
from lab.trade_flow.test_flow import DEMO, encode, event, trade

# Install before the package is imported. A blocked socket is an error even if caught.
GUARD = """
import runpy, sys
def deny(name, args):
    if name.startswith('socket.'):
        sys.stderr.write('NETWORK_FORBIDDEN '+name+'\\\\n')
        raise RuntimeError('no network in G3')
sys.addaudithook(deny)
runpy.run_module('lab.trade_flow', run_name='__main__')
"""


def cli(*args):
    result = subprocess.run([sys.executable, "-B", "-c", GUARD, *map(str, args)],
                            capture_output=True, timeout=30)
    if b"NETWORK_FORBIDDEN" in result.stderr or b"Traceback" in result.stderr:
        raise AssertionError(result.stderr)
    return result


def pack(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()+b"\n"


def sha(data):
    return hashlib.sha256(data).hexdigest()


def manifest_update(root, key, data):
    path = root/"manifest.json"
    manifest = json.loads(path.read_bytes())
    manifest[key].update(bytes=len(data), sha256=sha(data))
    path.write_bytes(pack(manifest))
    (root/"COMPLETE").write_bytes((sha(path.read_bytes())+"\n").encode())


class Storage(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.root = self.base/"demo"
        self.cards = self.root/"cards"
        self.d1 = self.cards/"D1.json"

    def replay(self, data=DEMO, name="demo"):
        path = self.base/name
        archive.record(io.BytesIO(data), path)
        archive.verify(path)
        return path

    def test_06_all_prefixes_and_replaced_suffixes(self):
        self.replay()
        lines = DEMO.splitlines(keepends=True)
        for pos, raw in enumerate(lines, 1):
            row = json.loads(raw)
            if row["kind"] != "DECISION":
                continue
            name = row["payload"]["decision_id"]+".json"
            expected = (self.cards/name).read_bytes()
            prefix = b"".join(lines[:pos])
            other = []
            for n in range(pos+1, len(lines)+2):
                new = event(n, row["mono_ns"], "OPEN" if n == pos+1 else "TRADE",
                            {"connection_id": "Z"} if n == pos+1 else trade(n, "777"), g=2)
                other.append(encode(new | {"run_id": "demo-g3"}))
            for variant, data in (("prefix", prefix), ("changed", prefix+b"".join(other))):
                root = self.replay(data, variant+str(pos))
                self.assertEqual((root/"cards"/name).read_bytes(), expected)

    def test_06_published_before_next_input_and_unchanged(self):
        seen = []
        path = self.d1

        class Inspect(io.BytesIO):
            def readline(self, limit):
                if path.exists():
                    seen.append(path.read_bytes())
                return super().readline(limit)

        archive.record(Inspect(DEMO), self.root)
        self.assertEqual(len(seen), 5)  # reads of 33, 34, 35, 36 and EOF
        self.assertTrue(all(data == self.d1.read_bytes() for data in seen))

    def test_07_restart_works_without_journal_or_other_cards(self):
        self.assertEqual(cli("demo", "--out", self.root).returncode, 0)
        expected = self.d1.read_bytes()
        (self.root/"events.jsonl").rename(self.base/"unavailable")
        for name in ("D1", "D2", "D3", "D1"):
            result = cli("show", "--run", self.root, "--id", name)
            self.assertEqual((result.returncode, result.stderr), (0, b""))
            self.assertEqual(result.stdout, (self.cards/f"{name}.json").read_bytes())
        (self.cards/"D2.json").unlink()
        self.assertEqual(cli("show", "--run", self.root, "--id", "D1").stdout, expected)
        self.assertEqual(self.d1.read_bytes(), expected)
        self.assertNotEqual(cli("verify", "--run", self.root).returncode, 0)

    def test_07_duplicate_id_and_no_overwrite(self):
        extra = json.loads(DEMO.splitlines()[-1])
        extra.update(seq=37, symbol="ETHUSDT", payload={"decision_id": "D1"})
        with self.assertRaises(Invalid):
            archive.record(io.BytesIO(DEMO+encode(extra)), self.root)
        self.assertFalse((self.root/"COMPLETE").exists())
        self.assertEqual(json.loads(self.d1.read_bytes())["decision_seq"], 32)
        before = self.d1.read_bytes()
        self.assertNotEqual(cli("demo", "--out", self.root).returncode, 0)
        self.assertEqual(self.d1.read_bytes(), before)
        self.assertNotEqual(cli("show", "--run", self.root, "--id", "D1").returncode, 0)

    def test_07_id_validation_unknown_and_symlinks(self):
        self.replay()
        for bad in ("", ".", "..", "/abs", "../D1", "a/b", r"a\b", "D1\n", "a"*65, 123):
            with patch.object(archive, "metadata", side_effect=AssertionError("path accessed")):
                with self.assertRaises(Invalid):
                    archive.show(self.root, bad)
        for bad in ("unknown", "../D1"):
            self.assertNotEqual(cli("show", "--run", self.root, "--id", bad).returncode, 0)
        invalid = encode(event(1, 0, "DECISION", {"decision_id": "../../D1"}))
        with self.assertRaises(Invalid):
            archive.record(io.BytesIO(invalid), self.base/"bad")
        exported = self.base/"copy"
        self.d1.rename(exported)
        self.d1.symlink_to(exported)
        with self.assertRaises(Invalid):
            archive.show(self.root, "D1")
        with self.assertRaises(Invalid):
            archive.verify(self.root)
        self.d1.unlink()
        self.cards.rename(self.base/"elsewhere")
        self.cards.symlink_to(self.base/"elsewhere", target_is_directory=True)
        with self.assertRaises(Invalid):
            archive.show(self.root, "D1")

    def test_07_atomic_failure_at_card_index_and_marker(self):
        original = archive.write_all
        for stage in ("card", "index", "complete"):
            root = self.base/stage

            def fail(handle, data):
                filename = Path(handle.name)
                if ((stage == "card" and filename == root/"cards/.pending")
                        or (stage == "index" and filename == root/"index.jsonl")
                        or (stage == "complete" and filename == root/".pending" and len(data) == 65)):
                    handle.write(data[:3])
                    raise OSError("disk full")
                original(handle, data)

            with patch.object(archive, "write_all", fail), self.assertRaises(OSError):
                archive.record(io.BytesIO(DEMO), root)
            self.assertFalse((root/"COMPLETE").exists())
            if stage == "card":
                self.assertFalse((root/"cards/D1.json").exists())
            self.assertNotEqual(cli("verify", "--run", root).returncode, 0)
        with patch.object(archive.os, "fsync", side_effect=OSError("disk error")):
            with self.assertRaises(OSError):
                archive.record(io.BytesIO(DEMO), self.root)
            error = io.StringIO()
            with redirect_stderr(error):
                result = main(["demo", "--out", str(self.base/"cli-io")])
            self.assertNotEqual(result, 0)
            self.assertIn("disk error", error.getvalue())
            self.assertFalse((self.base/"cli-io/COMPLETE").exists())
        self.assertFalse((self.root/"COMPLETE").exists())

    def test_07_rehashed_forgery_requires_full_replay(self):
        self.replay()
        fake = json.loads(self.d1.read_bytes())
        fake["windows"]["5"]["delta_qty"] = "900"
        modified = pack(fake)
        self.d1.write_bytes(modified)
        self.assertNotEqual(cli("show", "--run", self.root, "--id", "D1").returncode, 0)
        index = self.root/"index.jsonl"
        entries = [json.loads(r) for r in index.read_bytes().splitlines()]
        entries[0].update(bytes=len(modified), sha256=sha(modified))
        index.write_bytes(b"".join(map(pack, entries)))
        manifest_update(self.root, "index", index.read_bytes())
        # Fully patched hashes are internally consistent. Only replay sees the lie.
        self.assertEqual(archive.show(self.root, "D1"), modified)
        result = cli("verify", "--run", self.root)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"seq 32: card D1 differs", result.stderr)

    def test_07_corruption_missing_extra_and_truncation(self):
        self.replay()
        for f in (self.root/"events.jsonl", self.root/"diagnostics.json", self.root/"index.jsonl",
                  self.root/"manifest.json", self.root/"COMPLETE", self.d1):
            original = f.read_bytes()
            for data in (None, original[:-9], original+b"x"):
                if data is None:
                    f.unlink()
                else:
                    f.write_bytes(data)
                with self.assertRaises((Invalid, OSError)):
                    archive.verify(self.root)
                f.write_bytes(original)
        (self.cards/"extra.json").write_bytes(self.d1.read_bytes())
        with self.assertRaises(Invalid):
            archive.verify(self.root)
        (self.cards/"extra.json").unlink()
        archive.verify(self.root)

    def test_07_recomputed_diagnostics_and_index_order(self):
        self.replay()
        path = self.root/"diagnostics.json"
        data = json.loads(path.read_bytes())
        data["symbols"]["BTCUSDT"]["events"]["accepted"] += 1
        path.write_bytes(pack(data))
        manifest_update(self.root, "diagnostics", path.read_bytes())
        with self.assertRaisesRegex(Invalid, "diagnostics differ"):
            archive.verify(self.root)
        root = self.replay(name="order")
        index = root/"index.jsonl"
        index.write_bytes(b"".join(reversed(index.read_bytes().splitlines(keepends=True))))
        manifest_update(root, "index", index.read_bytes())
        with self.assertRaisesRegex(Invalid, "index mismatch"):
            archive.verify(root)
        with self.assertRaises(Invalid):
            archive.show(root, "D1")

    def test_08_canonical_and_reproducible_in_two_directories(self):
        a = self.replay()
        b = self.replay(name="second")
        self.assertEqual((a/"events.jsonl").read_bytes(), DEMO)
        self.assertEqual((a/"index.jsonl").read_bytes(), (b/"index.jsonl").read_bytes())
        for line in (a/"index.jsonl").read_bytes().splitlines():
            entry = json.loads(line)
            card = self.cards/(entry["decision_id"]+".json")
            data = card.read_bytes()
            self.assertEqual(sha(data), entry["sha256"])
            self.assertEqual(data, (b/"cards"/card.name).read_bytes())
            self.assertEqual(data, pack(json.loads(data)))
            self.assertNotIn(b"\\u", data)
            self.assertTrue(data.endswith(b"\n"))
        for path in a.iterdir():
            if path.is_file():
                self.assertEqual(path.read_bytes(), (b/path.name).read_bytes())

    def test_10_offline_cli_and_bad_record(self):
        source = self.base/"input.jsonl"
        payload = trade(0, "0.5", Q="900", extra={"x": 1})
        original = (encode(event(1, 0, "OPEN", {"connection_id": "A"}))
                    + encode(event(2, 1, "TRADE", payload))
                    + encode(event(3, 2, "DECISION", {"decision_id": "R"})))
        source.write_bytes(original)
        self.assertEqual(cli("--help").returncode, 0)
        self.assertEqual(cli("replay", "--input", source, "--out", self.root,
                             "--queue-limit", 2).returncode, 0)
        self.assertEqual((self.root/"events.jsonl").read_bytes(), original)
        result = cli("show", "--run", self.root, "--id", "R")
        self.assertEqual(result.returncode, 0)
        self.assertEqual(json.loads(result.stdout)["cvd"], "0.5")
        self.assertEqual(cli("verify", "--run", self.root).returncode, 0)
        for args in ([], ["show", "--id", "R"], ["demo", "--out", self.root, "--net"],
                     ["replay", "--input", source, "--out", self.base/"bad", "--queue-limit", 0]):
            self.assertNotEqual(cli(*args).returncode, 0)
        for i, bad in enumerate((b"", b"x"*65537, original+b"{", original+original)):
            source.write_bytes(bad)
            root = self.base/f"bad{i}"
            result = cli("replay", "--input", source, "--out", root)
            self.assertNotEqual(result.returncode, 0)
            self.assertTrue(result.stderr)
            self.assertFalse((root/"COMPLETE").exists())
