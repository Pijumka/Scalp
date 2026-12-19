"""Replay and integrity acceptance, including full rehashing of corrupted artifacts."""
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import shutil
import sys
from unittest.mock import patch

from lab.paired_shadow import bundle
from lab.paired_shadow.schema import parse, pack
from lab.joint_capture import archive, synthetic, profile
from lab.joint_capture.__main__ import main
from lab.joint_capture.test_joint import OfflineCase, item, read


def seal(folder):
    data = archive.manifest(folder)
    (folder/archive.MANIFEST).write_bytes(data)
    (folder/"COMPLETE").write_bytes(pack(dict(sha256=bundle.digest(data))))


class Files(OfflineCase):
    def setUp(self):
        super().setUp()
        self.run = self.root/"first"

    def test_jc07_repeat_read_only_and_trace(self):
        archive.record(synthetic.journal(), self.run)
        second = self.root/"second"
        archive.replay(self.run/"raw.jsonl", second)
        for f in archive.REPEATABLE:
            self.assertEqual((self.run/f).read_bytes(), (second/f).read_bytes(), f)
        before = {p: p.stat().st_mtime_ns for p in self.run.rglob("*")}
        self.assertTrue(bundle.verify(self.run/"paired").startswith("OK"))
        self.assertEqual(archive.verify(self.run), archive.verify(second))
        with patch.object(archive, "replay", side_effect=AssertionError), \
             patch.object(bundle, "calculate", side_effect=AssertionError):
            display = archive.show(self.run, "C1")
            self.assertIn("ALIGNED", display)
            self.assertIn("TARGET", display)
            self.assertIn("fund.-300", display)
            with self.assertRaises(ValueError):
                archive.show(self.run, "C2")
        self.assertEqual(before, {p: p.stat().st_mtime_ns for p in self.run.rglob("*")})
        raw, links = (read(self.run, n) for n in ("raw", "links"))
        candidate, = read(self.run, "candidates")
        self.assertEqual([6, 7, 8], candidate["observations"])
        self.assertEqual(21, candidate["decision_raw"])
        self.assertEqual([4, 5, 7, 8], [candidate[k] for k in ("scan", "ready", "price", "terminal")])
        self.assertEqual([21, 22, 25, 29, 33], [l["raw_seq"] for l in links[3:]])
        self.assertEqual([6, 9, 11], [candidate["book"][k] for k in
                                      ("start_raw", "snapshot_raw", "diff_raw")])
        for ref in candidate["sources"]["requests"] + [l["sources"]["packet"] for l in links[5:]]:
            for key, kind in [("request", "REQUEST"), ("receive", "REPLY"), ("publish", "PUBLISH")]:
                self.assertEqual(kind, raw[ref[key]-1]["type"])
        self.assertEqual("fund.-300", links[6]["sources"]["funding"]["rid"])

    def test_jc07_preserve_body_text_with_spaces_and_decimal_scale(self):
        rows = list(synthetic.journal())
        msg = item(rows, "FRAME")["data"]
        ob = json.loads(msg["body"])
        ob["data"]["b"] = [["99.00", "1.200000000000000000000000000000001"]]
        text = msg["body"] = json.dumps(ob, indent=2)
        archive.record(rows, self.run)
        self.assertEqual(text, item(read(self.run, "raw"), "FRAME")["data"]["body"])
        self.assertEqual("6.000000000000000000000000000000001",
                         read(self.run, "intents")[0]["book"]["features"]["B"])
        archive.verify(self.run)

    def test_jc08_resealed_changes_including_genuine_paired_substitute(self):
        archive.record(synthetic.journal(), self.run)
        for filename, old, new in [
                ("links.jsonl", b'"raw_seq":21', b'"raw_seq":20'),
                ("export.jsonl", b'"signal_ns":86400095000000', b'"signal_ns":86400094000000'),
                ("export.jsonl", b'"type":"READY"', b'"type":"OTHER"'),
                ("intents.jsonl", b"ACCEPT", b"FILTER_REJECT"),
                ("candidates.jsonl", b'"terminal":8', b'"terminal":7'),
                ("quality.json", b'"K":1', b'"K":2')]:
            path = self.run/filename
            data = path.read_bytes()
            self.assertIn(old, data)
            path.write_bytes(data.replace(old, new, 1))
            seal(self.run)
            with self.assertRaisesRegex(ValueError, "replay mismatch"):
                archive.verify(self.run)
            path.write_bytes(data)
        # Rebuild a fully valid paired result using a different READY. Outer raw is unchanged.
        rows = read(self.run, "export")
        rows[4]["data"]["hi"] += 1
        raw = bundle.jsonl(rows)
        other = self.root/"other"
        bundle.create(other, raw, bundle.PROTOCOL)
        bundle.verify(other)
        shutil.copytree(other, self.run/"paired", dirs_exist_ok=True)
        (self.run/"export.jsonl").write_bytes(raw)
        seal(self.run)
        with self.assertRaisesRegex(ValueError, "replay mismatch"):
            archive.verify(self.run)

    def test_jc08_forged_outcome_with_both_manifests(self):
        archive.record(synthetic.journal(), self.run)
        p = self.run/"paired"
        f = p/"outcomes.jsonl"
        outcome = parse(f.read_bytes())
        outcome["position"]["r"] = 999
        f.write_bytes(pack(outcome))
        data = pack({k: archive.digest(p/k) for k in bundle.FILES | bundle.MEASUREMENTS})
        (p/"sha256.json").write_bytes(data)
        (p/"COMPLETE").write_bytes(pack(dict(sha256=bundle.digest(data))))
        seal(self.run)
        with self.assertRaisesRegex(ValueError, "outcomes"):
            archive.verify(self.run)

    def test_jc08_extra_file_truncation_overwrite_and_after_end(self):
        archive.record(synthetic.journal(), self.run)
        with self.assertRaises(FileExistsError):
            archive.record(synthetic.journal(), self.run)
        extra = self.run/"extra"
        extra.touch()
        with self.assertRaises(ValueError):
            archive.verify(self.run)
        extra.unlink()
        data = (self.run/"raw.jsonl").read_bytes()
        (self.run/"raw.jsonl").write_bytes(data[:-1])
        seal(self.run)
        with self.assertRaisesRegex(ValueError, "LF-ended"):
            archive.verify(self.run)
        rows = list(synthetic.journal())
        for i, events in enumerate((rows[:-1], rows+[rows[-1]])):
            folder = self.root/str(i)
            with self.assertRaisesRegex(ValueError, "line .*END"):
                archive.record(events, folder)
            self.assertFalse((folder/"COMPLETE").exists())
            self.assertEqual(1, len(read(folder, "intents")))

    def test_jc08_failure_before_ack_cannot_continue(self):
        original = archive.Recorder.sync

        def fail(recorder, *names):
            if "intents" in names:
                raise OSError("failed intent sync")
            original(recorder, *names)

        with patch.object(archive.Recorder, "sync", fail), archive.Recorder(self.run) as writer:
            rows = iter(synthetic.journal())
            with self.assertRaisesRegex(OSError, "intent"):
                for r in rows:
                    writer.feed(r)
            self.assertEqual("DISPATCH", read(self.run, "raw")[-1]["type"])
            self.assertEqual({}, writer.joint.model.base.outcomes)
            with self.assertRaises(ValueError):
                writer.feed(next(rows))
            with self.assertRaises(ValueError):
                writer.finish()
        self.assertFalse((self.run/"COMPLETE").exists())

    def test_jc08_marker_failure(self):
        original = bundle.write

        def fail(path, data):
            if path.name == ".sealing":
                raise OSError("disk full")
            original(path, data)

        with patch.object(bundle, "write", fail), self.assertRaises(OSError):
            archive.record(synthetic.journal(), self.run)
        self.assertFalse((self.run/"COMPLETE").exists())
        self.assertTrue((self.run/"raw.jsonl").exists())
        with self.assertRaises(ValueError):
            archive.verify(self.run)

    def test_jc08_real_queue_bound_and_oversize_line(self):
        rows = list(synthetic.control("J1"))
        f = item(rows, "FRAME")
        prefix = rows[:rows.index(f)]
        burst = [dict(f, data=dict(f["data"], mid=f"d{i}")) for i in range(65)]
        self.bad(prefix + burst, "queue count limit")
        self.assertEqual(len(prefix)+65, len(read(self.folder, "raw")))
        first = pack(next(synthetic.journal()))
        with self.assertRaisesRegex(ValueError, "line byte limit"):
            archive.record([first, b" "*profile.LIMITS["line_bytes"]+b"\n"], self.run)
        self.assertEqual(first, (self.run/"raw.jsonl").read_bytes())
        self.assertFalse((self.run/"COMPLETE").exists())

    def test_jc08_reduced_byte_line_and_queue_caps(self):
        # Exercise failures with smaller caps, without modifying on-disk input or other modules.
        for key, size in (("raw_bytes", 2000), ("lines", 12), ("queue_bytes", 1000),
                          ("export_bytes", 800), ("run_bytes", 4096)):
            folder = self.root/key
            with patch.dict(profile.LIMITS, {key: size}), self.assertRaisesRegex(ValueError, "limit"):
                archive.record(synthetic.journal(), folder)
            self.assertFalse((folder/"COMPLETE").exists())
            self.assertGreater((folder/"raw.jsonl").stat().st_size, 0)

    def test_jc08_strict_input_and_embedded_json(self):
        for i, (k, value) in enumerate([("raw_seq", 3), ("mono_ns", 1), ("run_id", "x"),
                                        ("boot_id", "x"), ("lo", True), ("trusted", 1),
                                        ("type", "SCAN")]):
            rows = list(synthetic.journal())
            rows[1][k] = value
            with self.assertRaisesRegex(ValueError, "line 2:"):
                archive.record(rows, self.root/f"x{i}")
        for i, line in enumerate((b'\xff\n', b'{"a":1,"a":2}\n', b'{"k":NaN}\n',
                                  b'{"k":1e9999}\n', b'{"k":Infinity}\n')):
            with self.assertRaisesRegex(ValueError, "line 1:"):
                archive.record([line], self.root/f"y{i}")
        for bad in ('{"s":1,"s":2}', '[NaN]', '[1e9999]'):
            rows = list(synthetic.control("J1"))
            item(rows, "REPLY", "a.hour")["data"]["body"] = bad
            self.bad(rows, "duplicate|nonfinite")
        rows = list(synthetic.control("J1"))
        item(rows, "SIGNAL")["data"]["answer"] = 1
        self.bad(rows, "expected attempt")

    def test_jc09_cli_status_and_network_guard(self):
        with redirect_stdout(StringIO()), redirect_stderr(StringIO()) as errors:
            # Exercise the CLI guard by itself, independently of the test guard.
            with patch("lab.paired_shadow.schema._offline", 0), \
                    patch.object(archive, "record", side_effect=lambda *a: sys.audit("socket.connect", None)):
                self.assertNotEqual(0, main(["demo", "--out", str(self.run)]))
            self.assertEqual(0, main(["demo", "--out", str(self.run)]))
            self.assertEqual(0, main(["verify", "--run", str(self.run)]))
            self.assertNotEqual(0, main(["show", "--run", str(self.run), "--id", "C99"]))
            self.assertNotEqual(0, main(["demo", "--out", str(self.run)]))
            self.assertIn("offline G4.1a", errors.getvalue())
