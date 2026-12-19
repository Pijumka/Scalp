"""Faults, physical limits, and semantic corruption after recomputing hashes."""
from base64 import b64decode, b64encode
import json
from unittest.mock import patch

from test_minute import Lab, demo, frames, http, p, archive, collector


class Integrity(Lab):
    def test_tampered_cut_final_losses_schedule_and_links(self):
        for name, key in [("quality.json", "observe"), ("quality.json", "final"),
                          ("links.jsonl", None), ("losses.jsonl", None),
                          ("schedule.json", None), ("plan.json", None)]:
            with self.subTest(name=name, key=key):
                self.sample()
                path = self.out/name
                if key:
                    q = json.loads(path.read_bytes())
                    q[key]["book_sha256"] = "0"*64
                    path.write_bytes(p.pack(q))
                elif name == "links.jsonl":
                    path.write_bytes(path.read_bytes().replace(b'"receive":', b'"receive":9', 1))
                elif name.endswith(".jsonl"):
                    path.write_bytes(b"{}\n")
                else:
                    path.write_bytes(b"{}\n")
                self.reseal()
                with self.assertRaisesRegex(ValueError, "replay mismatch"):
                    archive.verify(self.out)

    def test_hidden_sixth_in_raw_after_rehash(self):
        self.sample()
        rows = self.raw()
        frame = [r for r in rows if r["type"] == "FRAME"][200]
        body = json.loads(b64decode(frame["data"]["body"]))
        self.assertEqual(body["data"]["b"][1], ["95.0", "7.25"])
        old = b64decode(frame["data"]["body"])
        frame["data"]["body"] = b64encode(old.replace(b'"7.25"', b'"7.26"')).decode()
        self.rewrite(rows)
        self.reseal()
        with self.assertRaisesRegex(ValueError, "replay mismatch quality.json"):
            archive.verify(self.out)

    def test_false_request_receipt_times_boot_and_order(self):
        def first(rows, event):
            return next(x for x in rows if x["type"] == event)

        def too_early(rows):
            r = first(rows, "REQUEST")
            s = json.loads((self.out/"plan.json").read_bytes())["slots"]["bookTicker.1"]
            r.update(data=s)

        for change in (
                lambda r: first(r, "REPLY")["data"].update(request=1),
                lambda r: first(r, "REPLY")["data"]["route"].update(slot=True),
                lambda r: first(r, "PUBLISH")["data"].update(receive=5),
                lambda r: first(r, "PUBLISH")["data"].update(prepare=1),
                lambda r: first(r, "FRAME").update(boot_id="alien"),
                lambda r: first(r, "START").update(raw_seq=True),
                lambda r: first(r, "OBSERVE").update(hi=100),
                lambda r: first(r, "OPEN").update(mono_ns=1),
                lambda r: first(r, "FRAME").update(trusted=1),
                lambda r: first(r, "STOP").update(mono_ns=1),
                lambda r: first(r, "PROFILE")["data"]["profile"].update(eligible=True),
                lambda r: first(r, "REPLY")["data"].update(body="@@@@"),
                lambda r: r.append(r[-1]), too_early):
            self.sample()
            rows = self.raw()
            change(rows)
            self.rewrite(rows)
            self.reseal()
            with self.assertRaises((ValueError, KeyError)):
                archive.verify(self.out)

    def test_truncation_extra_entry_and_symlinks(self):
        self.sample()
        raw = self.out/"raw.jsonl"
        raw.write_bytes(raw.read_bytes()[:-50])
        self.reseal()
        with self.assertRaises(ValueError):
            archive.verify(self.out)
        self.sample()
        (self.out/"unexpected").touch()
        with self.assertRaises(ValueError):
            archive.verify(self.out)
        self.sample()
        link = self.root/"alias"
        link.symlink_to(self.out)
        with self.assertRaises(OSError):
            archive.replay(link/"raw.jsonl", self.root/"new")
        with self.assertRaises(OSError):
            demo.demo(link/"new")
        raw = self.out/"raw.jsonl"
        target = self.root/"outside"
        raw.rename(target)
        raw.symlink_to(target)
        with self.assertRaises(ValueError):
            archive.verify(self.out)
        self.assertEqual(self.cli("show", "--run", self.out)[0], 1)

    def test_repeat_and_unsealed_prefix(self):
        self.sample()
        original = (self.out/"raw.jsonl").read_bytes()
        self.assertEqual(self.cli("demo", "--out", self.out)[0], 2)
        self.assertEqual((self.out/"raw.jsonl").read_bytes(), original)
        (self.out/"SEALED").unlink()
        with self.assertRaisesRegex(ValueError, "unsealed"):
            archive.verify(self.out)
        path = self.root/"partial"
        raw = self.out/"raw.jsonl"
        raw.write_bytes(b"".join(original.splitlines(True)[:-1]))
        with self.assertRaisesRegex(ValueError, "missing END"):
            archive.replay(raw, path)
        self.assertFalse((path/"SEALED").exists())

    def test_disk_failures(self):
        original = archive.Writer.write

        def fail(w, file, data):
            if w.seq == 10:
                raise OSError("no space")
            original(w, file, data)

        for ctx in (patch.object(archive.Writer, "write", fail),
                    patch.object(archive.os, "fsync", side_effect=OSError),
                    patch.object(archive.os, "rename", side_effect=OSError)):
            with ctx, self.assertRaises(OSError):
                self.sample()
            self.assertFalse((self.out/"SEALED").exists())
            self.assertTrue((self.out/"raw.jsonl").exists())
        with patch.object(p.g2, "DIRECTORY", 2*p.g2.MIB+10000):
            q = self.sample()
            self.assertEqual(q["capture"], "DISK_LIMIT")
            self.assertFalse((self.out/"SEALED").exists())

    def test_ingress_limits(self):
        for count, size, reason in [(1, p.g2.MESSAGE+1, "MESSAGE_LIMIT"),
                                    (5, p.g2.MESSAGE, "QUEUE_LIMIT"),
                                    (129, 1, "QUEUE_LIMIT")]:
            self.data = demo.fixture()
            ws = frames(self.data)
            # Stall publications, leaving only tiny replies before the burst.
            for i, d in enumerate(ws[:count]):
                d.update(body="x"*size, rx_ns=300*p.MS+i, available_ns=4*p.SEC)
            q = self.sample()
            self.assertEqual(q["capture"], reason)
            self.assertEqual(q["counts"]["local_drop"], 1)
            self.assertFalse((self.out/"SEALED").exists())
        self.data = demo.fixture()
        for d in frames(self.data)[:17]:
            d["body"] = d["body"].ljust(p.g2.MESSAGE)
        q = self.sample()
        self.assertEqual(q["capture"], "PAYLOAD_LIMIT")
        self.assertLessEqual(sum(q["payload_bytes"].values()), 16*p.g2.MIB)
        self.assertFalse((self.out/"SEALED").exists())

    def test_bounded_input(self):
        raw = self.root/"raw"
        raw.write_bytes(b" "*p.MAX_LINE+b"\n")
        with self.assertRaisesRegex(ValueError, "line limit"):
            archive.replay(raw, self.root/"size")
        with raw.open("wb") as f:
            f.truncate(p.g2.DIRECTORY+1)
        with self.assertRaisesRegex(ValueError, "bounded"):
            archive.replay(raw, self.root/"huge")
        self.assertFalse((self.root/"huge").exists())

    def test_late_start_and_missing_cut(self):
        orig = collector.Pilot.call

        planned = self.data["start_mono_ns"]

        def oversleep(self, at, func, *args):
            if func == self.check and at == planned:
                at += delay
            if args != ("OBSERVE",):
                orig(self, at, func, *args)

        with patch.object(collector.Pilot, "call", oversleep):
            delay = p.SEC
            q = self.sample()
            self.assertEqual(q["capture"], "START_MISSED")
            self.assertIsNone(q["dial_ns"])
            self.assertEqual(q["start_check_delta_ns"], p.SEC)
            delay = 999*p.MS
            q = self.sample()
            self.assertEqual(q["late_ns"], delay)
            self.assertEqual(q["window_ns"], p.WINDOW)
            delay = 0
            q = self.sample()
            self.assertIsNone(q["observe"])
            self.assertIn("NO_OBSERVATION", q["losses"])
            self.assertEqual(archive.verify(self.out)["quality"], "INCOMPLETE")

    def test_dependencies_and_hard_limits(self):
        self.assertEqual(p.g2.CONFIG.stale_ms, 2000)
        self.assertEqual(p.PROFILE["limits"]["body"], 1048576)
        self.assertEqual(p.PROFILE["limits"]["total"], 16*1048576)
        self.assertEqual(p.PROFILE["mode"], "SHADOW")
        self.assertEqual(p.PROFILE["PAPER"], "FROZEN_VALIDATION")
        self.assertIs(p.PROFILE["eligible"], False)
        self.assertIsNone(p.PROFILE["effect_R"])
