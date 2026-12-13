"""Synthetic G2 acceptance. Never connect to a real endpoint."""
import base64
from contextlib import redirect_stdout, redirect_stderr
from dataclasses import replace
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from lab.depth_capture import demo as d, protocol as p
from lab.depth_capture.__main__ import main
from lab.depth_capture.recording import Recording
from lab.depth_capture.verify import verify


def control(previous=105):
    return [d.frame("start", 0), d.diff(100, 102, 105, 101, [["100", "5"]], times=False),
            d.snapshot(times=False), d.diff(300, 109, 110, previous,
                                          [["100", "0"]], [["101", "3"]], times=False),
            d.frame("tick", 2299), d.frame("tick", 2300)]


def read_rows(path):
    return [p.decode(row) for row in path.read_bytes().splitlines()]


def rewrite(path, rows):
    path.write_bytes(b"".join(map(p.canonical, rows)))


class Pipeline(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "run"
        self.journal = self.path / "journal.jsonl"
        self.results = self.path / "results.jsonl"
        self.marker = self.path / "COMPLETE"

    def record(self, frames=None, name="run"):
        rec = Recording(self.root / name, "demo")
        info = {}
        d.play(rec, info, frames)
        rec.finish(info)
        return verify(rec.path)

    def test_control_six_rows_exact_g1_sha_and_stale(self):
        report = self.record(control())
        self.assertFalse(report["success"])
        self.assertEqual(report["reason"], "STALE")
        self.assertTrue(report["verification"]["replay_match"])
        outputs = read_rows(self.results)
        self.assertEqual(len(outputs), 6)
        g1 = [o["g1"] for o in outputs]
        self.assertEqual(p.sha(b"".join(map(p.canonical, g1))),
                         "e9219604567285ad7f6be3c72d257ae85c2fe0df0260f56cd6b06da616abc322")
        books = [row["books"][p.BTC] for row in g1]
        self.assertEqual([b["status"] for b in books],
                         ["BUFFERING"] * 2 + ["SYNCED"] * 3 + ["INVALID"])
        self.assertEqual((books[2]["u"], books[2]["last_diff_ms"]), (105, 100))
        self.assertEqual(books[2]["features"], dict(bid="100", ask="101", B="10", A="6",
                                                     spread="1", spread_bps="99.50248756",
                                                     imbalance="0.25000000"))
        self.assertEqual(books[3]["features"], dict(bid="99", ask="101", B="6", A="8",
                                                     spread="2", spread_bps="200.00000000",
                                                     imbalance="-0.14285714"))
        self.assertEqual(books[4]["available_seq"], 4)
        self.assertEqual(outputs[3]["book_sha256"], outputs[4]["book_sha256"])
        self.assertIsNone(books[5]["features"])
        self.assertIsNone(outputs[-1]["book_sha256"])

    def test_pu_gap_on_both_sides_of_snapshot(self):
        for i, buffered in enumerate((True, False)):
            frames = control(104)
            if buffered:
                frames[2:4] = [replace(frames[3], mono_ns=frames[1].mono_ns), frames[2]]
            name = str(i)
            report = self.record(frames, name)
            rows = read_rows(self.root / name / "results.jsonl")
            self.assertEqual(len(rows), 4)
            self.assertEqual(report["reason"], "PU_GAP")
            self.assertEqual(report["counters"]["chain_errors"], 1)
            self.assertIsNone(rows[-1]["g1"]["books"][p.BTC]["features"])
            self.assertIsNone(rows[-1]["book_sha256"])
            if buffered:
                self.assertTrue(all(o["book_sha256"] is None for o in rows))

    def test_bridge_endpoints_and_wait(self):
        start, first, snap = control()[:3]
        for i, (frames, status, reason) in enumerate((
                ([start, first, snap], "SYNCED", None),
                ([start, first, d.snapshot(last=106), d.diff(200, 106, 109, 1)], "SYNCED", None),
                ([start, first, d.snapshot(last=106)], "WAIT_BRIDGE", None),
                ([start, first, d.snapshot(last=101)], "INVALID", "BRIDGE_MISSED"))):
            report = self.record(frames, str(i))
            book = read_rows(self.root / str(i) / "results.jsonl")[-1]["g1"]["books"][p.BTC]
            self.assertEqual((book["status"], book["reason"]), (status, reason))
            self.assertFalse(report["success"])

    def test_demo_two_replays_and_identical_public_results(self):
        report = self.record()
        self.assertTrue(report["success"])
        self.assertEqual(verify(self.path), verify(self.path))
        self.assertEqual(report["stats"]["duration_ms"], 60000)
        self.assertEqual(report["stats"]["first_sync_ms"], 180)
        self.assertEqual(report["stats"]["synced_fraction"], 0.997)
        self.assertEqual(report["stats"]["max_diff_gap_ms"], 1000)
        self.assertEqual(report["stats"]["age_E_ms"]["mean"], 37)
        self.assertEqual(report["stats"]["ticks"], 240)
        self.assertEqual(report["disk_bytes"], sum(f.stat().st_size for f in self.path.iterdir()))
        self.assertEqual(self.path.stat().st_mode & 0o077, 0)
        rows = read_rows(self.journal)
        self.assertEqual([row["kind"] for row in rows[:5]], ["start", "ws", "ws", "ws", "rest"])
        for raw, frame in zip(rows, d.synthetic(), strict=True):
            self.assertEqual(base64.b64decode(raw["body"]), frame.body)
        self.assertTrue(self.record(name="two")["success"])
        self.assertEqual(self.results.read_bytes(), (self.root / "two/results.jsonl").read_bytes())

    def test_tied_receive_time_metadata_and_wire_bytes(self):
        frames = list(d.synthetic())[:5]
        obj = p.decode(frames[2].body)
        obj["data"].update(E=7, T=4, extra="x")
        body = b"  " + json.dumps(obj).encode() + b"\n"
        frames[2] = replace(frames[2], body=body, mono_ns=frames[1].mono_ns)
        self.record(frames)
        self.assertEqual(base64.b64decode(read_rows(self.journal)[2]["body"]), body)
        outputs = read_rows(self.results)
        self.assertEqual([o["g1"]["ms"] for o in outputs], [0, 100, 100, 160, 180])
        self.assertEqual(outputs[2]["g1"]["books"][p.BTC]["diagnostics"],
                         dict(seq=3, E=7, T=4))
        self.assertEqual(outputs[-1]["g1"]["books"][p.BTC]["u"], 112)

    def test_reject_wire_and_preserve_first_bad_body(self):
        good = p.decode(d.diff(100, 102, 105, 101).body)
        data = good["data"]
        cases = [
            (b"[]", "BAD_ENVELOPE"), (b"{", "BAD_JSON"),
            (b'{"stream":1,"stream":2}', "BAD_JSON"), (b'{"x":Infinity}', "BAD_JSON"),
            (b'{"x":NaN}', "BAD_JSON"), (b'{"code":4}', "SERVER_ERROR"),
            (p.canonical(good | {"stream": "ethusdt@depth"}), "BAD_ENVELOPE")]
        for fields, reason in ((dict(s="ETHUSDT"), "BAD_SYMBOL"), (dict(st=2), "BAD_SYMBOL"),
                               (dict(e="trade"), "BAD_EVENT"), (dict(E=True), "BAD_TIME"),
                               (dict(u=False), "BAD_DATA"), (dict(U=0), "BAD_DATA"),
                               (dict(pu=-1), "BAD_DATA"), (dict(a=[[101, "2"]]), "BAD_DATA"),
                               (dict(b=[["99", 1.3]]), "BAD_JSON"),
                               (dict(a=[["101", "NaN"]]), "BAD_DATA")):
            cases.append((p.canonical(good | {"data": data | fields}), reason))
        for i, (data, reason) in enumerate(cases):
            with self.subTest(case=i):
                report = self.record([d.frame("start", 0), d.frame("ws", 100, data),
                                      d.snapshot()], str(i))
                self.assertEqual(report["reason"], reason)
                self.assertFalse(report["success"])
                self.assertEqual(report["measurements"]["rest_requests"], 0)
                rows = read_rows(self.root / str(i) / "journal.jsonl")
                self.assertEqual(len(rows), 2)
                self.assertEqual(base64.b64decode(rows[-1]["body"]), data)

    def test_late_missing_bad_snapshot_and_missing_followup(self):
        start, first, snap = control()[:3]
        for i, (frames, reason) in enumerate((
                ([d.snapshot(ms=2100)], "STALE"),
                ([d.snapshot(ms=5100)], "REST_TIMEOUT"),
                ([d.frame("tick", 8000), d.snapshot(ms=8100)], "SYNC_TIMEOUT"),
                ([replace(snap, body=b'{"lastUpdateId":true}')], "BAD_DATA"),
                ([replace(snap, body=b'{"bids":[],"asks":[],"lastUpdateId":105}')],
                 "INSUFFICIENT_DEPTH"),
                ([replace(snap, body=b'{"bids":[["1","0"]]}')], "BAD_DATA"),
                ([snap, d.frame("tick", 60_000)], "STALE"))):
            r = self.record([start, first, *frames], str(i))
            self.assertEqual(r["reason"], reason)
            self.assertFalse(r["success"])
        incomplete = self.record([start, first, snap])
        self.assertFalse(incomplete["stats"]["followup"])
        self.assertTrue(incomplete["verification"]["replay_match"])
        self.assertFalse(incomplete["success"])

    def test_disconnect_and_clock_uncertainty(self):
        frames = control()[:4] + [d.frame("disconnect", 400), d.frame("tick", 500)]
        r = self.record(frames)
        self.assertEqual(r["reason"], "DISCONNECT")
        self.assertEqual(read_rows(self.journal)[-1]["kind"], "disconnect")
        self.assertFalse(r["verification"]["data_usable"])
        frames = list(d.synthetic())
        frames[8] = replace(frames[8], utc_ns=frames[8].utc_ns + 5*p.MS)
        self.assertIsNone(self.record(frames, "skew")["stats"]["age_E_ms"])

    def test_complete_window_is_not_sufficient(self):
        frames = [f for f in d.synthetic() if f.mono_ns < d.ORIGIN + 58_000*p.MS]
        # A silent tail crosses the stale threshold exactly at the last tick.
        frames.append(d.frame("tick", 60_000))
        r = self.record(frames)
        self.assertEqual(r["reason"], "STALE")
        self.assertTrue(r["verification"]["window_complete"])
        self.assertTrue(r["verification"]["replay_match"])
        self.assertFalse(r["verification"]["data_usable"])
        self.assertFalse(self.marker.exists())

    def test_profile_depth_and_g1_limits(self):
        def book(n):
            return dict(lastUpdateId=105,
                        bids=[[str(5000-i), "1"] for i in range(n)],
                        asks=[[str(5001+i), "1"] for i in range(n)])
        start = d.frame("start", 0)
        first = d.diff(100, 102, 105, 101)
        for n in (1000, 4096, 4097):
            snap = replace(d.snapshot(), body=p.canonical(book(n)))
            r = self.record([start, first, snap], str(n))
            if n <= 4096:
                self.assertEqual(r["stats"]["first_sync_ms"], 180)
                self.assertTrue(r["verification"]["replay_match"])
            else:
                self.assertEqual(r["reason"], "BOOK_LIMIT")
        rows = [start] + [d.diff(i, 100+i, 100+i, 99+i) for i in range(1, 66)]
        self.assertEqual(self.record(rows)["reason"], "BUFFER_LIMIT")

    def test_change_only_sixth_level(self):
        self.record()
        rows = read_rows(self.journal)
        snapshot = p.decode(base64.b64decode(rows[4]["body"]))
        snapshot["bids"][5][1] = "9"
        rows[4]["body"] = base64.b64encode(p.canonical(snapshot)).decode()
        rewrite(self.journal, rows)
        check = verify(self.path)["verification"]
        self.assertFalse(check["replay_match"])
        # G1 top-five outputs compared first and matched; only full book diverged.
        self.assertEqual((check["first_seq"], check["field"]), (5, "results.book_sha256"))

    def test_integrity_order_clock_truncation_and_version(self):
        self.record()
        manifest = self.path / "manifest.json"
        for path, pos, key, value, field in (
                (self.journal, 2, "seq", 9, "journal.seq"),
                (self.journal, 3, "mono_ns", d.ORIGIN, "mono_ns.order"),
                (self.journal, 3, "utc_ns", 1, "journal.sha256"),
                (self.journal, 2, "run_id", "x", "journal.run_id"),
                (self.journal, 2, "body", "***", "body.base64"),
                (self.results, 6, "book_sha256", "0", "results.book_sha256"),
                (manifest, 0, "format", "other", "format")):
            before = path.read_bytes()
            rows = read_rows(path)
            rows[pos][key] = value
            rewrite(path, rows)
            r = verify(self.path)
            self.assertFalse(r["success"])
            self.assertEqual(r["verification"]["field"], field)
            if path != manifest:
                self.assertEqual(r["verification"]["first_seq"], pos+1)
            path.write_bytes(before)
        for path in (self.journal, self.results, manifest, self.marker):
            before = path.read_bytes()
            path.write_bytes(before[:-11])
            self.assertFalse(verify(self.path)["success"])
            path.write_bytes(before)
        self.assertTrue(verify(self.path)["success"])

    def test_completion_required_even_for_matching_streams(self):
        self.assertFalse(verify(self.root)["success"])
        self.record()
        self.marker.unlink()
        r = verify(self.path)
        self.assertTrue(r["verification"]["replay_match"])
        self.assertFalse(r["success"])
        self.assertEqual(r["verification"]["field"], "COMPLETE")
        with redirect_stdout(StringIO()):
            self.assertNotEqual(main(["verify", "--run", str(self.path)]), 0)

    def test_integrity_of_profile_and_file_hashes(self):
        self.record()
        path = self.path / "manifest.json"
        for keys in (("profile", "config", "levels"), ("modules", "depth_replay/depth.py"),
                     ("files", "journal.jsonl", "sha256"), ("files", "results.jsonl", "size"),
                     ("files", "journal.jsonl", "lines")):
            data = p.decode(path.read_bytes())
            item = data
            for key in keys[:-1]:
                item = item[key]
            old = item[keys[-1]]
            item[keys[-1]] = 42
            path.write_bytes(p.canonical(data))
            check = verify(self.path)["verification"]
            self.assertFalse(check["replay_match"])
            self.assertIn(keys[-1], check["field"])
            item[keys[-1]] = old
            path.write_bytes(p.canonical(data))
        self.assertTrue(verify(self.path)["success"])

    def test_failed_marker_does_not_certify_the_run(self):
        with patch("lab.depth_capture.recording.os.link", side_effect=OSError("disk")):
            with self.assertRaises(OSError):
                self.record()
        self.assertFalse(self.marker.exists())
        self.assertFalse(verify(self.path)["success"])

    def test_message_queue_and_payload_limits(self):
        for i, (field, limit, sizes, reason) in enumerate((
                ("MESSAGE", 8, (9,), "MESSAGE_LIMIT"),
                ("QUEUE_COUNT", 2, (2, 2, 1), "QUEUE_LIMIT"),
                ("QUEUE_BYTES", 8, (4, 4, 1), "QUEUE_LIMIT"),
                ("PAYLOAD", 8, (3, 5, 1), "PAYLOAD_LIMIT"))):
            rec = Recording(self.root / str(i), "demo")
            rec.offer(d.frame("start", 0))
            rec.drain()
            with patch.object(p, field, limit):
                for size in sizes:
                    self.assertFalse(rec.stop_requested)
                    rec.offer(d.frame("ws", 1, b"x" * size))
                self.assertEqual(rec.reason, reason)
                self.assertEqual(rec.accepted_bytes, sum(sizes[:-1]))
                self.assertEqual(rec.rejection["bytes"], sizes[-1])
                self.assertEqual(rec.received["ws"], sum(sizes))
            rec.abort(reason)
            self.assertFalse(rec.finish({"clock_trusted": False})["verification"]["eligible"])

    def test_actual_message_and_total_byte_boundaries(self):
        rec = Recording(self.path, "demo")
        rec.offer(d.frame("start", 0))
        rec.drain()
        for i in range(16):
            frame = d.diff(i+1, 100+i, 100+i, 99+i)
            rec.offer(replace(frame, body=frame.body.ljust(p.MIB, b" ")))
            rec.drain()
            self.assertFalse(rec.stop_requested)
        rec.offer(d.frame("ws", 20, b"x"))
        rec.finish({"clock_trusted": False})
        r = verify(self.path)
        self.assertEqual(r["reason"], "PAYLOAD_LIMIT")
        self.assertEqual(r["stats"]["payload_bytes"]["ws"], 16*p.MIB)
        self.assertEqual(r["counters"]["received_bytes"]["ws"], 16*p.MIB+1)
        self.assertEqual(r["counters"]["not_committed"], 1)
        self.assertEqual(r["counters"]["rejected"]["bytes"], 1)
        self.assertTrue(r["verification"]["replay_match"])
        self.assertLess(r["disk_bytes"], p.DIRECTORY)

    def test_disk_reserve_and_write_failures(self):
        with patch.object(p, "DIRECTORY", 2*p.RESERVE + 750):
            r = self.record()
            self.assertEqual(r["reason"], "DISK_LIMIT")
            self.assertFalse(self.marker.exists())
            self.assertLess(r["disk_bytes"], p.DIRECTORY)
        for name in ("raw", "results"):
            rec = Recording(self.root / name, "demo")
            rec.offer(d.frame("start", 0))
            rec.drain()
            rec.offer(d.diff(100, 102, 105, 101))
            rec.offer(d.snapshot())
            with patch.object(getattr(rec, name), "append", side_effect=OSError("disk")):
                rec.drain()
            rec.finish({"clock_trusted": False})
            self.assertEqual(rec.reason, "WRITE_ERROR")
            self.assertEqual(rec.results.count, 1)
            self.assertFalse((rec.path / "COMPLETE").exists())
            self.assertFalse(verify(rec.path)["success"])

    def test_offline_gate_no_egress_or_overwrite(self):
        demo = ["demo", "--out", str(self.path)]
        capture = ["capture", "--out", str(self.path), "--seconds", "60"]
        with patch("socket.getaddrinfo") as dns, patch("socket.socket.connect") as connect, \
                patch("lab.depth_capture.live.capture") as live, \
                redirect_stdout(StringIO()), redirect_stderr(StringIO()):
            for args in ([], ["--help"], ["capture", "--help"], capture,
                         capture + ["--allow-public-network", "--seconds", "61"],
                         capture + ["--allow-public-network", "--url", "invalid"]):
                with self.assertRaises(SystemExit):
                    main(args)
            self.assertFalse(self.path.exists())
            self.assertEqual(main(demo), 0)
            saved = self.journal.read_bytes()
            self.assertEqual(main(["verify", "--run", str(self.path)]), 0)
            self.assertNotEqual(main(capture + ["--allow-public-network"]), 0)
            self.assertNotEqual(main(demo), 0)
            live.assert_not_called()
            dns.assert_not_called()
            connect.assert_not_called()
            self.assertEqual(self.journal.read_bytes(), saved)
