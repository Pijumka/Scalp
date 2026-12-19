"""Independent G4.3a acceptance. Import via unittest discover -s lab/joint_pilot."""
from base64 import b64decode, b64encode
import json

from test_minute import Lab, archive, demo, frames, lines, p


def gap_case(ns, first=120):
    """Continuous update IDs. 20 ms queued on the left edge, 5 ms on the right."""
    data = demo.fixture()
    ws = frames(data)
    left, right = ws[first], ws[first + 8]
    left["available_ns"] = left["rx_ns"] + 20_000_000
    right["rx_ns"] = left["rx_ns"] + ns
    right["available_ns"] = right["rx_ns"] + 5_000_000
    obj = json.loads(right["body"])
    u = json.loads(left["body"])["data"]["u"]
    ts = data["start_utc_ms"] + right["rx_ns"] // 1_000_000
    obj["data"].update(pu=u, U=u + 1, E=ts - 36, T=ts - 38)
    right["body"] = json.dumps(obj)
    removed = {id(d) for d in ws[first + 1:first + 8]}
    data["deliveries"] = [d for d in data["deliveries"] if id(d) not in removed]
    return data


def set_span(row, ns):
    row.update(p.stamp(row["mono_ns"], row["utc_ns"], row["state"], row["max_error_us"], ns))


def find_frame(rows):
    return next(i for i, row in enumerate(rows) if row["type"] == "FRAME")


def future_funding(rows):
    idx = next(i for i, r in enumerate(rows)
               if r["type"] == "REPLY" and r["data"]["rid"] == "premiumIndex.0")
    row = rows[idx]
    body = json.loads(b64decode(row["data"]["body"]))
    body["time"] = row["utc_ns"] // 1_000_000 + 200
    row["data"]["body"] = b64encode(json.dumps(body).encode()).decode()
    set_span(row, 500_000_000)
    return rows[idx+1]["mono_ns"] - row["mono_ns"]


class ReceiptTimeline(Lab):
    def assert_rebuild(self, q):
        self.assertEqual(q, archive.verify(self.out))
        self.assertIs(q["eligible"], False)
        self.assertIsNone(q["effect_R"])
        self.assertEqual(q["capture"], "WINDOW_END")

    def test_exact_ns_receipt_gap_hidden_by_publication(self):
        for ns in (1_999_999_999, 2_000_000_000, 2_000_000_001):
            with self.subTest(ns=ns):
                self.data = gap_case(ns)
                q = self.sample()
                self.assert_rebuild(q)
                self.assertEqual(q["longest_silence_ns"], ns)
                self.assertEqual(q["observe"]["u"], 1086)
                self.assertEqual(q["observe"]["status"], "SYNCED")
                if ns < 2_000_000_000:
                    self.assertEqual(q["quality"], "COMPLETE")
                    self.assertEqual(q["final"]["u"], 1240)
                else:
                    self.assertEqual(q["quality"], "INCOMPLETE")
                    self.assertIsNone(q["final"]["book_sha256"])
                    self.assertEqual(q["final"]["status"], "INVALID")
                    loss = [r for r in lines(self.out/"losses.jsonl")
                            if r.get("source") == "WS_RECEIPT"]
                    self.assertEqual(len(loss), 1)
                    self.assertEqual(loss[0]["gap_ns"], ns)
                    for cmd in ("verify", "show"):
                        self.assertNotEqual(self.cli(cmd, "--run", self.out)[0], 0)

    def test_before_cut_cannot_resync(self):
        self.data = gap_case(2_000_000_000, 40)
        q = self.sample()
        self.assert_rebuild(q)
        self.assertEqual(q["quality"], "INCOMPLETE")
        for key in ("observe", "final"):
            self.assertEqual(q[key]["status"], "INVALID")
            self.assertIsNone(q[key]["u"])

    def test_tick_during_backlog(self):
        self.data = gap_case(2_010_000_000)
        # 30.120123456 + 2.01 = 32.130123456. Shift the left edge to
        # 30.000000000 and the right to 32.010000000, across the tick at 32.
        for item in frames(self.data)[120:122]:
            for key in ("rx_ns", "available_ns"):
                item[key] -= 120_123_456
            body = json.loads(item["body"])
            t = self.data["start_utc_ms"] + item["rx_ns"] // 1_000_000
            body["data"].update(E=t-36, T=t-38)
            item["body"] = json.dumps(body)
        q = self.sample()
        self.assert_rebuild(q)
        losses = lines(self.out/"losses.jsonl")
        self.assertEqual(q["quality"], "INCOMPLETE")
        self.assertEqual(losses[0]["at_ns"], 32_000_000_000)
        self.assertEqual(losses[0]["source"], "WS_RECEIPT")

    def test_disjoint_or_touching_clock_readings(self):
        self.sample()
        rows = self.raw()
        i = find_frame(rows)
        dt = rows[i+1]["mono_ns"] - rows[i]["mono_ns"]
        self.assertGreater(dt, 1)
        for extra in (-1, 0, 1):
            with self.subTest(extra=extra):
                set_span(rows[i], dt + extra)
                self.rewrite(rows)
                self.reseal()
                if extra <= 0:
                    self.assertEqual(archive.verify(self.out)["quality"], "COMPLETE")
                else:
                    with self.assertRaises(ValueError):
                        archive.verify(self.out)
                    for cmd in ("verify", "show"):
                        self.assertNotEqual(self.cli(cmd, "--run", self.out)[0], 0)

    def test_future_funding_with_overlapping_read(self):
        self.sample()
        rows = self.raw()
        dt = future_funding(rows)
        self.assertLess(dt, 10_000_000)
        self.rewrite(rows)
        target = self.root/"rebuilt"
        code, _ = self.cli("replay", "--input", self.out/"raw.jsonl", "--out", target)
        self.assertNotEqual(code, 0)
        self.assertFalse((target/"SEALED").exists())


class TimingEdges(Lab):
    """Boundaries outside the supplied vectors. Each replay uses its own profile."""

    def replay_rows(self, rows, name):
        raw = self.root/(name+".jsonl")
        raw.write_bytes(b"".join(map(p.pack, rows)))
        target = self.root/name
        q = archive.replay(raw, target)
        self.assertEqual(q, archive.verify(target))
        self.assertEqual(raw.read_bytes(), (target/"raw.jsonl").read_bytes())
        return q, target

    def test_non_overlapping_span_cannot_authorize_future_rest(self):
        self.sample()
        for rid, reason in (("premiumIndex.0", "FUNDING_AFTER_RECEIPT"),
                            ("bookTicker.7", "UNCONFIRMED_EXCHANGE_TIME")):
            for delta in (2, 3):
                for span in (0, 4_000_000):
                    name = f"{rid}-{delta}-{span}"
                    with self.subTest(case=name):
                        rows = self.raw()
                        i = next(i for i, r in enumerate(rows)
                                 if r["type"] == "REPLY" and r["data"]["rid"] == rid)
                        rx = rows[i]
                        self.assertLess(span, rows[i+1]["mono_ns"]-rx["mono_ns"])
                        set_span(rx, span)
                        body = json.loads(b64decode(rx["data"]["body"]))
                        body["time"] = rx["utc_ns"]//p.MS + delta
                        rx["data"]["body"] = b64encode(json.dumps(body).encode()).decode()
                        q, target = self.replay_rows(rows, name)
                        link = next(x for x in lines(target/"links.jsonl") if x.get("rid") == rid)
                        self.assertEqual(link["receipt_hi"], rx["utc_ns"]//p.MS + 2)
                        self.assertEqual(q["quality"], "COMPLETE" if delta == 2 else "INCOMPLETE")
                        self.assertEqual(q["losses"].get(reason, 0), int(delta > 2))

    def test_non_overlapping_prepare_span_does_not_expand_projection(self):
        self.sample()
        rows = self.raw()
        i = next(i for i, r in enumerate(rows)
                 if r["type"] == "REPLY" and r["data"]["rid"] == "bookTicker.7")
        rx, prep, pub = rows[i:i+3]
        self.assertEqual([prep["type"], pub["type"]], ["PREPARE", "PUBLISH"])
        rx["max_error_us"] = 10000
        set_span(rx, 0)
        body = json.loads(b64decode(rx["data"]["body"]))
        body["time"] = rx["utc_ns"]//p.MS + 4
        rx["data"]["body"] = b64encode(json.dumps(body).encode()).decode()
        set_span(prep, 4*p.MS)
        pub["mono_ns"] += 4*p.MS
        pub["utc_ns"] += 4*p.MS
        set_span(pub, 0)
        self.assertEqual(prep["mono_ns"]+prep["span_ns"], pub["mono_ns"])
        q, target = self.replay_rows(rows, "prepare")
        link = next(x for x in lines(target/"links.jsonl") if x.get("rid") == "bookTicker.7")
        self.assertEqual(link["projected_hi"], rx["utc_ns"]//p.MS + 3)
        self.assertGreater(link["receipt_hi"], body["time"])
        self.assertIn("UNCONFIRMED_EXCHANGE_TIME", q["losses"])

    def test_expired_at_first_sync_not_reported_synced(self):
        for buffered in (False, True):
            with self.subTest(buffered=buffered):
                self.data = demo.fixture()
                first = frames(self.data)[0]
                self.data["deliveries"] = [d for d in self.data["deliveries"]
                                           if d["kind"] != "ws" or d is first]
                first["available_ns"] = first["rx_ns"] + 2*p.SEC
                applied = first["available_ns"]
                if buffered:
                    applied += 10*p.MS
                    snap = next(d for d in self.data["deliveries"] if d.get("feed") == "depth")
                    snap["available_ns"] = applied
                q = self.sample()
                self.assertEqual(archive.verify(self.out), q)
                self.assertIsNone(q["first_sync_ns"])
                link, = [x for x in lines(self.out/"links.jsonl") if x.get("action") == "APPLIED"]
                self.assertEqual((link["status"], link["error"]), ("INVALID", "STALE"))
                loss, = [x for x in lines(self.out/"losses.jsonl") if x["reason"] == "STALE"]
                self.assertEqual(loss["source"], "WS_RECEIPT")
                self.assertEqual(loss["at_ns"], applied)
                self.assertEqual(loss["gap_ns"], applied-first["rx_ns"])

    def test_late_stop_does_not_extend_window(self):
        for ns in (1_999_999_999, 2_000_000_000, 2_000_000_001):
            with self.subTest(ns=ns):
                self.data = demo.fixture()
                ws = frames(self.data)
                last = ws[232]
                last["rx_ns"] = p.WINDOW-ns
                last["available_ns"] = last["rx_ns"] + 20*p.MS
                self.data["deliveries"] = [d for d in self.data["deliveries"]
                                           if d["kind"] != "ws" or d["rx_ns"] <= last["rx_ns"]]
                on_time = self.sample()
                rows = self.raw()
                self.assertEqual([x["type"] for x in rows[-2:]], ["STOP", "END"])
                for r in rows[-2:]:
                    r["mono_ns"] += 3*p.SEC
                    r["utc_ns"] += 3*p.SEC
                    set_span(r, 0)
                q, target = self.replay_rows(rows, f"late-{ns}")
                self.assertEqual(q["stop_dispatch_ns"], 63*p.SEC)
                self.assertEqual(q["window_ns"], p.WINDOW)
                self.assertEqual(q["final"], on_time["final"])
                stale = [x for x in lines(target/"losses.jsonl") if x["reason"] == "STALE"]
                if ns < 2*p.SEC:
                    self.assertFalse(stale)
                    self.assertEqual(q["final"]["status"], "DEPTH_RECEIPT_STALE")
                else:
                    loss, = stale
                    self.assertEqual((loss["at_ns"], loss["gap_ns"]), (p.WINDOW, ns))
                    self.assertEqual(q["final"]["status"], "INVALID")

    def test_delayed_cut_preserves_only_the_prefix(self):
        from unittest.mock import patch
        from lab.joint_pilot.collector import Pilot

        call = Pilot.call

        def postpone(pilot, at, func, *args):
            if (args == ("OBSERVE",) or func == pilot.tick) and at == pilot.zero+p.CUT:
                at += 180*p.MS
            call(pilot, at, func, *args)

        for expires_at_cut in (False, True):
            with self.subTest(expires_at_cut=expires_at_cut):
                self.data = gap_case(2*p.SEC, first=78)
                left = frames(self.data)[78]
                if expires_at_cut:
                    left["rx_ns"] = p.CUT-2*p.SEC
                    left["available_ns"] = left["rx_ns"]+20*p.MS
                    body = json.loads(left["body"])
                    t = self.data["start_utc_ms"]+left["rx_ns"]//p.MS
                    body["data"].update(E=t-36, T=t-38)
                    left["body"] = json.dumps(body)
                with patch.object(Pilot, "call", postpone):
                    q = self.sample()
                self.assertEqual(archive.verify(self.out), q)
                self.assertEqual(q["observe"]["late_ns"], 180*p.MS)
                self.assertEqual(q["final"]["status"], "INVALID")
                loss, = [x for x in lines(self.out/"losses.jsonl") if x["reason"] == "STALE"]
                if expires_at_cut:
                    self.assertEqual(loss["at_ns"], p.CUT)
                    self.assertEqual(q["observe"]["status"], "INVALID")
                else:
                    self.assertGreater(loss["at_ns"], p.CUT)
                    self.assertEqual(q["observe"]["status"], "DEPTH_RECEIPT_STALE")
                    self.assertEqual(q["observe"]["u"], 1079)

    def test_overlap_even_at_first_and_last_samples(self):
        self.sample()
        for i in (0, -2):
            rows = self.raw()
            self.assertEqual(rows[i]["mono_ns"], rows[i+1]["mono_ns"])
            set_span(rows[i], 1)
            raw = self.root/f"boundary{i}.jsonl"
            raw.write_bytes(b"".join(map(p.pack, rows)))
            target = self.root/f"attempt{i}"
            with self.assertRaisesRegex(ValueError, "overlapping clock samples"):
                archive.replay(raw, target)
            self.assertFalse((target/"SEALED").exists())
