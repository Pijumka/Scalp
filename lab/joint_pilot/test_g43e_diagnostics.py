"""Integration with HTTP streams, in-memory WSS, deterministic time and resealed raw."""
import asyncio
import json
import ssl
from unittest.mock import Mock, patch

import test_g43c_tls as tls
import test_transport as harness
from lab.joint_pilot import archive, collector, diagnostics as diag, live, protocol as p


class Minute(harness.Lab):
    run_fake = harness.Transport.run_fake

    def setUp(self):
        super().setUp()
        self.context = live.tls()
        self.starts, self.calls = [], []

    def test_interleaving_and_first_byte_before_drain(self):
        q = self.run_fake()
        rows = q["diagnostics"]["rest"]
        self.assertEqual(len(rows), 25)
        self.assertEqual(q["diagnostics"]["close_notify"]["status"], "UNAVAILABLE")
        slots = json.loads((self.out/"schedule.json").read_bytes())
        for rid, row in rows.items():
            self.assertLess(row["first_ns"], row["drain_ns"])
            self.assertIsNone(diag.durations(row)["wait_first"])
            self.assertEqual(row["body_ns"], slots[rid]["rx_ns"] + q["start_mono_ns"])
        self.assertEqual(archive.verify(self.out), q)
        code, output = self.cli("verify", "--run", self.out)
        self.assertEqual(code, 0)
        self.assertIn("TLS close_notify UNAVAILABLE", output)
        self.assertIn("bookTicker.7 phases_ns", output)

    def test_partial_timeout_skip_and_denial(self):
        q = self.run_fake(slow=True)
        rest = q["diagnostics"]["rest"]
        self.assertNotIn("bookTicker.1", rest)
        self.assertIsNone(rest["bookTicker.0"]["body_ns"])
        self.assertIsNotNone(rest["bookTicker.0"]["headers_ns"])
        self.assertEqual(archive.verify(self.out), q)
        q = self.run_fake(status=429)
        self.assertTrue(all(x["body_ns"] is None for x in q["diagnostics"]["rest"].values()))
        self.assertFalse((self.out/"SEALED").exists())

    def test_null_rest_observer_does_not_change_verdict(self):
        def fail(self, field):
            self.at = None
        with patch.object(diag.Request, "mark", fail):
            q = self.run_fake()
        self.assertEqual(q["quality"], "COMPLETE")
        self.assertEqual(list(q["diagnostics"]["rest"].values()), [None]*25)
        self.assertEqual(archive.verify(self.out), q)

    def test_resealed_diagnostic_contradictions(self):
        q = self.run_fake()
        original = self.raw()
        for i, change in enumerate((
            lambda r, n: r.pop("depth.0"),
            lambda r, n: r.update(extra=None),
            lambda r, n: r["depth.0"].update(body_ns=True),
            lambda r, n: r["depth.0"].update(body_ns=r["depth.0"]["body_ns"]-1),
            lambda r, n: r["depth.0"].update(first_ns=None),
            lambda r, n: r["depth.0"].update(start_ns=0),
            lambda r, n: r["depth.0"].update(write_ns=r["depth.0"]["drain_ns"]+1),
            lambda r, n: n.update(status="OBSERVED"),
            lambda r, n: n.update(read_ns=q["transport"]["snapshot_ns"]),
            lambda r, n: n.update(write_ns=True, status="OBSERVED"),
            lambda r, n: n.update(read_ns=q["transport"]["snapshot_ns"]+1, status="OBSERVED"),
            lambda r, n: n.update(status="NOT_OBSERVED", payload="bad"),
        )):
            with self.subTest(case=i):
                rows = original[:-1] + [json.loads(p.pack(original[-1]))]
                d = rows[-1]["data"]["diagnostics"]
                change(d["rest"], d["close_notify"])
                self.rewrite(rows)
                (self.out/"quality.json").write_bytes(p.pack(dict(q, diagnostics=d)))
                self.reseal()
                target = self.root/("invalid"+str(i))
                with self.assertRaises(ValueError) as err:
                    archive.verify(self.out)
                self.assertNotIn(str(err.exception), ("version","manifest","seal"))
                with self.assertRaises(ValueError):
                    archive.replay(self.out/"raw.jsonl", target)
                self.assertFalse((target/"SEALED").exists())


class Hooks(harness.Lab):
    def test_callback_identity_errors_and_snapshot(self):
        n = diag.Notices(lambda: 99)
        ctx = live.tls()
        n.install(ctx)
        other = object()
        obj = object()
        n.observe(obj, "read", None, 22, 1, None)
        ws = Mock()
        ws.transport.get_extra_info.return_value = obj
        n.bind(ws)
        n.observe(other, "read", None, 21, 0, None)
        n.observe(obj, "read", None, 21, 40, None)
        n.observe(obj, "write", None, 21, 0, b"private")
        n.now = lambda: 102
        n.observe(obj, "write", None, 21, 0, None)
        n.observe(obj, "read", None, 21, 0, None)
        self.assertEqual(n.snapshot(dict(ws=True, snapshot_ns=100)),
                         dict(status="OBSERVED", write_ns=99, read_ns=None))
        self.assertIsNone(n.target)

    def test_unavailable_and_occupied(self):
        n = diag.Notices(lambda: 99)
        n.install(object())
        self.assertFalse(n.armed)
        ctx = live.tls()
        def prior(*args):
            pass
        ctx._msg_callback = prior
        n.install(ctx)
        self.assertIs(ctx._msg_callback, prior)
        self.assertFalse(n.armed)
        ctx._msg_callback = None
        n.install(ctx)
        n.observe(object(), "read", None, "invalid", 0, None)
        self.assertFalse(n.armed)
        n.install(ctx)
        self.assertFalse(n.armed)

    def test_no_late_marks_or_unbound_tls(self):
        r = diag.Request(lambda: 5)
        r.done = True
        r.mark("first_ns")
        self.assertIsNone(r.snapshot({}, None)["first_ns"])
        n = diag.Notices(lambda: 100)
        n.install(live.tls())
        obj = object()
        n.observe(obj, "read", None, 22, 1, None)
        n.observe(obj, "read", None, 21, 0, None)
        n.bind(Mock())
        self.assertEqual(n.snapshot(dict(ws=True, snapshot_ns=100)),
                         dict(status="UNAVAILABLE", read_ns=None, write_ns=None))

    def test_clock_exception(self):
        def bad():
            raise RuntimeError
        r = diag.Request(bad)
        self.assertIsNone(r.snapshot({}, None))
        n = diag.Notices(bad)
        n.install(live.tls())
        obj = object()
        n.observe(obj, "read", None, 22, 1, None)
        n.observe(obj, "read", None, 21, 0, None)
        self.assertEqual(n.snapshot(dict(ws=True, snapshot_ns=10))["status"], "UNAVAILABLE")


class Integrated(harness.Lab):
    """Replace only the wire below HTTP streams and the WS upgrade."""
    def minute(self, version, mode, *, occupied=False, slow=None):
        pair = tls.contexts()
        pair[0].minimum_version = pair[0].maximum_version = version
        if occupied:
            pair[0]._msg_callback = lambda *args: None
        self.index += 1
        self.out = self.root/str(self.index)
        loop = harness.Loop()
        clock = harness.ArtificialClock(self.data, loop)
        adapter = live.Public()
        adapter.context, adapter.http_context = pair[0], live.tls()
        errors, aborted = [], []
        loop.set_exception_handler(lambda l, c: errors.append(c["message"]))
        async def open_ws(context):
            self.assertIs(context, pair[0])
            await asyncio.sleep(.05)
            ws, peer = await tls.connect(pair, clock.now, mode, 69.451911)
            self.assertTrue(peer.ready)
            ws.recv = harness.FakeSocket(self.data, False, False).recv
            return ws

        class Wire(asyncio.Transport):
            def __init__(self, protocol, rid):
                super().__init__()
                self.protocol = protocol
                self.rid = rid
                self.done = False
                self._extra["sslcontext"] = adapter.http_context

            def is_closing(self):
                return self.done

            def write(self, data):
                slot = pilot.model.plan["slots"][self.rid]
                if not data.startswith(("GET "+slot["path"]+" HTTP/1.1\r\n").encode()):
                    raise AssertionError("different request")
                event = harness.http(case.data,slot["feed"],slot["slot"],slot.get("interval"))
                payload = event["body"].encode()
                if self.rid == "bookTicker.7":
                    header = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
                    payload = b"%x\r\n"%len(payload) + payload + b"\r\n0\r\n\r\n"
                else:
                    header = b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n"%len(payload)
                self.protocol.pause_writing()
                _, drain, first, head, body = shape(self.rid)
                loop.call_later(drain, self.protocol.resume_writing)
                loop.call_later(drain+first, self.protocol.data_received, header[:1])
                loop.call_later(drain+first+head, self.protocol.data_received, header[1:])
                loop.call_later(drain+first+head+body, self.protocol.data_received, payload)

            def abort(self):
                self.done = True
                aborted.append(self.rid)
                self.protocol.connection_lost(None)

        case = self
        def shape(rid):
            return [x+(.91 if rid=="bookTicker.7" and key==slow else 0)
                    for key,x in zip(diag.PHASES,(.04,.001,.029,.002,.013))]

        async def connect(factory, host, port, **kwargs):
            self.assertEqual((host, port), (p.g2.HOST, 443))
            self.assertEqual(kwargs, dict(ssl=adapter.http_context, server_hostname=host))
            self.assertIsNone(adapter.http_context._msg_callback)
            protocol = factory()
            rid, = [k for k, v in adapter.requests.items() if v is protocol._stream_reader.trace]
            await asyncio.sleep(shape(rid)[0])
            transport = Wire(protocol, rid)
            protocol.connection_made(transport)
            return transport, protocol

        try:
            with archive.Writer(self.out) as writer, patch.object(live,"dial",open_ws), \
                    patch.object(loop,"create_connection",connect):
                pilot = collector.Pilot(writer, clock, adapter)
                q = pilot.end(loop.run_until_complete(adapter.run(pilot)))
            self.assertEqual(errors, [])
            self.assertFalse(asyncio.all_tasks(loop) or loop.signals)
            self.assertFalse(any(not h.cancelled() for h in loop._scheduled))
        finally:
            loop.close()
        self.assertCountEqual(aborted, pilot.model.slots.keys())
        self.assertFalse(q["eligible"])
        self.assertIsNone(q["effect_R"])
        self.assertEqual(archive.verify(self.out), q)
        self.assertNotIn(b"private", (self.out/"raw.jsonl").read_bytes())
        d = q["diagnostics"]
        for rid, row in d["rest"].items():
            values = diag.durations(row)
            for key, seconds in zip(diag.PHASES, shape(rid)):
                self.assertAlmostEqual(values[key], round(seconds*p.SEC), delta=10)
        return q

    def test_five_delays_both_versions_with_and_without_raw_eof(self):
        for v in (ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3):
            for slow in (None, *diag.PHASES):
                for mode in ("wait", "late_bare"):
                    with self.subTest(version=v, slow=slow, mode=mode):
                        q = self.minute(v, mode, slow=slow)
                        t = q["transport"]
                        self.assertEqual(t["reason"], "NORMAL" if mode=="wait" else "RAW_EOF")
                        self.assertEqual(q["losses"], ({"SLICE_MISSING":1} if slow else {}) |
                                         ({"CLOSE_ERROR":1} if mode=="late_bare" else {}))
                        n = q["diagnostics"]["close_notify"]
                        self.assertEqual(n["status"],"OBSERVED")
                        self.assertLessEqual(t["local_close_ns"], n["write_ns"])
                        if mode=="wait":
                            self.assertLessEqual(n["write_ns"], n["read_ns"])
                        else:
                            self.assertIsNone(n["read_ns"])

    def test_server_first_and_no_observed_alert(self):
        q = self.minute(ssl.TLSVersion.TLSv1_3, "server")
        n = q["diagnostics"]["close_notify"]
        self.assertLessEqual(n["read_ns"], n["write_ns"])
        q = self.minute(ssl.TLSVersion.TLSv1_3, "lost")
        self.assertEqual(q["diagnostics"]["close_notify"]["status"], "NOT_OBSERVED")
        self.assertEqual(q["quality"], "INCOMPLETE")

    def test_existing_callback_keeps_verdict(self):
        for mode in ("wait", "late_bare"):
            q = self.minute(ssl.TLSVersion.TLSv1_2, mode, occupied=True)
            self.assertEqual(q["diagnostics"]["close_notify"]["status"], "UNAVAILABLE")
            self.assertEqual(q["quality"], "COMPLETE" if mode=="wait" else "INCOMPLETE")
