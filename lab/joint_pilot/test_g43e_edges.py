"""Independent G4.3e boundaries. All network and clock inputs are local doubles."""
import asyncio
from copy import deepcopy
import json
import signal
import ssl
from types import SimpleNamespace
from unittest.mock import patch

import test_g43e_diagnostics as candidate
import test_transport as harness
from lab.joint_pilot import archive, diagnostics as diag, live, protocol as p


class Evidence(harness.Lab):
    run_fake = harness.Transport.run_fake
    minute = candidate.Integrated.minute

    def setUp(self):
        super().setUp()
        self.context = live.tls()
        self.starts, self.calls = [], []

    def resealed(self, q, edits):
        original = self.raw()
        for i, (change, error) in enumerate(edits):
            with self.subTest(case=i, error=error):
                rows = original[:-1] + [deepcopy(original[-1])]
                d = rows[-1]["data"]["diagnostics"]
                change(d["rest"], d["close_notify"])
                self.rewrite(rows)
                (self.out/"quality.json").write_bytes(p.pack(q | dict(diagnostics=d)))
                self.reseal()
                target = self.root/("repeat-"+str(i))
                for check, args in ((archive.replay, (self.out/"raw.jsonl", target)),
                                    (archive.verify, (self.out,))):
                    with self.subTest(check=check.__name__):
                        if error:
                            with self.assertRaisesRegex(ValueError, error):
                                check(*args)
                            self.assertFalse((target/"SEALED").exists())
                        else:
                            self.assertEqual(check(*args), q | dict(diagnostics=d))

    def test_fragment_and_drain_can_cross_but_not_precede_write(self):
        q = self.run_fake()
        rid = "bookTicker.7"
        t = q["diagnostics"]["rest"][rid]
        self.assertEqual(t["first_ns"], t["write_ns"])
        self.assertLess(t["first_ns"], t["drain_ns"])
        self.resealed(q, [
            (lambda r, n: r[rid].update(write_ns=t["first_ns"]+1), "REST order"),
            (lambda r, n: r[rid].update(first_ns=t["drain_ns"]), None),
            (lambda r, n: r[rid].update(first_ns=t["headers_ns"]+1), "REST timestamp"),
            (lambda r, n: r[rid].update(start_ns=2**63), "REST timestamp"),
            (lambda r, n: r[rid].update(extra_ns=None), "unexpected fields"),
        ])

    def test_no_write_and_cancelled_slot_cannot_gain_late_events(self):
        last = "bookTicker.19"
        get = live.get

        async def stall_last(context, route, *args):
            if route["rid"] == last:
                await asyncio.Future()
            return await get(context, route, *args)

        with patch.object(live, "get", stall_last):
            q = self.run_fake(slow=True, hang_close=True)
        s = json.loads((self.out/"schedule.json").read_bytes())
        self.assertEqual(s[last]["state"], "UNFINISHED")
        stop = self.raw()[-2]["mono_ns"]
        self.assertLess(stop, q["transport"]["end_ns"])
        self.assertNotIn("bookTicker.1", q["diagnostics"]["rest"])
        self.resealed(q, [
            (lambda r, n: r[last].update(first_ns=stop), "REST order"),
            (lambda r, n: r[last].update(ready_ns=stop), None),
            (lambda r, n: r[last].update(ready_ns=stop+1), "REST timestamp"),
            (lambda r, n: r.update({"bookTicker.1": None}), "diagnostic requests"),
        ])

    def test_tls_write_cannot_precede_shutdown(self):
        q = self.minute(ssl.TLSVersion.TLSv1_3, "wait")
        t = q["transport"]
        call = t["transport_close_ns"]
        self.assertEqual(q["diagnostics"]["close_notify"]["write_ns"], call)
        self.resealed(q, [
            (lambda r, n: n.update(write_ns=call-1), "TLS write before shutdown"),
            (lambda r, n: n.update(write_ns=call), None),
            (lambda r, n: n.update(read_ns=t["eof_ns"]), None),
            (lambda r, n: n.update(read_ns=t["lost_ns"]+1), "TLS timestamp"),
        ])

    def test_bad_rest_clock_is_local_to_one_request(self):
        mark = diag.Request.mark
        failed = []

        def once(trace, field):
            if field == "drain_ns" and not failed:
                failed.append(trace)
                with patch.object(trace, "now", lambda: 1):
                    return mark(trace, field)
            return mark(trace, field)

        with patch.object(diag.Request, "mark", once):
            q = self.run_fake()
        self.assertEqual(q["quality"], "COMPLETE")
        rest = q["diagnostics"]["rest"]
        self.assertEqual(sum(row is None for row in rest.values()), 1)
        self.assertEqual(len(rest), 25)
        self.assertEqual(archive.verify(self.out), q)

    def test_bad_tls_clock_never_invalidates_market_data(self):
        bind = diag.Notices.bind

        def faulty(trace, ws):
            bind(trace, ws)
            trace.now = lambda: 1

        with patch.object(diag.Notices, "bind", faulty):
            q = self.minute(ssl.TLSVersion.TLSv1_2, "wait")
        self.assertEqual(q["quality"], "COMPLETE")
        self.assertEqual(q["diagnostics"]["close_notify"], diag.unavailable())

    def test_callback_after_transport_snapshot_at_same_tick(self):
        diagnostics = live.Public.diagnostics

        def late(adapter, model):
            n = adapter.notices
            self.assertTrue(n.bound and n.observations.frozen)
            self.assertEqual(n.now(), adapter.close_trace["snapshot_ns"])
            # This would be admissible on timestamp alone.
            n.observe(n.target, "read", None, 21, 0, b"private")
            n.now = lambda: 1/0
            n.observe(n.target, "write", None, 21, 0, b"private")
            return diagnostics(adapter, model)

        with patch.object(live.Public, "diagnostics", late):
            q = self.minute(ssl.TLSVersion.TLSv1_3, "lost")
        self.assertEqual(q["diagnostics"]["close_notify"],
                         dict(status="NOT_OBSERVED", read_ns=None, write_ns=None))

    def test_partial_body_then_eof_or_reset(self):
        class Partial(live.TimedReader):
            async def readexactly(self, count):
                if not self._buffer:
                    self.feed_data(b"x")
                    if reset:
                        self.set_exception(ConnectionResetError("private"))
                    else:
                        self.feed_eof()
                return await super().readexactly(count)

        for reset in (False, True):
            with self.subTest(reset=reset), patch.object(live, "TimedReader", Partial):
                q = self.run_fake(slow=True)
                self.assertEqual((q["capture"], q["quality"]), ("GET_ERROR", "INCOMPLETE"))
                t = q["diagnostics"]["rest"]["bookTicker.0"]
                self.assertIsNotNone(t["headers_ns"])
                self.assertIsNone(t["body_ns"])
                self.assertNotIn(b"private", (self.out/"raw.jsonl").read_bytes())
                self.assertEqual(archive.replay(self.out/"raw.jsonl", self.root/str(reset)), q)
                self.assertFalse((self.out/"SEALED").exists())

    def test_cancel_during_drain_and_explicit_denial(self):
        q = self.run_fake(cancel=(3.06, signal.SIGTERM))
        self.assertEqual(q["capture"], "CANCELLED")
        for t in q["diagnostics"]["rest"].values():
            self.assertIsNotNone(t["first_ns"])
            self.assertIsNone(t["drain_ns"])
            self.assertIsNone(t["body_ns"])
        self.assertEqual(archive.replay(self.out/"raw.jsonl", self.root/"cancel"), q)
        for options, full in ((dict(status=451), False), (dict(denied=True), True)):
            q = self.run_fake(**options)
            s = json.loads((self.out/"schedule.json").read_bytes())
            rid, = [k for k, v in s.items() if v["state"] == "REFUSED"]
            t = q["diagnostics"]["rest"][rid]
            self.assertIsNotNone(t["headers_ns"])
            expected = s[rid]["rx_ns"] + q["start_mono_ns"] if full else None
            self.assertEqual(t["body_ns"], expected)
            self.assertNotIn(b"private page", (self.out/"raw.jsonl").read_bytes())
            self.assertEqual(archive.replay(self.out/"raw.jsonl", self.root/("deny"+str(full))), q)

    def test_slot_seven_dispatch_preparation_and_publication(self):
        q = self.minute(ssl.TLSVersion.TLSv1_3, "late_bare", slow="headers")
        rid = "bookTicker.7"
        slot = json.loads((self.out/"schedule.json").read_bytes())[rid]
        links = map(json.loads, (self.out/"links.jsonl").read_bytes().splitlines())
        link, = [item for item in links if item.get("rid") == rid]
        r = q["diagnostics"]["rest"][rid]
        zero = q["start_mono_ns"]
        stages = (slot["late_ns"], r["start_ns"]-zero-slot["send_ns"],
                  r["write_ns"]-r["ready_ns"], *diag.durations(r).values(),
                  link["prepare_ns"]-slot["rx_ns"], link["available_ns"]-link["prepare_ns"])
        self.assertTrue(all(v >= 0 for v in stages))
        self.assertEqual(slot["due_ns"] + sum(stages), link["available_ns"])
        self.assertGreater(link["available_ns"], p.CUT)
        self.assertEqual(q["losses"], dict(SLICE_MISSING=1, CLOSE_ERROR=1))
        self.assertEqual(q["transport"]["reason"], "RAW_EOF")
        self.assertLess(len(p.pack(q["diagnostics"])), 8192)
        self.assertLess(len(p.pack(self.raw()[-1])), p.MAX_LINE)


class Limits(harness.Lab):
    def test_absolute_request_bounds_and_deadline(self):
        slot = dict(state="TIMEOUT", done_ns=105, deadline_ns=100)
        model = SimpleNamespace(slots={"r": slot}, start=dict(mono_ns=1000),
                                request_ends={"r": 1003}, stop=dict(mono_ns=1200))
        row = dict.fromkeys(diag.MARKS)
        row.update(start_ns=1003, ready_ns=1099, write_ns=1099, first_ns=1105)
        diag.check_row(row, "r", model)
        for change in (dict(start_ns=1002), dict(ready_ns=1100, write_ns=1100),
                       dict(first_ns=1106), dict(write_ns=True), dict(write_ns=1098)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                diag.check_row(row | change, "r", model)

    def test_tls_edges_and_direction_specific_bounds(self):
        t = dict(ws=True, snapshot_ns=41, lost_ns=40, eof_ns=30, transport_close_ns=20)
        n = dict(status="OBSERVED", read_ns=30, write_ns=20)
        for change in ({}, dict(read_ns=10), dict(write_ns=40)):
            diag.check_notices(n | change, 10, t)
        for change in (dict(read_ns=9), dict(read_ns=31), dict(write_ns=19), dict(write_ns=41)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                diag.check_notices(n | change, 10, t)

    def test_replaced_callback_and_malformed_alert(self):
        for fault in ("replaced", "bool", "backwards"):
            ctx, ssl_obj = live.tls(), object()
            n = diag.Notices(lambda: 20)
            n.install(ctx)
            n.observe(ssl_obj, "write", None, 22, 1, None)
            ws = SimpleNamespace(observations=SimpleNamespace(frozen=False),
                                 transport=SimpleNamespace(get_extra_info=lambda key: ssl_obj))
            n.bind(ws)
            if fault == "replaced":
                def existing(*args):
                    pass
                ctx._msg_callback = existing
            elif fault == "bool":
                n.observe(ssl_obj, "write", None, 21, False, None)
            else:
                n.observe(ssl_obj, "write", None, 21, 0, None)
                n.now = lambda: 19
                n.observe(ssl_obj, "read", None, 21, 0, None)
            self.assertEqual(n.snapshot(dict(ws=True, snapshot_ns=30)), diag.unavailable())
            if fault == "replaced":
                self.assertIs(ctx._msg_callback, existing)

    def test_independent_contexts_preserve_certificate_checks(self):
        a, b = live.tls(), live.tls()
        self.assertIsNot(a, b)
        diag.Notices(lambda: 0).install(a)
        self.assertIsNone(b._msg_callback)
        for ctx in (a, b):
            self.assertTrue(ctx.check_hostname)
            self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)
            self.assertIsNone(ctx.keylog_filename)
