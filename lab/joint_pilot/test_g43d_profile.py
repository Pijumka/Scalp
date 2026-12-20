"""Contradictions inside one WSS profile, even with a recomputed summary and seal."""
from asyncio.sslproto import _SSLProtocolTransport
from unittest.mock import patch

import test_g43c_tls as tls
from lab.joint_pilot import archive, closing, live, protocol as p


class CloseProfile(tls.harness.Lab):
    run_fake = tls.harness.Transport.run_fake
    collect = tls.TlsArchive.collect

    @classmethod
    def setUpClass(cls):
        cls.pair = tls.contexts()

    def setUp(self):
        super().setUp()
        self.starts, self.calls = [], []
        self.context = live.tls()

    def check_resealed(self, q, *, expected, **changes):
        rows = self.raw()
        self.assertEqual(rows[0]["data"]["profile"], p.PROFILE)
        self.assertTrue(p.PROFILE["ws"].startswith("wss://"))
        trace = dict(q["transport"], **changes)
        rows[-1]["data"].update(close="OK", transport=trace)
        q.update(quality="COMPLETE", losses={}, close="OK", transport=trace)
        self.rewrite(rows)
        (self.out/"quality.json").write_bytes(p.pack(q))
        (self.out/"losses.jsonl").write_bytes(b"")
        self.reseal()
        target = self.root/"repeat"
        for check, args in ((archive.replay, (self.out/"raw.jsonl", target)),
                            (archive.verify, (self.out,))):
            with self.subTest(check=check.__name__):
                with self.assertRaisesRegex(ValueError, expected) as err:
                    check(*args)
                self.assertNotIn(str(err.exception), ("version", "profile", "manifest", "seal"))
                self.assertFalse((target/"SEALED").exists())

    def test_loss_without_eof_cannot_be_promoted_by_tls_downgrade(self):
        q = self.collect("lost")
        self.assertEqual((q["quality"], q["close"], q["transport"]["reason"]),
                         ("INCOMPLETE", "CLOSE_ERROR", "NO_TLS_EOF"))
        self.assertIsNone(q["transport"]["eof_ns"])
        self.assertTrue(q["transport"]["waiter_ready"])
        self.check_resealed(q, tls=False, reason="NORMAL", expected="WSS requires TLS")

    def test_server_first_cannot_downgrade_tls(self):
        q = self.collect("server")
        self.assertEqual(q["quality"], "COMPLETE")
        self.assertIsNone(q["transport"]["gate"])
        self.check_resealed(q, tls=False, expected="WSS requires TLS")

    def test_server_first_cannot_omit_transport_close(self):
        q = self.collect("server")
        self.assertEqual(q["quality"], "COMPLETE")
        self.assertIsNotNone(q["transport"]["transport_close_ns"])
        self.assertEqual(closing.reason(q["transport"] | dict(transport_close_ns=None)),
                         "NO_TRANSPORT_CLOSE")
        self.check_resealed(q, transport_close_ns=None, expected="close verdict")

    def test_client_first_cannot_send_before_tasks(self):
        q = self.collect("wait")
        t = q["transport"]
        self.assertEqual(q["quality"], "COMPLETE")
        self.assertLess(t["sent_ns"], t["received_ns"])
        self.check_resealed(q, sent_ns=t["tasks_done_ns"] - 1, expected="client Close before tasks")

    def test_equal_local_frames_cannot_move_before_tasks(self):
        q = self.collect("crossed")
        t = q["transport"]
        self.assertIs(t["received_first"], False)
        self.assertEqual(t["sent_ns"], t["received_ns"])
        early = t["tasks_done_ns"] - 1
        self.check_resealed(q, sent_ns=early, received_ns=early, expected="client Close before tasks")

    def test_resealed_reversed_order(self):
        q = self.collect("server")
        self.assertLess(q["transport"]["sent_ns"], q["transport"]["received_ns"])
        self.check_resealed(q, received_first=True, expected="Close order")

    def test_no_ws_prefix_stays_diagnostic(self):
        for problem, reason in (("tls", "TLS_ERROR"), ("hang", "WS_TIMEOUT")):
            with self.subTest(problem=problem):
                q = self.run_fake(problem=problem)
                t = q["transport"]
                self.assertEqual((q["capture"], q["quality"], t["reason"]),
                                 (reason, "INCOMPLETE", "NO_WS"))
                self.assertEqual((t["ws"], t["tls"], t["received_first"]), (False, False, None))
                target = self.root/problem
                self.assertEqual(archive.replay(self.out/"raw.jsonl", target), q)
                for path in (self.out, target):
                    self.assertFalse((path/"SEALED").exists())
                    with self.assertRaisesRegex(ValueError, "unsealed prefix"):
                        archive.verify(path)

    def test_unavailable_direction_is_not_inferred_from_time(self):
        class NoOrder(tls.harness.FakeSocket):
            async def close(self):
                await super().close()
                del self.protocol.close_rcvd_then_sent

        with patch.object(tls.harness, "FakeSocket", NoOrder):
            q = self.run_fake()
        t = q["transport"]
        self.assertEqual((q["quality"], q["close"], t["reason"]),
                         ("INCOMPLETE", "CLOSE_ERROR", "EVIDENCE_ERROR"))
        self.assertIsNone(t["received_first"])
        self.assertEqual(archive.verify(self.out), q)


class Boundaries(tls.harness.Lab):
    run_case = tls.Shutdown.run_case

    @classmethod
    def setUpClass(cls):
        cls.pair = tls.contexts()

    def validate(self, t, **changes):
        trace = t | changes
        trace["reason"] = closing.reason(trace)
        stop = dict(mono_ns=t["start_ns"], span_ns=0, data=dict(reason=t["stop_reason"]))
        end = dict(mono_ns=t["end_ns"], data=dict(close=closing.outcome(trace)))
        closing.check(trace, stop, end, True, True)

    def test_peer_and_local_equal_times_have_opposite_order(self):
        for args, first in ((dict(before=400*tls.MS), True), (dict(mode="crossed"), False)):
            with self.subTest(args=args):
                verdict, t, _ = self.run_case(**args)
                self.assertEqual(verdict, "OK")
                self.assertEqual(t["sent_ns"], t["received_ns"])
                self.assertIs(t["received_first"], first)
                self.assertEqual(t["sent_ns"] < t["tasks_done_ns"], first)
                for invalid in (None, 0, 1, "true"):
                    with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "Close order"):
                        self.validate(t, received_first=invalid)

    def test_early_echo_and_drain_boundaries(self):
        _, t, _ = self.run_case("server", before=400*tls.MS)
        self.validate(t, sent_ns=t["received_ns"]+1)
        with self.assertRaisesRegex(ValueError, "Close drain before tasks"):
            self.validate(t, drain_ns=t["tasks_done_ns"]-1)
        with self.assertRaisesRegex(ValueError, "client Close before tasks"):
            self.validate(t, received_first=False)
        with self.assertRaisesRegex(ValueError, "Close echo code"):
            self.validate(t, received=1001)

    def test_local_send_boundary_with_and_without_reply(self):
        for delay in (10, None):
            _, t, _ = self.run_case("wait", delay)
            done = t["tasks_done_ns"]
            self.assertEqual(t["sent_ns"], done)
            self.validate(t, sent_ns=done+1, drain_ns=done+1)
            with self.assertRaisesRegex(ValueError, "client Close before tasks"):
                self.validate(t, sent_ns=done-1)
            if delay is None:
                with self.assertRaisesRegex(ValueError, "Close order without pair"):
                    self.validate(t, received_first=True)
                with self.assertRaisesRegex(ValueError, "WSS requires TLS"):
                    self.validate(t, tls=False)

    def test_abort_calls_at_tls_boundary(self):
        # Count actual calls on SSLProtocol's application transport. A trace
        # alone cannot reveal an unnecessary abort after connection_lost.
        original = _SSLProtocolTransport.abort
        for args, count in ((dict(before=400*tls.MS), 0), (dict(mode="server"), 0),
                            (dict(mode="crossed"), 0), (dict(mode="silent"), 1)):
            with self.subTest(args=args), patch.object(
                    _SSLProtocolTransport, "abort", autospec=True, side_effect=original) as spy:
                verdict, t, peer = self.run_case(**args)
                self.assertEqual(spy.call_count, count)
                if count:
                    self.assertEqual(verdict, "CLOSE_TIMEOUT")
                    self.assertFalse(t["transport_ended"])
                    self.assertEqual(t["abort_ns"], peer["force"])
                else:
                    self.assertEqual(verdict, "OK")
                    self.assertTrue(t["transport_ended"])
                    self.assertIsNone(t["abort_ns"])
