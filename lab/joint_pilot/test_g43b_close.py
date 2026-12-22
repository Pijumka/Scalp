"""G4.3b. Exercise the installed close implementation against an in-memory wire."""
import asyncio
from unittest.mock import patch

import test_transport as test
from lab.joint_pilot import closing, archive, live, protocol as p
from websockets.asyncio.client import ClientConnection
from websockets.client import ClientProtocol
from websockets.datastructures import Headers
from websockets.frames import Frame, OP_CLOSE, Close
from websockets.http11 import Response
from websockets.protocol import OPEN, CLOSING
from websockets.uri import parse_uri


class MemoryWire(asyncio.Transport):
    def __init__(self, client, case):
        super().__init__()
        self.client, self.case = client, case
        self.lost = False
        self.before_abort = None
        self.writes = 0
        # Simulate the transport metadata only. Real TLS is tested in test_g43c_tls.
        self._ssl_protocol = test.SimpleNamespace(_transport=self, _eof_received=False)
        self._extra["ssl_object"] = object()

    def get_write_buffer_size(self): return 0

    def set_write_buffer_limits(self, high=None, low=None): pass
    def can_write_eof(self): return False
    def is_closing(self): return self.lost

    def end(self, err=None):
        if not self.lost:
            self.lost = True
            self.client.connection_lost(err)

    def close(self):
        if self.case != "reply_no_eof":
            self.end()

    def abort(self):
        if self.before_abort is None:
            self.before_abort = (self.lost, self.client.protocol.close_rcvd is not None)
        self.end()

    def write(self, data):
        if data[0] != 0x88 or self.writes:
            raise AssertionError("unexpected outbound frame")
        self.writes += 1
        loop = asyncio.get_running_loop()
        if self.case == "no_response":
            return
        if self.case == "reset":
            loop.call_later(.01, self.end, ConnectionResetError("synthetic"))
            return
        code = {"peer_error": 1011, "going_away": 1001}.get(self.case, 1000)
        peer = Frame(OP_CLOSE, Close(code, "").serialize()).serialize(mask=False)
        loop.call_later(.01, self.client.data_received, peer)
        if self.case != "reply_no_eof":
            err = ConnectionResetError("synthetic") if self.case == "after_ack_reset" else None
            if err is None:
                loop.call_later(.02, self.client.eof_received)
            else:
                loop.call_later(.02, self.end, err)

class ProbeSocket(test.FakeSocket):
    case = None
    def __init__(self, *args):
        super().__init__(*args)
        self.client = None

    async def recv(self, decode):
        if self.client is None:
            # Start at the already open WS state. HTTP upgrade and TLS aren't tested.
            protocol = ClientProtocol(parse_uri("wss://test.invalid/"), state=OPEN)
            self.protocol = protocol
            self.client = live.ObservedClient(protocol, close_timeout=3, max_queue=8,
                                              now=self.observations.now)
            self.observations = self.client.observations
            self.client.response = Response(101, "Switching Protocols", Headers())
            self.transport = MemoryWire(self.client, self.case)
            self.client.connection_made(self.transport)
        return await super().recv(decode)

    async def close(self):
        try:
            await self.client.close()
        finally:
            self.recv_exc = self.client.recv_exc

    async def wait_closed(self):
        await self.client.wait_closed()


class CloseWire(test.Lab):
    run_fake = test.Transport.run_fake

    def setUp(self):
        super().setUp()
        self.starts, self.calls = [], []
        self.context = live.tls()

    def case(self, name, verdict, received, lost, phase):
        with patch.object(test, "FakeSocket", ProbeSocket), patch.object(ProbeSocket, "case", name):
            q = self.run_fake()
        self.assertEqual(self.ws.transport.writes, 1)
        self.assertEqual(self.ws.transport.before_abort, None if lost else (False, received is not None))
        self.assertTrue(self.ws.transport.lost)
        self.assertEqual(q["capture"], "WINDOW_END")
        self.assertEqual((q["eligible"], q["effect_R"], q["counts"]["missed"]), (False, None, 0))
        self.assertEqual(q["close"], verdict)
        self.assertEqual(q["quality"], "COMPLETE" if verdict == "OK" else "INCOMPLETE")
        t = q["transport"]
        self.assertEqual((t["sent"], t["received"], t["transport_ended"]), (1000, received, lost))
        self.assertEqual(closing.phase(t), phase)
        if verdict == "CLOSE_TIMEOUT":
            self.assertEqual(t["end_ns"] - t["start_ns"], 3*p.SEC)
        self.assertEqual(archive.verify(self.out), q)
        return q

    def test_confirmed(self):
        self.case("normal", "OK", 1000, True, "done")

    def test_no_response(self):
        self.case("no_response", "CLOSE_TIMEOUT", None, False, "close")

    def test_reply_no_eof(self):
        self.case("reply_no_eof", "CLOSE_TIMEOUT", 1000, False, "close")

    def test_reset(self):
        self.case("reset", "CLOSE_ERROR", None, True, "done")
        for cmd in ("verify", "show"):
            self.assertEqual(self.cli(cmd, "--run", self.out)[0], 1)
        self.assertEqual(self.cli("replay", "--input", self.out/"raw.jsonl",
                                  "--out", self.root/"again")[0], 1)
        for k in archive.FIXED:
            self.assertEqual((self.out/k).read_bytes(), (self.root/"again"/k).read_bytes())

    def test_peer_error(self):
        self.case("peer_error", "CLOSE_ERROR", 1011, True, "done")

    def test_peer_going_away(self):
        self.case("going_away", "CLOSE_ERROR", 1001, True, "done")

    def test_error_after_ack(self):
        q = self.case("after_ack_reset", "CLOSE_ERROR", 1000, True, "done")
        self.assertTrue(q["transport"]["io_error"])

    def test_missing_peer_evidence_resealed(self):
        self.case("reset", "CLOSE_ERROR", None, True, "done")
        self.reject(lambda d: d.update(close="OK"))

    def reject(self, mutate):
        rows = self.raw()
        mutate(rows[-1]["data"])
        self.rewrite(rows)
        self.reseal()
        with self.assertRaises(ValueError):
            archive.verify(self.out)
        with self.assertRaises(ValueError):
            archive.replay(self.out/"raw.jsonl", self.root/"reject")
        self.assertFalse((self.root/"reject"/"SEALED").exists())

    def test_resealed_overwrite_of_receipt(self):
        self.case("normal", "OK", 1000, True, "done")
        self.reject(lambda d: d["transport"].update(received=1011))

    def test_invalid_trace_and_types(self):
        self.case("normal", "OK", 1000, True, "done")
        stop, end = self.raw()[-2:]
        t = end["data"]["transport"]
        for changes in ({"ws": False}, {"received": 1006}, {"sent": True}, {"received": None},
                        {"transport_ended": 1}, {"transport_ended": False}, {"io_error": True},
                        {"close_done_ns": None}, {"wait_closed_done_ns": None}, {"x": None},
                        {"tasks_done_ns": t["end_ns"]+1}, {"end_ns": end["mono_ns"]+1},
                        {"close_done_ns": t["tasks_done_ns"]-1}, {"start_ns": stop["mono_ns"]-1},
                        {"interrupt": "ERROR"}, {"interrupt": "TIMEOUT"}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                closing.check({**t, **changes}, stop, end, True, True)

    def test_no_evidence(self):
        self.case("normal", "OK", 1000, True, "done")
        self.reject(lambda d: d.pop("transport"))

    def test_timeout_while_waiting(self):
        class Waits(test.FakeSocket):
            async def close(self):
                await asyncio.sleep(2.5)
                await super().close()

            async def wait_closed(self):
                await asyncio.sleep(0.75)

        with patch.object(test, "FakeSocket", Waits):
            q = self.run_fake()
        t = q["transport"]
        self.assertEqual((q["close"], closing.phase(t)), ("CLOSE_TIMEOUT", "wait_closed"))
        self.assertEqual(t["end_ns"]-t["start_ns"], 3*p.SEC)
        self.assertEqual(archive.verify(self.out), q)

    def test_timeout_on_task_cleanup(self):
        async def slow():
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                await asyncio.sleep(4)
                raise

        async def exercise():
            transport = live.Public()
            transport.ws = test.FakeSocket(self.data, False, False)
            transport.tasks.append(asyncio.create_task(slow()))
            await asyncio.sleep(0)
            result = await transport.close(lambda: loop.ns)
            self.assertEqual((result, closing.phase(transport.close_trace)), ("CLOSE_TIMEOUT", "tasks"))
            self.assertEqual(loop.ns, 3*p.SEC)
            self.assertTrue(transport.tasks[0].done())
            self.assertFalse(transport.ws.closed)
            transport.ws.transport.abort.assert_called_once()

        loop = test.Loop()
        self.addCleanup(loop.close)
        loop.run_until_complete(exercise())
        self.assertFalse(asyncio.all_tasks(loop))

    def test_stop_before_open(self):
        q = self.run_fake(problem="hang")
        self.assertEqual(q["capture"], "WS_TIMEOUT")
        self.assertEqual(closing.phase(q["transport"]), "no_ws")
        self.assertFalse(q["transport"]["ws"])
        self.assertEqual(q["quality"], "INCOMPLETE")

    def test_failed_close_does_not_replace_primary_stop(self):
        class Broken(test.FakeSocket):
            async def close(self):
                raise OSError("sensitive underlying message")

        with patch.object(test, "FakeSocket", Broken):
            q = self.run_fake(cancel=(6.1, test.signal.SIGTERM))
        self.assertEqual((q["capture"], q["close"]), ("CANCELLED", "CLOSE_ERROR"))
        self.assertNotIn(b"sensitive", (self.out/"raw.jsonl").read_bytes())
        self.assertFalse((self.out/"SEALED").exists())

    def test_sync_stall_cannot_succeed_at_deadline(self):
        for delta, verdict in [(-1, "OK"), (0, "CLOSE_TIMEOUT"), (1, "CLOSE_TIMEOUT")]:
            class Blocking(test.FakeSocket):
                async def close(self):
                    await super().close()
                    asyncio.get_running_loop().ns += 3*p.SEC + delta

            with patch.object(test, "FakeSocket", Blocking):
                q = self.run_fake()
            self.assertEqual(q["close"], verdict)
            self.assertEqual(archive.verify(self.out), q)

    def test_deadline_includes_first_cancellation(self):
        class Delayed(test.FakeSocket):
            async def recv(self, decode):
                try:
                    return await super().recv(decode)
                except asyncio.CancelledError:
                    asyncio.get_running_loop().ns += 2_900_000_000
                    raise

            async def close(self):
                await asyncio.sleep(.2)
                await super().close()

        with patch.object(test, "FakeSocket", Delayed):
            q = self.run_fake()
        t = q["transport"]
        self.assertEqual(t["start_ns"], closing.start_ns(self.raw()[-2]))
        self.assertEqual((q["close"], closing.phase(t)), ("CLOSE_TIMEOUT", "close"))
        self.assertEqual((t["tasks_done_ns"] - t["start_ns"], t["end_ns"] - t["start_ns"]),
                         (2_900_000_000, 3*p.SEC))
        self.assertEqual(archive.verify(self.out), q)

    def test_expired_before_cleanup_cannot_restart_timer(self):
        class Overdue(test.FakeSocket):
            async def recv(self, decode):
                try:
                    return await super().recv(decode)
                finally:
                    if asyncio.current_task().cancelling():
                        asyncio.get_running_loop().ns += 3*p.SEC + 1

        with patch.object(test, "FakeSocket", Overdue):
            q = self.run_fake()
        self.assertEqual((q["close"], closing.phase(q["transport"])), ("CLOSE_TIMEOUT", "tasks"))
        self.assertFalse(self.ws.closed)
        self.ws.transport.abort.assert_called_once()
        self.assertEqual(archive.verify(self.out), q)

    def test_cleanup_error_and_late_abort_have_separate_evidence(self):
        for error in (True, False):
            class Abort(test.FakeSocket):
                async def close(self):
                    # Exercise forced cleanup with a still-open transport after both Close frames.
                    self.protocol.close_sent = self.protocol.close_rcvd = test.SimpleNamespace(code=1000)
                    self.protocol.close_rcvd_then_sent = False
                    self.protocol.state = CLOSING
                    self.transport.abort.side_effect = self.abort
                    raise OSError("close failed before loss")

                def abort(self):
                    self.protocol.close_rcvd = None
                    if error:
                        raise OSError("private failure")
                    asyncio.get_running_loop().ns += 3*p.SEC

            with self.subTest(error=error), patch.object(test, "FakeSocket", Abort):
                q = self.run_fake()
                t = q["transport"]
                self.assertEqual((t["received"], t["cleanup_error"]), (1000, error))
                self.assertEqual(t["end_ns"] - t["snapshot_ns"], 0 if error else 3*p.SEC)
                self.assertEqual(q["close"], "CLOSE_ERROR" if error else "CLOSE_TIMEOUT")
                self.assertEqual(q["quality"], "INCOMPLETE")
                self.assertNotIn(b"private", (self.out/"raw.jsonl").read_bytes())
                self.assertEqual(archive.verify(self.out), q)

    def test_partial_client_evidence(self):
        for name in ("close_rcvd", "close_sent", "parser_exc", "state", "recv_exc", "protocol"):
            class Missing(test.FakeSocket):
                async def close(self):
                    await super().close()
                    delattr(self if name in ("recv_exc", "protocol") else self.protocol, name)

            with self.subTest(name=name), patch.object(test, "FakeSocket", Missing):
                q = self.run_fake()
                t = q["transport"]
                self.assertEqual(q["close"], "CLOSE_ERROR")
                self.assertTrue(t["evidence_error"])
                self.assertEqual(t["received"], None if name in ("protocol", "close_rcvd") else 1000)
                self.assertEqual(t["sent"], None if name in ("protocol", "close_sent") else 1000)
                self.assertEqual(archive.verify(self.out), q)

    def test_bad_client_code_is_not_coerced(self):
        for code in ("1000", 1000.1, True, 1006):
            class Bad(test.FakeSocket):
                async def close(self):
                    await super().close()
                    self.protocol.close_rcvd = test.SimpleNamespace(code=code)

            with self.subTest(code=code), patch.object(test, "FakeSocket", Bad):
                q = self.run_fake()
                t = q["transport"]
                self.assertEqual((q["close"], t["received"], t["evidence_error"]),
                                 ("CLOSE_ERROR", None, True))
                self.assertEqual(archive.verify(self.out), q)

    def test_wait_closed_failure_or_cancellation(self):
        for exc in (OSError, asyncio.CancelledError, TimeoutError):
            class FailedWait(test.FakeSocket):
                async def wait_closed(self):
                    raise exc("private message")

            with self.subTest(exc=exc), patch.object(test, "FakeSocket", FailedWait):
                q = self.run_fake()
                t = q["transport"]
                self.assertEqual((q["close"], closing.phase(t)), ("CLOSE_ERROR", "wait_closed"))
                self.assertEqual(t["interrupt"], "CANCELLED" if exc is asyncio.CancelledError else "ERROR")
                self.assertNotIn(b"private", (self.out/"raw.jsonl").read_bytes())
                self.assertEqual(archive.verify(self.out), q)

    def test_no_ws_and_secondary_task_failure(self):
        q = self.run_fake(cancel=(.5, test.signal.SIGINT))
        self.assertEqual((q["capture"], q["close"], closing.phase(q["transport"])),
                         ("CANCELLED", "CLOSE_ERROR", "no_ws"))
        self.assertFalse(self.starts)
        self.assertEqual(archive.replay(self.out/"raw.jsonl", self.root/"prefix"), q)

        class BrokenTask(test.FakeSocket):
            async def recv(self, decode):
                try:
                    return await super().recv(decode)
                except asyncio.CancelledError:
                    raise RuntimeError("private task failure") from None

        with patch.object(test, "FakeSocket", BrokenTask):
            q = self.run_fake(cancel=(6.1, test.signal.SIGTERM))
        self.assertEqual((q["capture"], q["close"], closing.phase(q["transport"])),
                         ("CANCELLED", "CLOSE_ERROR", "tasks"))
        self.assertFalse((self.out/"SEALED").exists())
        self.assertNotIn(b"private", (self.out/"raw.jsonl").read_bytes())
        self.assertEqual(archive.replay(self.out/"raw.jsonl", self.root/"failed"), q)

    def test_loop_cancel_suppressed_in_wait(self):
        class Suppressed(test.FakeSocket):
            async def wait_closed(self):
                try:
                    await asyncio.Future()
                except asyncio.CancelledError:
                    pass

        with patch.object(test, "FakeSocket", Suppressed):
            q = self.run_fake()
        self.assertEqual((q["close"], closing.phase(q["transport"])), ("CLOSE_TIMEOUT", "wait_closed"))
        self.assertEqual(archive.verify(self.out), q)

    def test_signal_during_close_keeps_stop(self):
        class Signalled(test.FakeSocket):
            async def close(self):
                asyncio.get_running_loop().send(test.signal.SIGINT)
                raise OSError

        with patch.object(test, "FakeSocket", Signalled):
            q = self.run_fake()
        self.assertEqual((q["capture"], q["close"]), ("WINDOW_END", "CLOSE_ERROR"))
        self.assertEqual([r["type"] for r in self.raw()[-2:]], ["STOP", "END"])
        self.assertEqual(archive.verify(self.out), q)

    def test_missing_fields_and_impossible_intervals(self):
        q = self.case("normal", "OK", 1000, True, "done")
        stop, end = self.raw()[-2:]
        t = q["transport"]
        for key in t:
            incomplete = dict(t)
            del incomplete[key]
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "unexpected fields"):
                closing.check(incomplete, stop, end, True, True)
        for changes in (dict(snapshot_ns=t["end_ns"]+1), dict(start_ns=t["start_ns"]+1),
                        dict(snapshot_ns=t["wait_closed_done_ns"]-1), dict(evidence_error=1),
                        dict(cleanup_error=0), dict(sent=1004), dict(received=1015),
                        dict(sent=2999), dict(received=5000), dict(received="1000")):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                closing.check({**t, **changes}, stop, end, True, True)
        with self.assertRaisesRegex(ValueError, "without dial"):
            closing.check(t, stop, end, True, False)

    def test_resealed_phase_and_verdict_rejected_by_replay(self):
        original = self.case("normal", "OK", 1000, True, "done")["transport"]
        for i, (changes, close, reason) in enumerate((
            (dict(close_done_ns=None), "OK", "close phase order"),
            (dict(received=1006), "CLOSE_ERROR", "close code"),
            (dict(wait_closed_done_ns=None, interrupt="TIMEOUT"), "CLOSE_TIMEOUT", "premature"),
            (dict(transport_ended=False), "CLOSE_ERROR", "wait_closed without"),
            (dict(io_error=True), "OK", "close verdict"),
            (dict(evidence_error=True), "OK", "close verdict"),
            (dict(cleanup_error=True), "OK", "close verdict"),
        )):
            with self.subTest(changes=changes):
                rows = self.raw()
                rows[-1]["data"].update(close=close, transport={**original, **changes})
                self.rewrite(rows)
                self.reseal()
                target = self.root/f"tamper-{i}"
                with self.assertRaisesRegex(ValueError, reason):
                    archive.verify(self.out)
                with self.assertRaisesRegex(ValueError, reason):
                    archive.replay(self.out/"raw.jsonl", target)
                self.assertFalse((target/"SEALED").exists())


class NativeClient(test.Lab):
    """Pass the actual 16.0 client directly to Public, without a socket double."""
    def exercise(self, name):
        self.assertEqual(live.websockets.__version__, "16.0")
        loop = test.Loop()
        self.addCleanup(loop.close)

        class Wire(MemoryWire):
            def write(wire, data):
                if name not in ("eof_only", "send_error", "empty", "reserved"):
                    return super().write(data)
                wire.writes += 1
                body = {"empty": b"", "reserved": (1006).to_bytes(2)}.get(
                    name, Close(1000, "private reason").serialize())
                frame = Frame(OP_CLOSE, body).serialize(mask=False)
                if name == "send_error":
                    wire.client.data_received(frame)
                    raise OSError("private write failure")
                loop.call_later(.01, wire.client.data_received, frame)
                if name == "eof_only":
                    loop.call_later(.02, wire.client.eof_received)
                else:
                    loop.call_later(.02, wire.end)

            def close(wire):
                if name == "eof_only":
                    self.assertIs(wire.client.protocol.state, live.CLOSED)
                    self.assertFalse(wire.client.connection_lost_waiter.done())
                    wire.eof_observed = True
                else:
                    super().close()

        async def run():
            proto = ClientProtocol(parse_uri("wss://test.invalid/"), state=OPEN)
            client = live.ObservedClient(proto, close_timeout=3, max_queue=8, now=lambda: loop.ns)
            self.assertIsInstance(client, ClientConnection)
            client.response = Response(101, "ok", Headers({"Test": "private header"}))
            wire = Wire(client, name)
            client.connection_made(wire)
            original = client.transport
            client.start_keepalive()
            transport = live.Public()
            transport.ws = client
            if name == "cancel":
                loop.call_later(.005, asyncio.current_task().cancel)
                with self.assertRaises(asyncio.CancelledError):
                    await transport.close(lambda: loop.ns)
                result = None
            else:
                result = await transport.close(lambda: loop.ns)
            self.assertIs(client.transport, original)
            self.assertIs(client.transport.wire, wire)
            self.assertEqual(wire.writes, 1)
            self.assertTrue(client.keepalive_task.done())
            self.assertEqual(asyncio.all_tasks(loop), {asyncio.current_task()})
            if name == "eof_only":
                self.assertTrue(wire.eof_observed)
            if name == "send_error":
                self.assertIsNone(client.recv_exc)
                self.assertIsNone(proto.parser_exc)
            trace = transport.close_trace
            self.assertNotIn(b"private", p.pack(trace))
            return result, trace, wire.before_abort, client.close_code

        result = loop.run_until_complete(run())
        self.assertFalse(asyncio.all_tasks(loop))
        return result

    def test_native_close_matches_wire(self):
        for case, verdict, received, ended, error in (
                ("normal", "OK", 1000, True, False),
                ("no_response", "CLOSE_TIMEOUT", None, False, False),
                ("reply_no_eof", "CLOSE_TIMEOUT", 1000, False, False),
                ("reset", "CLOSE_ERROR", None, True, True),
                ("peer_error", "CLOSE_ERROR", 1011, True, False),
                ("going_away", "CLOSE_ERROR", 1001, True, False),
                ("after_ack_reset", "CLOSE_ERROR", 1000, True, True),
                ("empty", "CLOSE_ERROR", 1005, True, False),
                ("reserved", "CLOSE_ERROR", None, True, True)):
            with self.subTest(case=case):
                result, t, before, code = self.exercise(case)
                self.assertEqual((result, t["sent"], t["received"]), (verdict, 1000, received))
                self.assertEqual(before, None if ended else (False, received is not None))
                self.assertEqual((t["transport_ended"], t["io_error"]), (ended, error))
                self.assertFalse(t["evidence_error"])
                self.assertEqual(code, received if received is not None else 1006)

    def test_eof_does_not_confirm_connection_lost(self):
        verdict, t, before, _ = self.exercise("eof_only")
        self.assertEqual(before, (False, True))
        self.assertEqual((verdict, t["received"], t["transport_ended"]),
                         ("CLOSE_TIMEOUT", 1000, False))

    def test_send_error_hidden_by_close(self):
        verdict, t, before, _ = self.exercise("send_error")
        self.assertEqual(before, (False, True))
        self.assertFalse(t["transport_ended"])
        self.assertEqual((t["sent"], t["received"], t["io_error"]), (1000, 1000, True))
        self.assertEqual(verdict, "CLOSE_ERROR")

    def test_external_task_cancellation_propagates_after_abort(self):
        _, t, before, _ = self.exercise("cancel")
        self.assertEqual(before, (False, False))
        self.assertEqual((t["interrupt"], closing.phase(t)), ("CANCELLED", "close"))
        self.assertEqual(closing.outcome(t), "CLOSE_ERROR")
