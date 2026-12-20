"""G4.3c. A TLS peer and an independent clock oracle. No socket or HTTP upgrade."""
import asyncio
from asyncio.sslproto import SSLProtocol
from pathlib import Path
import ssl
import subprocess
import tempfile
from unittest.mock import patch

from websockets.client import ClientProtocol
from websockets.datastructures import Headers
from websockets.frames import Close, Frame, OP_CLOSE
from websockets.http11 import Response
from websockets.protocol import OPEN
from websockets.uri import parse_uri

import test_transport as harness
from lab.joint_pilot import archive, closing, live, protocol as p

MS = 1_000_000
STOP_COST = 3_070_520


def contexts():
    client = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    with tempfile.TemporaryDirectory() as folder:
        subprocess.run(["/usr/bin/openssl", "req", "-x509", "-newkey", "ec",
                        "-pkeyopt", "ec_paramgen_curve:prime256v1", "-days", "1",
                        "-noenc", "-subj", "/CN=offline.invalid",
                        "-addext", "subjectAltName=DNS:offline.invalid",
                        "-out", "crt", "-keyout", "key"], check=True, cwd=folder,
                       env={"HOME": folder, "PATH": "/usr/bin:/bin"}, stderr=subprocess.PIPE)
        client.load_verify_locations(cafile=str(Path(folder)/"crt"))
        server.load_cert_chain(Path(folder)/"crt", Path(folder)/"key")
    return client, server


class Peer(asyncio.Transport):
    """Encrypted, in-memory TCP substitute. No access to application verdicts."""
    def __init__(self, tls, context, mode, ack_ms, code):
        super().__init__()
        self.tls = tls
        self.mode, self.ack_ms, self.code = mode, ack_ms, code
        self.loop = asyncio.get_running_loop()
        self.rx, self.tx = ssl.MemoryBIO(), ssl.MemoryBIO()
        self.server = context.wrap_bio(self.rx, self.tx, server_side=True)
        self.ready = self.ended = False
        self.times = {}
        self.timers = []

    def note(self, name):
        self.times.setdefault(name, self.loop.ns)

    def later(self, delay, callback):
        self.timers.append(self.loop.call_later(delay, callback))

    def get_write_buffer_size(self):
        return 17 if self.mode in ("buffer", "pending_at_eof") else 0

    def is_closing(self):
        return self.ended

    def close(self):
        if isinstance(self.mode, int):
            self.loop.ns = 3*p.SEC + self.mode
        self.note("tcp_close")
        if self.mode != "no_waiter":
            self.finish(None)

    def _force_close(self, exc):
        self.note("force")
        self.finish(exc)

    def finish(self, exc):
        if not self.ended:
            self.ended = True
            for timer in self.timers:
                timer.cancel()
            self.loop.call_soon(self.tls.connection_lost, exc)

    def write(self, data):
        if self.ready and self.mode == "crossed" and not self.times:
            self.loop.call_soon(self.reply)
        self.loop.call_soon(self.consume, bytes(data))

    def deliver(self):
        while self.tx.pending and not self.ended:
            chunk = self.tx.read()
            self.tls.get_buffer(len(chunk))[:len(chunk)] = chunk
            self.tls.buffer_updated(len(chunk))

    def reply(self):
        self.note("close_to_client")
        payload = Close(self.code, "private reason").serialize()
        self.server.write(Frame(OP_CLOSE, payload).serialize(mask=False))
        self.deliver()
        if self.mode in ("server", "no_waiter", "pending_at_eof"):
            self.later(.01, self.notify)
        elif self.mode == "reset":
            self.later(.01, lambda: self.finish(ConnectionResetError("private reset")))
        elif self.mode == "bare":
            self.later(.01, self.tls.eof_received)
        elif self.mode == "lost":
            self.later(.01, lambda: self.finish(None))
        elif self.mode == "stall":
            self.later(.9, self.stall)

    def stall(self):
        self.loop.ns = 3*p.SEC + 1

    def notify(self):
        self.note("server_tls")
        try:
            self.server.unwrap()
        except ssl.SSLWantReadError:
            pass
        self.deliver()

    def consume(self, data):
        if self.ended:
            return
        self.rx.write(data)
        if not self.ready:
            try:
                self.server.do_handshake()
                self.ready = True
            except ssl.SSLWantReadError:
                pass
            self.deliver()
            return
        if "server_tls" in self.times:
            self.notify()
            return
        try:
            frame = self.server.read()
        except ssl.SSLWantReadError:
            return
        if not frame:
            self.note("client_tls")
            if self.mode == "late_reset":
                self.finish(ConnectionResetError("private reset"))
            elif self.mode == "late_bare":
                self.tls.eof_received()
            elif self.mode != "silent":
                self.notify()
            return
        if frame[0] != 0x88 or frame[1] != (0x80 | (len(frame) - 6)):
            raise AssertionError("expected one masked Close")
        payload = bytes(v ^ frame[2 + i % 4] for i, v in enumerate(frame[6:]))
        echoed = "close_to_client" in self.times and self.mode != "crossed"
        expected = Close(self.code, "private reason") if echoed else Close(1000, "")
        if Close.parse(payload) != expected or "close_at_peer" in self.times:
            raise AssertionError("wrong or repeated outgoing Close")
        self.note("close_at_peer")
        if self.mode == "reset_before":
            self.finish(ConnectionResetError())
        elif self.ack_ms is not None and "close_to_client" not in self.times:
            self.later(self.ack_ms / 1000, self.reply)


async def connect(pair, now, mode="wait", ack_ms=10, code=1000):
    loop = asyncio.get_running_loop()
    uri = parse_uri("wss://offline.invalid/")
    ws = live.ObservedClient(ClientProtocol(uri, state=OPEN), now=now,
                             close_timeout=3, ping_interval=20, max_queue=8)
    ws.response = Response(101, "ok", Headers({"Test": "private header"}))
    ready = loop.create_future()
    tls = SSLProtocol(loop, ws, pair[0], ready, server_hostname=uri.host)
    peer = Peer(tls, pair[1], mode, ack_ms, code)
    tls.connection_made(peer)
    await ready
    await asyncio.sleep(0)
    if not peer.ready:
        raise AssertionError("TLS peer not ready")
    return ws, peer


class Shutdown(harness.Lab):
    @classmethod
    def setUpClass(cls):
        cls.pair = contexts()

    def run_case(self, mode="wait", ack_ms=10, code=1000, *, before=None, cancel=None,
                 paused=False, cost=STOP_COST, keepalive=True):
        loop = harness.Loop()
        self.addCleanup(loop.close)
        errors = []
        loop.set_exception_handler(lambda _, ctx: errors.append(ctx))

        async def run():
            now = lambda: loop.ns
            ws, peer = await connect(self.pair, now, mode, ack_ms, code)
            if keepalive:
                ws.start_keepalive()
            transport = live.Public()
            transport.ws = ws
            if before is not None:
                peer.reply()
                await asyncio.sleep(0)
                if mode == "abort_first":
                    ws.transport.abort()
                    await asyncio.sleep(0)
                loop.ns += before
            if paused:
                ws.pause_writing()
            stop = dict(mono_ns=loop.ns, span_ns=0, data=dict(reason="WINDOW_END"))
            loop.ns += cost
            if cancel is not None:
                loop.call_later(cancel, asyncio.current_task().cancel)
                with self.assertRaises(asyncio.CancelledError):
                    await transport.close(now, stop)
                verdict = "CANCELLED"
            else:
                verdict = await transport.close(now, stop)
            tr = transport.close_trace.copy()
            self.assertIsNone(ws.observations.timer)
            self.assertFalse(any(not h.cancelled() for h in loop._scheduled))
            self.assertEqual(asyncio.all_tasks(loop), {asyncio.current_task()})
            for _ in range(5):
                await asyncio.sleep(0)
            self.assertEqual(tr, transport.close_trace)
            self.assertTrue(peer.ended)
            self.assertTrue(ws.connection_lost_waiter.done())
            if keepalive:
                self.assertTrue(ws.keepalive_task.done())
            self.assertFalse(any(not h.cancelled() for h in loop._scheduled))
            self.assertEqual(asyncio.all_tasks(loop), {asyncio.current_task()})
            if cancel is None:
                closing.check(tr, stop, dict(mono_ns=loop.ns, data=dict(close=verdict)), True, True)
            self.assertTrue(tr["tls"])
            self.assertNotIn(b"private", p.pack(tr))
            return verdict, tr, peer.times

        result = loop.run_until_complete(run())
        self.assertFalse(errors)
        self.assertFalse(asyncio.all_tasks(loop))
        return result

    def test_server_first_tls(self):
        verdict, t, peer = self.run_case("server")
        self.assertEqual(verdict, "OK")
        self.assertIsNone(t["local_close_ns"])
        self.assertIsNone(t["abort_ns"])
        self.assertEqual(t["eof_ns"], peer["server_tls"])
        self.assertEqual(t["lost_ns"], peer["tcp_close"])
        self.assertTrue(t["waiter_ready"])
        self.assertFalse(t["raw_eof"])

    def test_waiting_server(self):
        for delay in (0, 10, 990, 1100, 1900):
            with self.subTest(delay=delay):
                verdict, t, peer = self.run_case(ack_ms=delay)
                self.assertEqual(verdict, "OK")
                self.assertEqual(t["sent_ns"], peer["close_at_peer"])
                self.assertEqual(t["received_ns"], peer["close_to_client"])
                grace = t["local_close_ns"] - max(t["sent_ns"], t["received_ns"])
                self.assertIn(grace, (p.SEC, p.SEC+1))
                self.assertEqual(t["local_close_ns"], peer["client_tls"])
                self.assertLessEqual(peer["client_tls"], peer["server_tls"])
                self.assertLessEqual(t["eof_ns"], t["lost_ns"])
                self.assertLess(t["end_ns"], 3*p.SEC)
                self.assertNotIn("force", peer)

    def test_simultaneous_closes(self):
        verdict, t, peer = self.run_case("crossed")
        self.assertEqual(verdict, "OK")
        self.assertEqual(t["sent_ns"], t["received_ns"])
        self.assertEqual(list(peer)[:2], ["close_to_client", "close_at_peer"])
        self.assertGreaterEqual(t["local_close_ns"] - t["received_ns"], p.SEC)

    def test_reset_or_bare_eof_after_local_initiative(self):
        for mode, reason in (("late_reset", "IO_ERROR"), ("late_bare", "RAW_EOF")):
            verdict, t, peer = self.run_case(mode)
            self.assertEqual(t["local_close_ns"], peer["client_tls"])
            self.assertEqual((verdict, t["reason"]), ("CLOSE_ERROR", reason))

    def test_cleanup_without_keepalive(self):
        for cancel in (None, 1.2):
            verdict, t, peer = self.run_case("silent", keepalive=False, cancel=cancel)
            self.assertEqual(verdict, "CANCELLED" if cancel else "CLOSE_TIMEOUT")
            self.assertEqual(t["abort_ns"], peer["force"])
            self.assertFalse(t["waiter_ready"])

    def test_late_reply(self):
        verdict, t, peer = self.run_case(ack_ms=2900)
        self.assertEqual(verdict, "CLOSE_TIMEOUT")
        self.assertEqual(t["received_ns"], peer["close_to_client"])
        self.assertIsNone(t["local_close_ns"])
        self.assertIsNone(t["gate_ns"])
        self.assertNotIn("client_tls", peer)
        self.assertIsNone(t["lost_ns"])
        self.assertEqual(t["abort_ns"], peer["force"])

    def test_silent_tls(self):
        verdict, t, peer = self.run_case("silent")
        self.assertEqual(verdict, "CLOSE_TIMEOUT")
        self.assertEqual(t["local_close_ns"], peer["client_tls"])
        self.assertFalse(t["waiter_ready"])
        self.assertIsNone(t["eof_ns"])
        self.assertIsNone(t["lost_ns"])
        self.assertEqual(t["abort_ns"], peer["force"])

    def test_absent_or_non_normal_frame(self):
        for delay, code in ((None, 1000), (10, 1001), (10, 1011)):
            with self.subTest(delay=delay, code=code):
                verdict, t, peer = self.run_case("wait", delay, code)
                self.assertEqual(verdict, "CLOSE_TIMEOUT")
                self.assertIsNone(t["local_close_ns"])
                self.assertNotIn("client_tls", peer)
                self.assertEqual(t["received"], None if delay is None else code)
        for code in (1001, 1011):
            verdict, t, _ = self.run_case("server", code=code)
            self.assertEqual((verdict, t["reason"]), ("CLOSE_ERROR", "CLOSE_CODES"))

    def test_reset(self):
        for mode in ("reset", "reset_before"):
            verdict, t, _ = self.run_case(mode)
            self.assertEqual(verdict, "CLOSE_ERROR")
            self.assertTrue(t["io_error"])
            self.assertEqual(t["received"], 1000 if mode == "reset" else None)
            self.assertIsNone(t["local_close_ns"])

    def test_eof_without_waiter(self):
        verdict, t, peer = self.run_case("no_waiter")
        self.assertEqual(verdict, "CLOSE_TIMEOUT")
        self.assertIsNotNone(t["eof_ns"])
        self.assertEqual(t["state"], "CLOSED")
        self.assertFalse(t["waiter_ready"])
        self.assertFalse(t["transport_ended"])
        self.assertIsNone(t["lost_ns"])
        self.assertEqual(t["abort_ns"], peer["force"])

    def test_bare_tcp_eof(self):
        verdict, t, peer = self.run_case("bare")
        self.assertNotIn("server_tls", peer)
        self.assertTrue(t["raw_eof"])
        self.assertTrue(t["waiter_ready"])
        self.assertEqual((verdict, t["reason"]), ("CLOSE_ERROR", "RAW_EOF"))

    def test_lost_without_eof(self):
        verdict, t, _ = self.run_case("lost")
        self.assertTrue(t["waiter_ready"])
        self.assertEqual((verdict, t["reason"]), ("CLOSE_ERROR", "NO_TLS_EOF"))

    def test_gate_requires_successful_drain_and_empty_tcp_buffer(self):
        for mode, pause, gate in (("wait", True, "DRAIN"), ("buffer", False, "BUFFER")):
            with self.subTest(mode=mode):
                verdict, t, peer = self.run_case(mode, paused=pause)
                self.assertEqual((verdict, t["gate"]), ("CLOSE_TIMEOUT", gate))
                self.assertIsNone(t["local_close_ns"])
                self.assertNotIn("client_tls", peer)

    def test_late_loop_does_not_initiate_shutdown(self):
        verdict, t, peer = self.run_case("stall")
        self.assertEqual(verdict, "CLOSE_TIMEOUT")
        self.assertGreaterEqual(t["end_ns"], 3*p.SEC)
        self.assertNotIn("client_tls", peer)
        self.assertIsNone(t["local_close_ns"])

    def test_close_arrived_before_stop(self):
        verdict, t, peer = self.run_case(before=400*MS)
        self.assertEqual(verdict, "OK")
        self.assertLess(t["received_ns"], t["start_ns"])
        self.assertEqual(t["local_close_ns"], p.SEC)
        self.assertEqual(peer["client_tls"], p.SEC)

    def test_cancel_before_and_after_grace(self):
        for cancel in (.2, 1.2):
            verdict, t, peer = self.run_case("silent", cancel=cancel)
            self.assertEqual((verdict, t["interrupt"]), ("CANCELLED", "CANCELLED"))
            self.assertEqual(t["abort_ns"], peer["force"])
            self.assertIsNone(t["lost_ns"])
            self.assertEqual("client_tls" in peer, cancel > 1)

    def test_strict_tls_deadline_at_transport_end(self):
        for delta, expected in ((-1, "OK"), (0, "CLOSE_TIMEOUT"), (1, "CLOSE_TIMEOUT")):
            with self.subTest(delta=delta):
                verdict, t, peer = self.run_case(delta)
                self.assertEqual(peer["tcp_close"], 3*p.SEC + delta)
                self.assertEqual(verdict, expected)
                self.assertEqual(t["end_ns"], 3*p.SEC + delta)

    def test_server_closure_cannot_hide_pending_bytes(self):
        verdict, t, peer = self.run_case("pending_at_eof")
        self.assertIn("server_tls", peer)
        self.assertTrue(t["pending_write"])
        self.assertEqual((verdict, t["reason"]), ("CLOSE_ERROR", "PENDING_WRITE"))

    def test_earlier_websocket_timeout_not_restarted(self):
        verdict, t, peer = self.run_case("silent", before=3100*MS)
        self.assertEqual(verdict, "CLOSE_ERROR")
        self.assertFalse(t["transport_ended"])
        self.assertIsNone(t["lost_ns"])
        self.assertEqual(t["abort_ns"], peer["force"])

    def test_abort_before_stop(self):
        verdict, t, peer = self.run_case("abort_first", before=10*MS)
        self.assertEqual(verdict, "CLOSE_ERROR")
        self.assertLess(t["abort_ns"], t["start_ns"])
        self.assertIsNone(t["lost_ns"])
        self.assertEqual(t["abort_ns"], peer["force"])

    def test_server_reply_too_late_for_grace_can_still_finish(self):
        verdict, t, peer = self.run_case("server", 2900)
        self.assertEqual(verdict, "OK")
        self.assertIsNone(t["local_close_ns"])
        self.assertEqual(t["transport_close_ns"], peer["server_tls"])
        self.assertEqual(t["eof_ns"], t["transport_close_ns"])

    def test_grace_cannot_restart_a_three_second_budget(self):
        verdict, t, _ = self.run_case(ack_ms=2000, cost=0)
        self.assertEqual(verdict, "CLOSE_TIMEOUT")
        self.assertIsNone(t["gate_ns"])
        self.assertIsNone(t["local_close_ns"])


class TlsArchive(harness.Lab):
    """Use the full pilot to seal and replay records produced by actual TLS callbacks."""
    run_fake = harness.Transport.run_fake

    @classmethod
    def setUpClass(cls):
        cls.pair = contexts()

    def setUp(self):
        super().setUp()
        self.starts, self.calls = [], []
        self.context = live.tls()

    def collect(self, mode, delay=10, *, early=False):
        pair, fake = self.pair, harness.FakeSocket

        class Adapter:
            def __init__(self, data, *args):
                self.market = fake(data, *args)
                self.client = None

            def __getattr__(self, name):
                return getattr(self.client, name)

            async def recv(self, decode):
                if self.client is None:
                    self.client, self.peer = await connect(pair, self.market.observations.now, mode, delay)
                    if early:
                        self.peer.later(59.8, self.peer.reply)
                return await self.market.recv(decode)

        with patch.object(harness, "FakeSocket", Adapter):
            q = self.run_fake()
        self.assertEqual(len(self.calls), 25)
        self.assertEqual(q["capture"], "WINDOW_END")
        self.assertFalse(q["eligible"])
        self.assertIsNone(q["effect_R"])
        self.assertTrue(q["transport"]["tls"])
        self.assertEqual(q, archive.verify(self.out))
        self.assertEqual(q["transport"], self.raw()[-1]["data"]["transport"])
        self.assertNotIn(b"private", (self.out/"raw.jsonl").read_bytes())
        self.assertFalse(any(not h.cancelled() for h in self.loop._scheduled))
        return q

    def test_tls_replay_and_cli(self):
        for name, mode, delay, outcome in (
                ("early", "wait", 10, "OK"), ("late", "wait", 2900, "CLOSE_TIMEOUT"),
                ("silent", "silent", 10, "CLOSE_TIMEOUT"), ("bare", "bare", 10, "CLOSE_ERROR"),
                ("server", "server", 10, "OK")):
            with self.subTest(name=name):
                q = self.collect(mode, delay)
                self.assertEqual(q["close"], outcome)
                self.assertEqual(q["quality"], "COMPLETE" if outcome == "OK" else "INCOMPLETE")
                expected = int(outcome != "OK")
                for command in ("verify", "show"):
                    status, text = self.cli(command, "--run", self.out)
                    self.assertEqual(status, expected)
                    self.assertIn("integrity verified", text)
                target = self.root/name
                status, _ = self.cli("replay", "--input", self.out/"raw.jsonl", "--out", target)
                self.assertEqual(status, expected)
                self.assertEqual(archive.verify(target), q)
                for file in archive.FIXED:
                    self.assertEqual((self.out/file).read_bytes(), (target/file).read_bytes())

    def test_early_close_cannot_hide_a_short_stream(self):
        q = self.collect("wait", early=True)
        self.assertEqual(q["close"], "OK")
        self.assertEqual(q["quality"], "INCOMPLETE")
        self.assertEqual(q["losses"]["WS_EARLY_CLOSE"], 1)
        t = q["transport"]
        self.assertLess(t["received_ns"], t["start_ns"])
        self.assertGreaterEqual(t["local_close_ns"] - t["received_ns"], p.SEC)

    def test_resealed_close_forgeries(self):
        t = self.collect("wait")["transport"]
        early = max(t["sent_ns"], t["received_ns"]) + p.SEC - 1
        rows = self.raw()
        for i, changes in enumerate((
                dict(sent=1001), dict(received=1011), dict(received_ns=True),
                dict(sent_ns=t["received_ns"]+1), dict(drain_ns=t["sent_ns"]-1),
                dict(eof_ns=t["received_ns"]-1), dict(lost_ns=t["eof_ns"]-1),
                dict(local_close_ns=t["local_close_ns"]-1), dict(gate="BUFFER"),
                dict(gate_ns=t["gate_ns"]-1, local_close_ns=t["gate_ns"]-1),
                dict(gate_ns=early, local_close_ns=early, transport_close_ns=early),
                dict(transport_close_ns=t["gate_ns"]-1), dict(abort_ns=t["snapshot_ns"]),
                dict(state="OPEN"), dict(tls=False), dict(waiter_ready=False),
                dict(reason="DEADLINE"), dict(raw_eof=True), dict(pending_write=True),
                dict(stop_reason="CANCELLED"), dict(lost_ns=None))):
            with self.subTest(changes=changes):
                rows[-1]["data"]["transport"] = {**t, **changes}
                self.rewrite(rows)
                self.reseal()
                target = self.root/f"bad-{i}"
                for method, args in ((archive.verify, (self.out,)),
                                     (archive.replay, (self.out/"raw.jsonl", target))):
                    with self.assertRaises(ValueError) as error:
                        method(*args)
                    self.assertNotIn(str(error.exception), ("version", "profile", "manifest", "seal"))
                self.assertFalse((target/"SEALED").exists())

    def test_resealed_timeout_cannot_be_promoted(self):
        q = self.collect("silent")
        rows = self.raw()
        tr = rows[-1]["data"]["transport"]
        self.assertIsNone(tr["lost_ns"])
        rows[-1]["data"]["close"] = "OK"
        tr.update(state="CLOSED", waiter_ready=True, transport_ended=True, reason="NORMAL",
                  lost_ns=tr["abort_ns"]+1)
        q.update(quality="COMPLETE", losses={}, close="OK", transport=tr)
        self.rewrite(rows)
        (self.out/"quality.json").write_bytes(p.pack(q))
        (self.out/"losses.jsonl").write_bytes(b"")
        self.reseal()
        with self.assertRaisesRegex(ValueError, "close verdict"):
            archive.verify(self.out)
        with self.assertRaisesRegex(ValueError, "close verdict"):
            archive.replay(self.out/"raw.jsonl", self.root/"forged")
