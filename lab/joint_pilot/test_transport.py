"""Fake TCP byte streams and WS coroutines. No socketpair even for asyncio."""
from test_minute import Lab, guard, demo, frames, http, p

guard.active = True
import asyncio
import math
import signal
import ssl
from types import SimpleNamespace
from unittest.mock import patch, Mock

from lab.joint_pilot import live, archive, collector
from lab.joint_pilot.ws_close import Observations
from websockets.protocol import OPEN
guard.active = False


class Loop(asyncio.SelectorEventLoop):
    def __init__(self):
        self.ns = 0
        self.signals = {}
        super().__init__()
        self._selector.select = self.advance

    def _make_self_pipe(self):
        pass

    def _close_self_pipe(self):
        pass

    def add_signal_handler(self, sig, callback, *args):
        self.signals[sig] = callback, args

    def remove_signal_handler(self, sig):
        self.signals.pop(sig)

    def advance(self, timeout):
        assert timeout is not None, "no deadline"
        self.ns += max(0, math.ceil(timeout*p.SEC))
        return []

    def time(self):
        return self.ns/p.SEC

    def send(self, sig):
        fn, args = self.signals[sig]
        fn(*args)


class ArtificialClock(demo.VirtualClock):
    def __init__(self, scenario, loop):
        self.loop = loop
        super().__init__(scenario)

    @property
    def t(self):
        return self.zero - 3*p.SEC + self.loop.ns

    @t.setter
    def t(self, value):
        pass


class FakeObservations(Observations):
    """Model the WSS callbacks for the coroutine-only test double."""
    def freeze(self, ws, **kwargs):
        self.observe_frames(ws)
        if ws.closed:
            # A delayed wait_closed must not shift the simulated callbacks.
            for field in ("sent", "received"):
                if self.data[field] is not None:
                    self.data[field+"_ns"] = ws.closed_at
            if self.data["sent"] is not None:
                self.data["drain_ns"] = ws.closed_at
            for field in ("eof_ns", "transport_close_ns", "lost_ns"):
                self.data[field] = ws.closed_at
        super().freeze(ws, **kwargs)


class FakeSocket:
    def __init__(self, data, disconnect, close):
        self.incoming = iter(frames(data))
        self.disconnect = disconnect
        self.hang = close
        self.transport = Mock()
        self.closed = False
        self.recv_exc = None
        self.protocol = SimpleNamespace(close_sent=None, close_rcvd=None, close_rcvd_then_sent=None,
                                        state=OPEN, parser_exc=None)
        offset = data["start_mono_ns"] - 3*p.SEC
        self.observations = FakeObservations(lambda: offset + asyncio.get_running_loop().ns)
        self.observations.data["tls"] = True
        self.paused = False
        self.transport.get_write_buffer_size.return_value = 0
        self.observations.ssl = SimpleNamespace(_transport=self.transport)

    @property
    def connection_lost_waiter(self):
        if getattr(self, "client", None) is not None:
            return self.client.connection_lost_waiter
        return SimpleNamespace(done=lambda: self.closed, cancelled=lambda: False,
                               exception=lambda: None)

    async def recv(self, decode):
        assert decode is False
        if self.disconnect:
            raise ConnectionResetError
        d = next(self.incoming, None)
        if d is None:
            await asyncio.Future()
        else:
            await asyncio.sleep(0.25)
            return d["body"].encode()

    async def close(self):
        if self.hang:
            await asyncio.Future()
        self.protocol.close_sent = self.protocol.close_rcvd = SimpleNamespace(code=1000)
        self.protocol.close_rcvd_then_sent = False
        self.protocol.state = live.CLOSED
        self.closed_at = self.observations.now()
        self.closed = True

    async def wait_closed(self):
        assert self.closed


class FakeHTTP:
    def __init__(self):
        self.transport = Mock()
        self.request = None

    def write(self, data):
        assert self.request is None
        self.request = data.decode("ascii")

    async def drain(self):
        await asyncio.sleep(0.001)


class Transport(Lab):
    def setUp(self):
        super().setUp()
        self.starts = []
        self.calls = []
        self.context = live.tls()

    def run_fake(self, *, status=200, problem=None, disconnect=False, hang_close=False,
                 cancel=None, hanging=False, denied=False, ws_status=None, slow=False):
        self.starts.clear()
        self.calls.clear()
        ws = FakeSocket(self.data, disconnect, hang_close)
        self.ws = ws
        self.index += 1
        self.out = self.root/str(self.index)
        loop = Loop()
        self.addCleanup(loop.close)
        clock = ArtificialClock(self.data, loop)
        self.loop = loop

        async def open_ws(context):
            self.assertIs(context, self.context)
            self.starts.append(loop.ns)
            if ws_status:
                raise live.InvalidStatus(SimpleNamespace(status_code=ws_status))
            if problem == "hang":
                await asyncio.Future()
            if problem == "tls":
                raise ssl.SSLError
            await asyncio.sleep(0.05)
            return ws

        http_context = live.tls()

        async def connect(host, port, reader, **kwargs):
            self.assertEqual((host, port), ("fapi.binance.com", 443))
            self.assertEqual(kwargs, dict(server_hostname=host, ssl=http_context))
            self.assertIsNot(http_context, self.context)
            self.assertEqual(reader._limit, 32768)
            writer = FakeHTTP()
            self.calls.append((loop.ns, writer))
            if hanging:
                await asyncio.Future()
            if problem == "rest_tls":
                raise ssl.SSLError

            async def drain():
                path = writer.request.split(" ")[1]
                routes = pilot.model.plan["slots"].values()
                route = next(r for r in routes if r["path"] == path and
                             pilot.model.slots[r["rid"]]["state"] == "ACTIVE")
                d = http(self.data, route["feed"], route["slot"], route.get("interval"))
                content = d["body"].encode()
                if status != 200:
                    content = b"private page must not be logged"
                if denied:
                    content = b'{"code":-1,"msg":"denied"}'
                # Hang on body, not on dial. Earlier messages must still be recorded.
                reader.feed_data(f"HTTP/1.1 {status} X\r\nContent-Length: {len(content)}\r\n\r\n".encode())
                await asyncio.sleep(0.130 if status == 200 and not denied else 0.001)
                if slow and route["rid"] == "bookTicker.0":
                    return
                reader.feed_data(content)
                reader.feed_eof()

            writer.drain = drain
            return writer

        with archive.Writer(self.out) as writer, patch.object(live, "dial", open_ws), \
                patch.object(live, "http_connection", connect):
            transport = live.Public()
            transport.context = self.context
            transport.http_context = http_context
            pilot = collector.Pilot(writer, clock, transport)
            if cancel:
                loop.call_later(cancel[0], loop.send, cancel[1])
            try:
                result = loop.run_until_complete(transport.run(pilot))
            finally:
                self.assertEqual(asyncio.all_tasks(loop), set())
                self.assertFalse(loop.signals)
            return pilot.end(result)

    def test_strict_cli_no_io(self):
        args = ["capture", "--allow-public-network", "--seconds", "60", "--symbol",
                "BTCUSDT", "--out", str(self.root/"x")]
        invalid = [args[:1]+args[2:], args+["--url", "bad"], args+["--seconds", "60"],
                   args+["--allow-public-network"], args+["--out", "z"], args+["--symbol", "BTCUSDT"],
                   args[:2]+["--sec"]+args[3:], args[:3]+["060"]+args[4:],
                   args[:5]+["ETHUSDT"]+args[6:], args[:-2], [], ["demo", "--allow-public-network"]]
        with patch.object(live, "capture", side_effect=AssertionError):
            for case in invalid:
                self.assertEqual(self.cli(*case)[0], 2)
        self.assertEqual(self.cli(*args[:-1], self.root)[0], 2)
        self.assertFalse((self.root/"x").exists())

    def test_no_fallback_address_or_foreign_dns(self):
        loop = Loop()
        self.addCleanup(loop.close)
        # Bind the actual method on a FixedLoop subclass with no self-pipe.
        with patch.object(live.FixedLoop, "_make_self_pipe", lambda self: None), \
                patch.object(live.FixedLoop, "_close_self_pipe", lambda self: None), \
                patch.object(asyncio.SelectorEventLoop, "getaddrinfo", return_value=[1, 2]) as dns:
            target = live.FixedLoop()
            self.addCleanup(target.close)
            self.assertEqual(loop.run_until_complete(target.getaddrinfo("fapi.binance.com", 443)), [1])
            with self.assertRaises(ValueError):
                loop.run_until_complete(target.getaddrinfo("other.invalid", 443))
            dns.assert_awaited_once()
            target.close()

    def test_fixed_ws_tls_no_redirect(self):
        self.assertTrue(self.context.check_hostname)
        self.assertEqual(self.context.verify_mode, ssl.CERT_REQUIRED)
        self.assertIsNone(self.context.keylog_filename)
        with patch.object(live.g2io, "OneConnection") as connector:
            live.dial(self.context)
        a, k = connector.call_args
        self.assertEqual(a, ("wss://fstream.binance.com/public/stream?streams=btcusdt@depth",))
        self.assertIs(k["ssl"], self.context)
        self.assertEqual(k, dict(ssl=self.context, proxy=None, open_timeout=5, close_timeout=3,
                                 ping_interval=20, ping_timeout=10, max_size=1048576,
                                 max_queue=8, compression=None, create_connection=live.ObservedClient))
        redirect = live.InvalidStatus(SimpleNamespace(status_code=302, headers={"Location": "bad"}))
        self.assertIs(live.dial(self.context).process_redirect(redirect), redirect)
        self.assertEqual(self.run_fake(ws_status=302)["capture"], "HTTP_REFUSED")
        self.assertEqual(len(self.starts), 1)
        self.assertFalse(self.calls)

    def test_public_adapter_fake_bytes_complete(self):
        q = self.run_fake()
        self.assertEqual(q["origin"], "PUBLIC_CAPTURE")
        self.assertEqual(q["quality"], "COMPLETE", q["losses"])
        self.assertEqual(len(self.calls), 25)
        self.assertEqual(self.starts, [3*p.SEC])
        self.assertEqual(self.calls[0][0], self.calls[1][0])
        self.assertGreaterEqual(self.calls[2][0], 3050000000)
        expected = ["/fapi/v1/ticker/bookTicker?symbol=BTCUSDT"]*20 + [
            "/fapi/v1/premiumIndex?symbol=BTCUSDT"]*2 + [
            "/fapi/v1/depth?symbol=BTCUSDT&limit=1000",
            "/fapi/v1/klines?symbol=BTCUSDT&interval=5m&limit=120&endTime=1767225899999",
            "/fapi/v1/klines?symbol=BTCUSDT&interval=1h&limit=120&endTime=1767225599999"]
        requests = []
        for _, w in self.calls:
            requests.append(w.request)
            w.transport.abort.assert_called_once()
        self.assertCountEqual(requests, [
            f"GET {path} HTTP/1.1\r\nHost: fapi.binance.com\r\nAccept: application/json\r\n"
            "Accept-Encoding: identity\r\nConnection: close\r\n\r\n" for path in expected])
        self.assertEqual(archive.verify(self.out)["origin"], "PUBLIC_CAPTURE")
        self.assertTrue(self.ws.closed)

    def test_denial_stops_without_retry_or_body(self):
        for status in (301, 302, 403, 418, 429, 451):
            q = self.run_fake(status=status)
            self.assertEqual(q["capture"], "HTTP_REFUSED")
            self.assertLessEqual(len(self.calls), 2)
            self.assertIn("HTTP_"+str(status), q["losses"])
            self.assertNotIn(b"private page", (self.out/"raw.jsonl").read_bytes())
            self.assertEqual(next(r for r in self.raw() if r["type"] == "REPLY")["data"]["body"], "")
            self.assertFalse((self.out/"SEALED").exists())
        denied = self.run_fake(denied=True)
        self.assertEqual((denied["capture"], denied["stop_code"]), ("SERVER_DENIAL", -1))
        self.assertEqual(next(r for r in self.raw() if r["type"] == "REFUSAL")["data"]["code"], -1)
        self.assertFalse(any(r["type"] == "REPLY" for r in self.raw()))
        self.assertEqual(self.run_fake(problem="tls")["capture"], "TLS_ERROR")
        self.assertEqual(self.run_fake(problem="rest_tls")["capture"], "TLS_ERROR")

    def test_signal_before_and_during(self):
        for sec, sig in [(1.2, signal.SIGINT), (4.1, signal.SIGTERM)]:
            q = self.run_fake(cancel=(sec, sig))
            self.assertEqual(q["capture"], "CANCELLED")
            self.assertEqual(bool(self.calls), sec > 3)
            self.assertFalse((self.out/"SEALED").exists())
            self.assertEqual(self.raw()[-1]["type"], "END")

    def test_ws_failure_hung_dial_and_close(self):
        self.assertEqual(self.run_fake(disconnect=True)["capture"], "WS_ERROR")
        self.assertFalse((self.out/"SEALED").exists())
        q = self.run_fake(problem="hang")
        self.assertEqual(q["capture"], "WS_TIMEOUT")
        self.assertLessEqual(q["window_ns"], 5*p.SEC+2)
        q = self.run_fake(hang_close=True)
        self.assertEqual(q["close"], "CLOSE_TIMEOUT")
        self.assertEqual(q["quality"], "INCOMPLETE")
        self.assertLessEqual(self.loop.ns, 66*p.SEC+2)
        self.ws.transport.abort.assert_called_once()

    def test_hung_http_preserves_depth_and_deadline(self):
        q = self.run_fake(slow=True)
        self.assertEqual(q["counts"]["received_ws"], 239)
        self.assertEqual(q["losses"]["GET_TIMEOUT"], 1)
        self.assertEqual(q["losses"]["MISSED"], 1)
        q = self.run_fake(hanging=True)
        self.assertLessEqual(self.loop.ns, 63*p.SEC+2)
        self.assertEqual(q["capture"], "WINDOW_END")
        self.assertEqual(q["quality"], "INCOMPLETE")
        self.assertEqual(q["counts"]["received_ws"], 239)
