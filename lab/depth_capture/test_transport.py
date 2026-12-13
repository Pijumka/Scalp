"""Fake async transports for the production event loop. No public connection."""
import asyncio
from pathlib import Path
import ssl
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosedError, InvalidStatus
from websockets.frames import Close
from websockets.http11 import Response

from lab.depth_capture import demo as d, live, protocol as p
from lab.depth_capture.recording import Recording
from lab.depth_capture.verify import verify


async def silence(*args):
    await asyncio.Future()


class Clock:
    ms = 0

    def now(self):
        return d.ORIGIN + self.ms*p.MS, (d.EPOCH + self.ms)*p.MS

    async def sleep(self, seconds):
        self.ms += round(seconds * 1000)
        await asyncio.sleep(0)


class Feed:
    def __init__(self, clock, frames):
        self.clock = clock
        self.frames = iter(frames)

    async def recv(self, decode):
        item = next(self.frames, None)
        if item is None:
            await silence()
        if isinstance(item, Exception):
            raise item
        self.clock.ms = (item.mono_ns - d.ORIGIN) // p.MS
        return item.body


class Transport(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def open(self, name):
        rec = Recording(self.root / str(name), "capture")
        self.addCleanup(rec.raw.file.close)
        self.addCleanup(rec.results.file.close)
        return rec

    async def simulate(self, name, frames, get=silence, timer=False):
        rec = self.open(name)
        clock = Clock()
        info = dict(clock_trusted=False, rest_requests=0)
        await asyncio.wait_for(live.collect(rec, Feed(clock, frames), info, get=get,
                                            now=clock.now, wait=clock.sleep if timer else silence), 2)
        rec.finish(info)
        return verify(rec.path)

    async def test_parallel_rest_and_nonblocking_busy_deadline(self):
        clock = Clock()
        entered, third, done = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def get():
            entered.set()
            await third.wait()
            clock.ms = 180
            done.set()
            return 200, d.snapshot().body

        class Busy:
            i = 0

            async def recv(self, decode):
                self.i += 1
                if self.i == 1:
                    clock.ms = 100
                    return d.diff(100, 102, 105, 101).body
                if self.i == 2:
                    await entered.wait()
                    clock.ms = 120
                    return d.diff(120, 106, 106, 105).body
                if self.i == 3:
                    clock.ms = 150
                    third.set()
                    return d.diff(150, 107, 107, 106).body
                await done.wait()
                clock.ms = (self.i - 3) * 1000
                # A bad message at exactly 60s must be excluded.
                if clock.ms >= 60_000:
                    return b"not-json"
                return d.diff(clock.ms, self.i + 104, self.i + 104, self.i + 103).body

        rec = self.open("busy")
        info = dict(clock_trusted=False, rest_requests=0)
        await asyncio.wait_for(live.collect(rec, Busy(), info, get=get, now=clock.now,
                                            wait=silence), 2)
        rec.finish(info)
        report = verify(rec.path)
        self.assertTrue(report["success"], report)
        self.assertEqual(info["rest_requests"], 1)
        self.assertEqual(report["stats"]["first_sync_ms"], 180)
        self.assertIsNone(report["stats"]["age_E_ms"])
        rows = [p.decode(line) for line in (rec.path/"journal.jsonl").read_bytes().splitlines()]
        self.assertEqual([o["kind"] for o in rows[:5]], ["start", "ws", "ws", "ws", "rest"])
        self.assertEqual(rows[4]["requested_ns"], d.ORIGIN+100*p.MS)
        self.assertEqual(rows[-1]["kind"], "tick")
        self.assertEqual(rows[-1]["mono_ns"], d.ORIGIN+p.WINDOW)

    async def test_silence_emits_ticks_until_first_timeout(self):
        r = await self.simulate("quiet", [], timer=True)
        self.assertEqual(r["reason"], "SYNC_TIMEOUT")
        self.assertEqual(r["stats"]["ticks"], 32)
        self.assertEqual(r["stats"]["duration_ms"], 8000)
        self.assertEqual(r["measurements"]["rest_requests"], 0)
        self.assertFalse(r["success"])

    async def test_no_rest_on_bad_first_packet(self):
        get = AsyncMock()
        r = await self.simulate("bad", [d.frame("ws", 1, b'{}')], get)
        self.assertEqual(r["reason"], "BAD_ENVELOPE")
        get.assert_not_called()

    async def test_one_rest_and_immediate_stop_on_denial(self):
        for status in (301, 403, 418, 429, 451):
            get = AsyncMock(return_value=(status, b""))
            r = await self.simulate(status, [d.diff(100, 102, 105, 101)], get)
            self.assertEqual(r["reason"], f"HTTP_{status}")
            self.assertFalse(r["success"])
            self.assertTrue(r["verification"]["replay_match"])
            get.assert_awaited_once()

    async def test_rest_timeout_tls_oversize_and_incomplete_body(self):
        for i, (exc, code) in enumerate((
                (TimeoutError(), "REST_TIMEOUT"),
                (ssl.SSLCertVerificationError(), "TLS_ERROR"),
                (live.Oversize(p.MIB+4), "MESSAGE_LIMIT"),
                (asyncio.IncompleteReadError(b"short", 99), "REST_ERROR"))):
            get = AsyncMock(side_effect=exc)
            r = await self.simulate(i, [d.diff(100, 102, 105, 101)], get)
            self.assertEqual(r["reason"], code)
            self.assertFalse(r["success"])
            get.assert_awaited_once()
            if code == "MESSAGE_LIMIT":
                self.assertFalse(r["counters"]["rejected"]["exact"])

    async def test_disconnect_ping_and_ws_limit(self):
        for code in (1008, 1011, 1009):
            error = (ConnectionClosedError(Close(1008, ""), None) if code == 1008 else
                     ConnectionClosedError(None, Close(code, "keepalive ping timeout"
                                                        if code == 1011 else "too long")))
            r = await self.simulate(code, [error])
            self.assertFalse(r["success"])
            self.assertEqual(r["reason"], "MESSAGE_LIMIT" if code == 1009 else "DISCONNECT")
            if code == 1011:
                self.assertEqual(r["measurements"]["transport"], "PING_TIMEOUT")
            if code == 1009:
                self.assertEqual(r["counters"]["rejected"]["bytes"], p.MIB+1)
                self.assertEqual(r["counters"]["not_committed"], 1)

    async def test_ws_handshake_errors_single_attempt(self):
        failures = [(ssl.SSLCertVerificationError(), "TLS_ERROR"), (TimeoutError(), "OPEN_TIMEOUT")]
        for status in (302, 403, 418, 429, 451):
            response = Response(status, "status", Headers({"Location": "wss://example.invalid/"}))
            failures.append((InvalidStatus(response), f"HTTP_{status}"))
        for i, (exc, reason) in enumerate(failures):
            rec = self.open(i)
            dial = MagicMock()
            dial.return_value.__aenter__.side_effect = exc
            get = AsyncMock()
            info = {}
            with patch.object(live, "interface", return_value=None), \
                    patch.object(live, "clock_quality", return_value=None):
                await live.capture(rec, info, open_ws=dial, get=get)
            rec.finish(info)
            self.assertEqual(rec.reason, reason)
            self.assertFalse(verify(rec.path)["success"])
            self.assertFalse((rec.path/"COMPLETE").exists())
            dial.assert_called_once()
            get.assert_not_called()

    async def test_verified_tls_and_fixed_profiles(self):
        client = live.dial()  # constructor only, never awaited
        self.assertEqual(client.uri, "wss://fstream.binance.com/public/stream?streams=btcusdt@depth")
        tls = client.connection_kwargs["ssl"]
        self.assertTrue(tls.check_hostname)
        self.assertEqual(tls.verify_mode, ssl.CERT_REQUIRED)
        self.assertEqual(client.open_timeout, 5)
        redirect = InvalidStatus(Response(302, "", Headers({"Location": "wss://example.invalid/"})))
        self.assertIs(client.process_redirect(redirect), redirect)
        reader, writer = asyncio.StreamReader(), MagicMock()
        writer.drain = AsyncMock()
        reader.feed_data(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
        connect = AsyncMock(return_value=(reader, writer))
        with patch.object(asyncio, "open_connection", connect):
            self.assertEqual(await live.snapshot(), (200, b"{}"))
        connect.assert_awaited_once()
        self.assertEqual(connect.call_args.args, ("fapi.binance.com", 443))
        self.assertEqual(connect.call_args.kwargs["server_hostname"], "fapi.binance.com")
        self.assertTrue(connect.call_args.kwargs["ssl"].check_hostname)
        self.assertEqual(connect.call_args.kwargs["ssl"].verify_mode, ssl.CERT_REQUIRED)
        request = writer.write.call_args.args[0]
        self.assertTrue(request.startswith(b"GET /fapi/v1/depth?symbol=BTCUSDT&limit=1000 HTTP/1.1\r\n"))
        self.assertNotIn(b"Authorization", request)
        writer.transport.abort.assert_called_once()

    async def test_http_framing_and_body_limits(self):
        async def read(s):
            reader = asyncio.StreamReader()
            reader.feed_data(b"HTTP/1.1 200 OK\r\n"+s)
            reader.feed_eof()
            return await live.response(reader)
        chunked = b"Transfer-Encoding: chunked\r\n\r\n"
        self.assertEqual(await read(chunked+b"1\r\n{\r\n1\r\n}\r\n0\r\n\r\n"), (200, b"{}"))
        for data in (b"Content-Length: 1048577\r\n\r\n", chunked+b"100001\r\n"):
            with self.assertRaises(live.Oversize):
                await read(data)
        for data in (b"Content-Length: 1\r\nContent-Length: 1\r\n\r\nx",
                     b"Content-Length: 3\r\n"+chunked, chunked+b"x\r\n",
                     b"Content-Encoding: gzip\r\n\r\n"):
            with self.assertRaises(p.Fault):
                await read(data)
        with self.assertRaises(asyncio.IncompleteReadError):
            await read(b"Content-Length: 3\r\n\r\n{}")
