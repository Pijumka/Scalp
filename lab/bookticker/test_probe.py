"""Offline checks. No Binance access, no application imports."""
import asyncio
from contextlib import redirect_stdout, redirect_stderr
import io
import json
from pathlib import Path
import shutil
import ssl
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from websockets.asyncio.server import serve
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosedError, ConnectionClosedOK, InvalidStatus
from websockets.frames import Close
from websockets.http11 import Response

import probe as p

E = 1_800_000_000_000
MS = p.MS
M0 = 7 * p.SECOND
W0 = E * MS
BTC = "BTCUSDT"


def event(symbol=BTC, **fields):
    data = dict(e="bookTicker", E=E, T=E - 3, u=1, s=symbol, b="100.00",
                B="0.121", a="100.01", A="11")
    data.update(fields)
    return json.dumps(dict(stream=symbol.lower() + "@bookTicker", data=data),
                      ensure_ascii=False, separators=(",", ":"))


def begin(seconds=60, bound=None):
    window = p.Window(seconds, bound)
    window.begin(M0, W0)
    return window


def feed(window, offset_ms, message, skew_ms=0):
    window.ingest(message, M0 + offset_ms * MS, W0 + (offset_ms + skew_ms) * MS)


def finish(window, skew_ms=0):
    window.finish(window.deadline, W0 + window.seconds * p.SECOND + skew_ms * MS)
    window.stop = "WINDOW_END"
    return window.report()


class Statistics(unittest.TestCase):
    def test_signed_nearest_rank_and_precision(self):
        d = p.Distribution()
        self.assertIsNone(d.summary()["p99"])
        for n in range(-49, 51):
            d.add(n * MS + 41_234)
        self.assertEqual(d.summary(), dict(n=100, min=-48.958766, p50=0,
                                          p95=45, p99=49, max=50.041234))
        for ns, expected in ((1234_800_000, 1235), (-1234_800_000, -1235),
                             (10_006_000_000, 10_010)):
            dist = p.Distribution()
            for v in [ns - 10 * MS, ns, ns + 10 * MS]:
                dist.add(v)
            self.assertEqual(dist.summary()["p50"], expected)

    def test_two_windows_and_traffic(self):
        for seconds in (60, 900):
            w = begin(seconds)
            size = 0
            for symbol in p.SYMBOLS:
                msg = event(symbol, extra="тест")
                size += len(msg.encode())
                feed(w, 0, msg)
            feed(w, seconds * 1000, event())  # End excluded.
            r = finish(w)
            self.assertEqual(p.status(r), 0)
            total = r["total"]
            self.assertEqual(total["valid"], 8)
            self.assertEqual(total["received"], 8)
            self.assertEqual(total["payload_bytes"], size)
            self.assertAlmostEqual(total["valid_per_s"], 8 / seconds)
            self.assertAlmostEqual(total["GB_day"], size / seconds * 86400 / 1e9)
            self.assertAlmostEqual(total["GB_30d"], total["GB_day"] * 30)
            for s, row in r["symbols"].items():
                self.assertEqual(row["payload_bytes"], len(event(s, extra="тест").encode()))
                self.assertEqual(row["valid_per_s"], 1 / seconds)
                self.assertEqual(row["final_silence_ms"], seconds * 1000)
                self.assertIsNone(row["gap_ms"]["max"])
                self.assertEqual(row["top_gaps"], [])

    def test_delayed_delivery_and_neighbours(self):
        w = begin()
        # Exchange moves 10 ms while receiver is stalled for 500 ms.
        for i, t in enumerate([20, 520, 530, 730, 810, 1010]):
            feed(w, t, event(E=E + i * 10, u=1 + i * 5000))
            feed(w, t, event("ETHUSDT", E=E + i, u=i))
        r = finish(w)
        row = r["symbols"][BTC]
        self.assertEqual(row["gap_ms"], dict(n=5, min=10, p50=200, p95=500, p99=500, max=500))
        gaps = row["top_gaps"]
        self.assertEqual([x["gap_ms"] for x in gaps], [500, 200, 200])
        self.assertEqual([x["before"]["received_ms"] for x in gaps], [20, 530, 810])
        self.assertEqual(gaps[0]["before"]["E"], E)
        self.assertEqual(gaps[0]["after"]["E"], E + 10)
        self.assertEqual(gaps[0]["delta_E_ms"], 10)
        self.assertEqual(gaps[0]["before"]["age_ms"], 20)
        self.assertEqual(gaps[0]["after"]["age_ms"], 510)
        self.assertEqual(row["u_non_increasing"], 0)
        self.assertEqual(row["initial_wait_ms"], 20)
        self.assertEqual(r["total"]["invalid"], 0)
        self.assertNotIn("loss", row)

    def test_wall_step_does_not_change_gaps(self):
        w = begin(bound=20)
        feed(w, 10, event())
        feed(w, 50, event(E=E + 40, u=2), skew_ms=-40)
        r = finish(w, skew_ms=-40)
        row = r["symbols"][BTC]
        self.assertEqual(row["negative"], 1)
        self.assertEqual(row["below_bound"], 1)
        self.assertEqual(row["age_ms"]["min"], -30)
        self.assertEqual(row["gap_ms"]["max"], 40)
        self.assertEqual(r["clock"]["steps_ge_5ms"], 1)
        self.assertEqual(r["clock"]["offset_change_ms"], -40)
        self.assertTrue(r["clock"]["warning"])

    def test_constant_bias_is_invisible_to_clock_drift(self):
        w = p.Window(60, 5)
        w.begin(M0, W0 - 20 * MS)
        feed(w, 16, event(), skew_ms=-20)
        feed(w, 18, event(E=E + 8, u=2), skew_ms=-20)
        r = finish(w, skew_ms=-20)
        self.assertEqual(r["clock"]["range_ms"], 0)
        self.assertTrue(r["clock"]["warning"])
        self.assertEqual(r["symbols"][BTC]["negative"], 2)
        self.assertEqual(r["symbols"][BTC]["below_bound"], 1)

    def test_negative_ages_kept_with_or_without_bound(self):
        for bound, warning in ((None, True), (2, False), (1, True)):
            w = begin(bound=bound)
            for s in p.SYMBOLS:
                feed(w, 0, event(s, E=E + 2))
            r = finish(w)
            self.assertEqual(r["clock"]["warning"], warning)
            self.assertEqual(p.status(r), int(warning))
            self.assertEqual(r["symbols"][BTC]["age_ms"]["min"], -2)
            self.assertEqual(r["symbols"][BTC]["negative"], 1)
            self.assertIsNotNone(r["total"]["GB_day"])

    def test_invalid_frame_suppresses_projection_even_with_all_symbols(self):
        w = begin()
        for s in p.SYMBOLS:
            feed(w, 20, event(s))
        feed(w, 160, event(E="invalid"))
        r = finish(w)
        self.assertEqual(r["missing"], [])
        self.assertEqual(r["total"]["invalid"], 1)
        self.assertIsNone(r["total"]["GB_day"])
        self.assertEqual(p.status(r), 1)

    def test_sequence_anomalies_kept(self):
        w = begin()
        feed(w, 100, event(E=E + 10, u=10))
        feed(w, 100, event(E=E, u=9))
        row = finish(w)["symbols"][BTC]
        self.assertEqual((row["E_backwards"], row["u_non_increasing"]), (1, 1))
        self.assertEqual(row["valid"], 2)
        self.assertEqual(row["top_gaps"][0]["delta_E_ms"], -10)

    def test_invalid_messages_accounted_once(self):
        w = begin()
        bad = [event(e="trade"), event(s="ETHUSDT"), event(E=True),
               event(T=-1), event(st=2), event(st=True), event(u=False),
               event(B="NaN"), event(a="99"), event(b="0"), event(A=1)]
        other = [b"raw", "[", "null", '{"a":1,"a":2}', '{"a":NaN}',
                 '{"stream":[]}', event("OTHER")]
        good = [event(st=1), event(st="1")]
        for msg in bad + other + good:
            feed(w, 100, msg)
        r = finish(w)
        row = r["symbols"][BTC]
        self.assertEqual(row["invalid"], dict(event=1, symbol=1, time=2, not_um=2,
                                              update_id=1, number=2, quote=2))
        self.assertEqual(r["unassigned"], dict(binary=1, json=3, envelope=1, stream=2))
        self.assertEqual(r["total"]["invalid"], len(bad) + len(other))
        self.assertEqual(row["received"], len(bad) + 2)
        self.assertEqual(row["valid_bytes"], sum(map(len, good)))
        self.assertEqual(row["payload_bytes"] + r["unassigned_bytes"], r["total"]["payload_bytes"])
        self.assertEqual(r["symbols"]["ETHUSDT"]["received"], 0)
        self.assertIsNone(r["total"]["GB_day"])
        self.assertEqual(p.status(r), 1)

    def test_one_silent_instrument(self):
        w = begin()
        for symbol in p.SYMBOLS[:-1]:
            feed(w, 100, event(symbol))
        r = finish(w)
        self.assertTrue(r["complete"])
        self.assertEqual(r["missing"], ["DOGEUSDT"])
        self.assertIsNone(r["total"]["GB_30d"])
        self.assertEqual(p.status(r), 1)

    def test_histogram_bounded(self):
        d = p.Distribution()
        for i in range(100_000):
            d.add(i * 500)
        self.assertLessEqual(len(d.bins), 501)
        self.assertEqual(d.n, 100_000)


class FakeFeed:
    latency = 0.075

    def __init__(self, *items, failure=None):
        self.items = iter(items)
        self.failure = failure
        self.calls = 0
        self.t = 0
        self.exited = False

    def dial(self):
        self.calls += 1
        return self

    def stamp(self):
        return M0 + self.t * MS, W0 + self.t * MS

    async def __aenter__(self):
        if self.failure:
            raise self.failure
        return self

    async def __aexit__(self, *args):
        self.exited = True

    async def recv(self):
        item = next(self.items)
        if item is None:
            await asyncio.Future()
        self.t, result = item
        if isinstance(result, Exception):
            raise result
        return result

    def run(self, seconds=60):
        w = p.Window(seconds)
        asyncio.run(p.collect(w, self.dial, self.stamp))
        assert self.calls == 1
        return w.report()


class Transport(unittest.TestCase):
    @unittest.skipUnless(shutil.which("openssl"), "requires openssl for temporary loopback cert")
    def test_loopback_tls_and_pong(self):
        async def handler(ws):
            pong = await ws.ping(b"lab")
            await asyncio.wait_for(pong, 2)
            for symbol in p.SYMBOLS:
                await ws.send(event(symbol))
            await ws.close(code=1000)

        async def exchange():
            async with serve(handler, "127.0.0.1", 0, ssl=server_tls) as server:
                port = server.sockets[0].getsockname()[1]

                def local():
                    return p.SingleConnect(f"wss://127.0.0.1:{port}/public/stream",
                                           ssl=client_tls, proxy=None, compression=None)

                w = p.Window(60)
                await asyncio.wait_for(p.collect(w, local), 5)
                return w.report()

        with tempfile.TemporaryDirectory() as folder:
            key, cert = Path(folder) / "key.pem", Path(folder) / "cert.pem"
            subprocess.run(["openssl", "req", "-x509", "-newkey", "ec",
                            "-pkeyopt", "ec_paramgen_curve:prime256v1",
                            "-nodes", "-days", "1", "-subj", "/CN=localhost",
                            "-addext", "subjectAltName=IP:127.0.0.1",
                            "-keyout", key, "-out", cert], check=True, capture_output=True)
            server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server_tls.load_cert_chain(cert, key)
            client_tls = ssl.create_default_context(cafile=str(cert))
            result = asyncio.run(exchange())
        self.assertEqual(result["close_received"], 1000)
        self.assertEqual(result["stop"], "DISCONNECTED")
        self.assertEqual(result["total"]["received"], 8)
        self.assertEqual(result["total"]["payload_bytes"], sum(len(event(s)) for s in p.SYMBOLS))
        self.assertFalse(result["complete"])

    def test_exact_url_and_no_redirects(self):
        symbols = "btc eth sol bnb xrp ada link doge".split()
        expected = "/".join(s + "usdt@bookTicker" for s in symbols)
        client = p.open_feed()
        self.assertEqual(client.uri, "wss://fstream.binance.com/public/stream?streams=" + expected)
        redirect = InvalidStatus(Response(302, "", Headers({"Location": "wss://example.org"})))
        self.assertIs(client.process_redirect(redirect), redirect)
        self.assertEqual(client.connection_kwargs["ssl"].verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(client.connection_kwargs["ssl"].check_hostname)

    def test_deadline_even_with_buffered_messages(self):
        for seconds in (60, 900):
            ws = FakeFeed(*[(1, event(s)) for s in p.SYMBOLS], (seconds * 1000 + 1, event()))
            r = ws.run(seconds)
            self.assertTrue(ws.exited)
            self.assertEqual(p.status(r), 0)
            self.assertEqual(r["elapsed_s"], seconds)
            self.assertEqual(r["total"]["valid"], 8)
            self.assertEqual(r["last_ping_rtt_ms"], 75)

    def test_silent_real_timeout(self):
        # Exercise asyncio cancellation without waiting one minute.
        w = p.Window(0.02)
        ws = FakeFeed(None)
        asyncio.run(p.collect(w, ws.dial))
        r = w.report()
        self.assertTrue(ws.exited)
        self.assertEqual(r["stop"], "WINDOW_END")
        self.assertEqual(r["elapsed_s"], 0.02)
        self.assertEqual(r["total"]["valid"], 0)
        self.assertIsNone(r["symbols"][BTC]["age_ms"]["min"])
        self.assertEqual(p.status(r), 1)

    def test_handshake_failures(self):
        for code in (301, 401, 403, 418, 429, 451, 503):
            with self.subTest(code=code):
                r = FakeFeed(failure=InvalidStatus(Response(code, "", Headers()))).run()
                self.assertEqual(r["http_status"], code)
                self.assertEqual(p.status(r), 3 if code in (301, 503) else 4)
                self.assertEqual(r["elapsed_s"], 0)
                self.assertIsNone(r["total"]["GB_day"])
                self.assertIsNone(r["symbols"][BTC]["valid_per_s"])
        for error, expected in ((ssl.SSLCertVerificationError(), "TLS_ERROR"),
                                (TimeoutError(), "TIMEOUT"), (OSError(), "TRANSPORT_ERROR")):
            r = FakeFeed(failure=error).run()
            self.assertEqual(r["stop"], expected)
            self.assertEqual(r["disconnects"], 0)
            self.assertEqual(p.status(r), 3)

    def test_disconnect_keeps_partial_data(self):
        for error, expected in (
                (ConnectionClosedError(None, None), "DISCONNECTED"),
                (ConnectionClosedOK(Close(1000, ""), None), "DISCONNECTED"),
                (ConnectionClosedError(Close(1008, ""), None), "ACCESS_DENIED"),
                (ConnectionClosedError(None, Close(1011, "keepalive ping timeout")), "PING_TIMEOUT"),
                (TimeoutError(), "TIMEOUT"), (OSError(), "TRANSPORT_ERROR")):
            with self.subTest(reason=expected):
                ws = FakeFeed(*[(10, event(s)) for s in p.SYMBOLS], (2000, error))
                r = ws.run()
                self.assertTrue(ws.exited)
                self.assertEqual(r["stop"], expected)
                self.assertEqual(r["disconnects"], 1)
                self.assertEqual(r["symbols"][BTC]["disconnects"], 1)
                self.assertFalse(r["complete"])
                self.assertEqual(r["total"]["valid_per_s"], 4)
                self.assertIsNone(r["total"]["GB_day"])
                self.assertEqual(p.status(r), 4 if expected == "ACCESS_DENIED" else 3)

    def test_server_error_stops_immediately(self):
        for msg in ('{"code":-1,"msg":"denied"}', '{"data":{"error":"denied"}}',
                    '{"data":{"e":"error"}}'):
            ws = FakeFeed((1, msg), (10, event()))
            r = ws.run()
            self.assertEqual(r["unassigned"], {"server_error": 1})
            self.assertEqual(r["stop"], "SERVER_ERROR")
            self.assertEqual(p.status(r), 3)
            self.assertEqual(r["total"]["valid"], 0)
            self.assertTrue(ws.exited)


class CLI(unittest.TestCase):
    def test_compact_and_json_same_run(self):
        frames = [(t, event(s, u=t, E=E + t - 10)) for t in (10, 30, 50, 180)
                  for s in p.SYMBOLS]
        ws = FakeFeed(*frames, (60_000, event()))
        real = p.collect

        async def offline(window):
            await real(window, ws.dial, ws.stamp)

        with tempfile.TemporaryDirectory() as folder, patch.object(p, "collect", offline):
            path = Path(folder) / "report.json"
            args = ["--seconds", "60", "--json-file", str(path)]
            out = io.StringIO()
            with redirect_stdout(out):
                self.assertEqual(p.main(args), 0)
            result = json.loads(path.read_text())
            self.assertEqual(result["total"]["valid"], 32)
            self.assertEqual(result["symbols"][BTC]["top_gaps"][0]["gap_ms"], 130)
            self.assertGreater(result["process"]["peak_rss_MiB"], 0)
            self.assertIn("RX 32 OK 32 bad 0", out.getvalue())
            self.assertLessEqual(max(map(len, out.getvalue().splitlines())), 42)
            with self.assertRaises(SystemExit), redirect_stderr(io.StringIO()):
                p.main(args)
            self.assertEqual(ws.calls, 1)
            self.assertEqual(json.loads(path.read_text()), result)

    def test_invalid_args_no_network(self):
        with patch.object(p, "collect") as collect:
            for args in ([], ["--seconds", "300"], ["--seconds", "60", "--json-file", "-"],
                         ["--seconds", "60", "--clock-bound-ms", "nan"],
                         ["--seconds", "60", "--clock-bound-ms", "-1"]):
                with self.assertRaises(SystemExit), redirect_stderr(io.StringIO()):
                    p.main(args)
            collect.assert_not_called()


if __name__ == "__main__":
    unittest.main()
