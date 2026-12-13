"""Optional local TLS integration. Bind only loopback, use no external hosts."""
import asyncio
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import tempfile
import unittest

from websockets.asyncio.server import serve

from lab.depth_capture import demo, live, protocol as p
from lab.depth_capture.recording import Recording
from lab.depth_capture.verify import verify


@unittest.skipUnless(shutil.which("openssl"), "requires openssl for temporary certificate")
class Loopback(unittest.IsolatedAsyncioTestCase):
    async def test_real_local_wss_and_split_https_body(self):
        try:
            with socket.socket() as test:
                test.bind(("127.0.0.1", 0))
        except OSError as exc:
            self.skipTest(f"IPv4 loopback unavailable: {exc}")
        with tempfile.TemporaryDirectory() as folder:
            cert, key = Path(folder)/"cert.pem", Path(folder)/"key.pem"
            subprocess.run(["openssl", "req", "-x509", "-newkey", "ec",
                            "-pkeyopt", "ec_paramgen_curve:prime256v1",
                            "-nodes", "-days", "1", "-subj", "/CN=localhost",
                            "-addext", "subjectAltName=IP:127.0.0.1",
                            "-keyout", key, "-out", cert], check=True, capture_output=True)
            server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server.load_cert_chain(cert, key)
            client = ssl.create_default_context(cafile=str(cert))
            rec = Recording(Path(folder)/"run", "capture")
            self.addCleanup(rec.raw.file.close)
            self.addCleanup(rec.results.file.close)
            first_part = asyncio.Event()
            pong_ok = asyncio.Event()

            async def handle_http(reader, writer):
                await reader.readuntil(b"\r\n\r\n")
                body = demo.snapshot().body
                writer.write(f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode())
                writer.write(body[:10])
                await writer.drain()
                first_part.set()
                async with asyncio.timeout(3):
                    while rec.model.diffs < 2:
                        await asyncio.sleep(0.001)
                writer.write(body[10:])
                await writer.drain()
                writer.close()
                await writer.wait_closed()

            async def handle_ws(ws):
                pong = await ws.ping(b"g2")
                await asyncio.wait_for(pong, 2)
                pong_ok.set()
                await ws.send(demo.diff(100, 102, 105, 101).body)
                await asyncio.wait_for(first_part.wait(), 2)
                await ws.send(demo.diff(120, 109, 110, 105).body)
                async with asyncio.timeout(3):
                    while not rec.model.synced:
                        await asyncio.sleep(0.001)
                await ws.send(demo.diff(200, 111, 111, 110).body)
                await ws.close(code=1000)

            async with await asyncio.start_server(handle_http, "127.0.0.1", 0, ssl=server) as http, \
                    serve(handle_ws, "127.0.0.1", 0, ssl=server) as feed:
                port = feed.sockets[0].getsockname()[1]
                rest_port = http.sockets[0].getsockname()[1]

                async def local_get():
                    reader, writer = await asyncio.open_connection("127.0.0.1", rest_port, ssl=client)
                    try:
                        writer.write(b"GET /depth HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
                        await writer.drain()
                        return await live.response(reader)
                    finally:
                        writer.close()
                        await writer.wait_closed()

                info = dict(clock_trusted=False, rest_requests=0)
                async with live.OneConnection(f"wss://127.0.0.1:{port}/public/stream",
                                              ssl=client, proxy=None, compression=None) as ws:
                    await asyncio.wait_for(live.collect(rec, ws, info, get=local_get), 6)
            rec.finish(info)
            report = verify(rec.path)
            self.assertTrue(pong_ok.is_set())
            self.assertEqual(info["rest_requests"], 1)
            self.assertEqual(info["ws_close_in"], 1000)
            rows = (rec.path/"journal.jsonl").read_bytes().splitlines()
            kinds = [p.decode(row)["kind"] for row in rows]
            self.assertEqual([k for k in kinds if k != "tick"],
                             ["start", "ws", "ws", "rest", "ws", "disconnect"])
            self.assertTrue(report["stats"]["followup"])
            self.assertEqual(report["reason"], "DISCONNECT")
            self.assertTrue(report["verification"]["replay_match"])
            self.assertFalse(report["success"])
