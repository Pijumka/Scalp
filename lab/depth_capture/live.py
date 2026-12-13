"""Opt-in fixed public profile. Imported only by capture and offline transport tests."""
import asyncio
import ctypes
from pathlib import Path
import ssl
import sys
import time

import websockets
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus, WebSocketException

from . import protocol as p


class OneConnection(connect):
    def process_redirect(self, exc):
        return exc  # websockets 16 follows redirects even for one await otherwise.


def dial():
    return OneConnection(p.WS_URL, ssl=ssl.create_default_context(), proxy=None,
                         open_timeout=5, close_timeout=3, ping_interval=20, ping_timeout=10,
                         max_size=p.MESSAGE, max_queue=8, compression=None)


def stamp():
    return time.monotonic_ns(), time.time_ns()


class Oversize(Exception):
    def __init__(self, size):
        self.size = size


async def response(reader):
    """One bounded HTTP/1.x response. No redirects, compression or connection reuse."""
    header = await reader.readuntil(b"\r\n\r\n")
    first, *lines = header[:-4].split(b"\r\n")
    parts = first.split(b" ", 2)
    if (len(parts) < 2 or parts[0] not in (b"HTTP/1.1", b"HTTP/1.0")
            or len(parts[1]) != 3 or not parts[1].isdigit()):
        raise p.Fault("HTTP_FORMAT")
    status = int(parts[1])
    if not 100 <= status <= 599:
        raise p.Fault("HTTP_FORMAT")
    if status != 200:
        return status, b""  # stop at denial, don't fetch or log error pages
    headers = {}
    for line in lines:
        name, sep, value = line.partition(b":")
        name = name.lower()
        if not sep or not name or name.strip() != name:
            raise p.Fault("HTTP_FORMAT")
        if name in (b"content-length", b"transfer-encoding", b"content-encoding"):
            if name in headers:
                raise p.Fault("HTTP_FORMAT")
            headers[name] = value.strip().lower()
    if headers.get(b"content-encoding", b"identity") != b"identity":
        raise p.Fault("HTTP_ENCODING")
    length = headers.get(b"content-length")
    encoding = headers.get(b"transfer-encoding")
    if length is not None:
        if encoding is not None or not length.isdigit() or len(length) > 18:
            raise p.Fault("HTTP_FORMAT")
        if int(length) > p.MESSAGE:
            raise Oversize(int(length))
        return status, await reader.readexactly(int(length))
    if encoding != b"chunked":
        raise p.Fault("HTTP_FRAMING")
    body = bytearray()
    while True:
        token = (await reader.readuntil(b"\r\n"))[:-2].split(b";", 1)[0]
        if not 1 <= len(token) <= 16 or token.strip(b"0123456789abcdefABCDEF"):
            raise p.Fault("HTTP_CHUNK")
        size = int(token, 16)
        if len(body) + size > p.MESSAGE:
            raise Oversize(len(body) + size)
        if not size:
            if await reader.readexactly(2) != b"\r\n":
                raise p.Fault("HTTP_TRAILER")
            return status, bytes(body)
        body += await reader.readexactly(size)
        if await reader.readexactly(2) != b"\r\n":
            raise p.Fault("HTTP_CHUNK")


async def snapshot():
    reader, writer = await asyncio.open_connection(
        p.HOST, 443, ssl=ssl.create_default_context(), server_hostname=p.HOST, limit=32_768)
    try:
        request = (f"GET {p.PATH} HTTP/1.1\r\nHost: {p.HOST}\r\n"
                   "Accept: application/json\r\nAccept-Encoding: identity\r\nConnection: close\r\n\r\n")
        writer.write(request.encode("ascii"))
        await writer.drain()
        return await response(reader)
    finally:
        # Never leave a worker thread finishing an HTTP request after cancellation.
        writer.transport.abort()


async def collect(rec, ws, info, get=snapshot, now=stamp, wait=asyncio.sleep):
    start, utc = now()
    rec.offer(p.Frame("start", start, utc))
    deadline = start + p.WINDOW
    wake = asyncio.Event()
    requested = False

    def submit(frame):
        rec.offer(frame)
        wake.set()

    async def receive():
        while not rec.stop_requested:
            body = await ws.recv(decode=False)
            submit(p.Frame("ws", *now(), body))
            # recv() may return immediately for an arbitrarily long backlog.
            await asyncio.sleep(0)

    async def timer():
        while not rec.stop_requested:
            remaining = deadline - now()[0]
            if remaining > 0:
                await wait(min(p.TICK, remaining) / 1e9)
            submit(p.Frame("tick", *now()))

    async def request():
        started = now()[0]
        if started >= deadline:
            submit(p.Frame("tick", *now()))
            return
        info["rest_requests"] += 1
        async with asyncio.timeout(5):
            status, body = await get()
            submit(p.Frame("rest", *now(), body, status, started))

    async def guard(task, source):
        try:
            await task()
        except ConnectionClosed as exc:
            info["ws_close_in"] = exc.rcvd.code if exc.rcvd else None
            info["ws_close_out"] = exc.sent.code if exc.sent else None
            if exc.sent and exc.sent.reason == "keepalive ping timeout":
                info["transport"] = "PING_TIMEOUT"
            if exc.sent and exc.sent.code == 1009:
                rec.seen["ws"] += 1
                rec.reject("ws", "MESSAGE_LIMIT", p.MESSAGE + 1, exact=False)
            else:
                submit(p.Frame("disconnect", *now()))
        except Oversize as exc:
            rec.seen["rest"] += 1
            rec.reject("rest", "MESSAGE_LIMIT", exc.size, exact=False)
        except p.Fault as exc:
            rec.seal(str(exc))
        except ssl.SSLError:
            rec.seal("TLS_ERROR")
        except TimeoutError:
            rec.seal(source + "_TIMEOUT")
        except (OSError, EOFError, WebSocketException, asyncio.LimitOverrunError):
            if source == "WS":
                submit(p.Frame("disconnect", *now()))
            else:
                rec.seal(source + "_ERROR")
        except Exception:
            rec.seal("INTERNAL_ERROR")
            raise
        finally:
            wake.set()

    tasks = [asyncio.create_task(guard(receive, "WS")), asyncio.create_task(guard(timer, "TIMER"))]
    try:
        while not rec.stop_requested:
            if not rec.pending:
                wake.clear()
                await wake.wait()
                continue
            rec.consume()
            if rec.model.first_diff is not None and not requested and not rec.stop_requested:
                requested = True
                tasks.append(asyncio.create_task(guard(request, "REST")))
            await asyncio.sleep(0)
    finally:
        info["stop_ns"] = now()[0]
        for task in tasks:
            task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        rec.drain()
        if any(isinstance(result, Exception) for result in results):
            rec.abort("INTERNAL_ERROR")


def interface():
    """Only attribute a default route if unambiguous. Never probe a remote host."""
    try:
        rows = Path("/proc/net/route").read_text().splitlines()[1:]
        names = {r[0] for line in rows if len(r := line.split()) >= 8 and
                 r[1] == r[7] == "00000000" and int(r[3], 16) & 1}
        if len(names) == 1:
            return names.pop()
    except (OSError, ValueError):
        pass
    return None


def counter(name):
    if name:
        try:
            base = Path("/sys/class/net") / name / "statistics"
            return tuple(int((base / f"{field}_bytes").read_text()) for field in ("rx", "tx"))
        except (OSError, ValueError):
            pass
    return None


def clock_quality():
    """Read-only glibc ntp_gettimex on 64-bit Linux. No time server queries."""
    if sys.platform != "linux" or ctypes.sizeof(ctypes.c_long) != 8:
        return None

    class Timeval(ctypes.Structure):
        _fields_ = [(name, ctypes.c_long) for name in
                    ("sec", "usec", "maxerror", "esterror", "tai", "r1", "r2", "r3", "r4")]

    try:
        sample = Timeval()
        state = ctypes.CDLL(None).ntp_gettimex(ctypes.byref(sample))
        return dict(state=state, max_error_us=sample.maxerror)
    except (OSError, AttributeError):
        return None


async def capture(rec, info, open_ws=dial, get=snapshot):
    info["rest_requests"] = 0
    if websockets.__version__ != "16.0":
        rec.seal("DEPENDENCY_VERSION")
        return
    name = interface()
    before = counter(name)
    initial = clock_quality()
    try:
        async with open_ws() as ws:
            await collect(rec, ws, info, get=get)
    except InvalidStatus as exc:
        rec.abort(f"HTTP_{exc.response.status_code}")
    except ssl.SSLError:
        rec.abort("TLS_ERROR")
    except TimeoutError:
        rec.abort("OPEN_TIMEOUT" if rec.origin is None else "CLOSE_TIMEOUT")
    except (WebSocketException, OSError):
        rec.abort("TRANSPORT_ERROR")
    finally:
        after = counter(name)
        final = clock_quality()
        info.update(interface=name, network_source="/proc/net/route + /sys/class/net/statistics",
                    clock_source="Linux ntp_gettimex", clock_samples=[initial, final],
                    clock_trusted=all(s is not None and s["state"] == 0 and
                                      0 <= s["max_error_us"] <= 50_000 for s in (initial, final)))
        if before and after and interface() == name and all(b >= a for a, b in zip(before, after)):
            info.update(rx_bytes=after[0] - before[0], tx_bytes=after[1] - before[1])
