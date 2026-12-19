"""Opt-in public adapter. No network operations on import."""
import asyncio
from pathlib import Path
import signal
import ssl
import time

import websockets
from websockets.asyncio.client import ClientConnection
from websockets.frames import CloseCode
from websockets.protocol import CLOSED, OPEN
from websockets.exceptions import ConnectionClosed, InvalidStatus, WebSocketException
from lab.depth_capture import live as g2io

from . import closing
from .archive import Writer
from .collector import Pilot
from .protocol import g2, SEC, stamp, require


class FixedLoop(asyncio.SelectorEventLoop):
    """Use only the first OS address. Do not have asyncio cycle through fallbacks."""
    async def getaddrinfo(self, host, port, **kwargs):
        require(host in (g2.HOST, "fstream.binance.com") and port == 443, "unexpected origin")
        addresses = await super().getaddrinfo(host, port, **kwargs)
        return addresses[:1]


class SystemClock:
    def __init__(self):
        self.boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()

    @staticmethod
    def now():
        return time.monotonic_ns()

    def sample(self):
        begin = self.now()
        utc = time.time_ns()
        q = g2io.clock_quality() or dict(state=None, max_error_us=None)
        return stamp(begin, utc, q["state"], q["max_error_us"], self.now()-begin)


def tls():
    # Avoid environment-controlled proxies, CA paths and SSLKEYLOGFILE.
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(cafile="/etc/ssl/certs/ca-certificates.crt")
    return context


def dial(context):
    return g2io.OneConnection(g2.WS_URL, ssl=context, proxy=None, open_timeout=5,
                              close_timeout=3, ping_interval=20, ping_timeout=10,
                              max_size=g2.MESSAGE, max_queue=8, compression=None)


async def get(context, route, receive, deadline, now):
    reader, writer = await asyncio.open_connection(g2.HOST, 443, ssl=context,
                                                   server_hostname=g2.HOST, limit=32768)
    try:
        if now() >= deadline:
            raise TimeoutError
        # route is generated locally by plan(), never from an input file.
        request = (f"GET {route['path']} HTTP/1.1\r\nHost: {g2.HOST}\r\n"
                   "Accept: application/json\r\nAccept-Encoding: identity\r\nConnection: close\r\n\r\n")
        writer.write(request.encode("ascii"))
        await writer.drain()
        status, body = await g2io.response(reader)
        receive(body, route, status)
    finally:
        writer.transport.abort()


def transport_ended(ws):
    # In 16.0 eof_received() alone can set CLOSED. Only connection_lost()
    # resolves the waiter that wait_closed() shields.
    waiter = ws.connection_lost_waiter
    return (ws.protocol.state is CLOSED and waiter.done() and
            not waiter.cancelled() and waiter.exception() is None)


async def close_socket(ws, trace, now):
    # 16.0 close() swallows ConnectionClosed, including one chained from
    # a failed write/drain. In that case send_context aborts the transport
    # itself without necessarily setting recv_exc. Observe the FIRST abort.
    if not isinstance(ws, ClientConnection):
        return await ws.close()
    wire = ws.transport
    started_open = ws.protocol.state is OPEN

    class ObservedTransport:
        def __getattr__(self, attr):
            return getattr(wire, attr)

        def abort(self):
            # An already closed connection may get a redundant abort.
            if "snapshot_ns" not in trace and (started_open or not transport_ended(ws)):
                snapshot(ws, trace)
                trace["io_error"] = True
                trace["snapshot_ns"] = now()
            try:
                return wire.abort()
            except Exception:
                trace["cleanup_error"] = True
                raise

    ws.transport = ObservedTransport()
    try:
        await ws.close()
        require("snapshot_ns" not in trace, "forced abort during close")
    finally:
        ws.transport = wire


def snapshot(ws, trace):
    """Keep independent evidence even if one client field is unavailable."""
    for key, attr in (("sent", "close_sent"), ("received", "close_rcvd")):
        try:
            frame = getattr(ws.protocol, attr)
            if frame is not None:
                code = frame.code
                if isinstance(code, CloseCode):
                    code = int(code)
                require(closing.valid_code(code))
                trace[key] = code
        except Exception:
            trace["evidence_error"] = True
    try:
        trace["transport_ended"] = transport_ended(ws)
    except Exception:
        trace["evidence_error"] = True
    for attr in ("recv_exc", "parser_exc"):
        try:
            obj = ws if attr == "recv_exc" else ws.protocol
            if getattr(obj, attr) is not None:
                trace["io_error"] = True
        except Exception:
            trace["evidence_error"] = True


class Public:
    origin = "PUBLIC_CAPTURE"

    def __init__(self):
        self.context = None
        self.ws = self.error = None
        self.alert = asyncio.Event()
        self.tasks = []
        self.close_trace = None

    def wake(self):
        self.alert.set()

    def halt(self):
        self.wake()
        for task in self.tasks:
            if task is not asyncio.current_task() and not task.done():
                task.cancel()

    def dial(self, pilot):
        self.launch(pilot, None)

    def launch(self, pilot, route):
        task = asyncio.create_task(self.guarded(pilot, route))
        task.add_done_callback(self.completed)
        self.tasks.append(task)

    def completed(self, task):
        if not task.cancelled() and task.exception() is not None:
            self.error = task.exception()
            self.wake()

    async def guarded(self, pilot, route):
        try:
            if pilot.stopped:
                return
            deadline = pilot.request(route) if route else pilot.dial()
            if deadline is None:
                return
            remaining = (deadline-pilot.clock.now())/SEC
            if remaining <= 0:
                raise TimeoutError
            async with asyncio.timeout(remaining):
                if route:
                    await get(self.context, route, pilot.receive, deadline, pilot.clock.now)
                    return
                self.ws = await dial(self.context)
            pilot.opened()
            while not pilot.stopped:
                data = await self.ws.recv(decode=False)
                pilot.receive(data)
                await asyncio.sleep(0)
        except InvalidStatus as exc:
            pilot.stop("HTTP_REFUSED", exc.response.status_code)
        except ConnectionClosed as exc:
            code = exc.rcvd.code if exc.rcvd else None
            if exc.sent and exc.sent.code == 1009:
                pilot.stop("MESSAGE_LIMIT", 1009)
            elif exc.sent and exc.sent.reason == "keepalive ping timeout":
                pilot.stop("PING_TIMEOUT", code)
            else:
                pilot.stop("WS_DISCONNECT", code)
        except ssl.SSLError:
            pilot.stop("TLS_ERROR")
        except g2io.Oversize as exc:
            pilot.stop("MESSAGE_LIMIT", exc.size)
        except TimeoutError:
            if pilot.writer.failed:
                raise
            if route:
                if pilot.clock.now() < deadline:
                    pilot.stop("GET_ERROR")
                else:
                    pilot.timeout(route["rid"])
            else:
                pilot.stop("WS_TIMEOUT")
        except (OSError, EOFError, WebSocketException, asyncio.LimitOverrunError, g2.Fault):
            if pilot.writer.failed:
                raise
            pilot.stop("GET_ERROR" if route else "WS_ERROR")

    async def close(self, now=time.monotonic_ns, stop=None):
        start = closing.start_ns(stop) if stop is not None else now()
        trace = self.close_trace = dict(start_ns=start, tasks_done_ns=None,
                                        close_done_ns=None, wait_closed_done_ns=None,
                                        interrupt=None, ws=self.ws is not None,
                                        sent=None, received=None, transport_ended=False,
                                        io_error=False, evidence_error=False, cleanup_error=False)
        deadline = start + closing.LIMIT_NS

        def completed(name):
            # Also catch a delayed loop or an awaitable that suppressed cancellation.
            stamp = now()
            if stamp >= deadline:
                raise TimeoutError
            trace[name + "_done_ns"] = stamp

        try:
            self.halt()
            remaining = deadline - now()
            if remaining <= 0:
                raise TimeoutError
            async with asyncio.timeout(remaining / SEC):
                await asyncio.gather(*self.tasks, return_exceptions=True)
                for task in self.tasks:
                    if not task.cancelled():
                        task.result()
                completed("tasks")
                if self.ws is not None:
                    await close_socket(self.ws, trace, now)
                    completed("close")
                    await self.ws.wait_closed()
                    require(transport_ended(self.ws), "unconfirmed connection_lost")
                    completed("wait_closed")
        except TimeoutError:
            expired = "snapshot_ns" not in trace and now() >= deadline
            trace["interrupt"] = "TIMEOUT" if expired else "ERROR"
        except asyncio.CancelledError:
            trace["interrupt"] = "CANCELLED"
            if asyncio.current_task().cancelling():
                raise
        except Exception as exc:
            trace["interrupt"] = "ERROR"
            if trace["tasks_done_ns"] is not None and isinstance(exc, OSError):
                trace["io_error"] = True
        finally:
            ws = self.ws
            trace["ws"] = ws is not None
            forced = "snapshot_ns" in trace
            if not forced:
                if ws is not None:
                    snapshot(ws, trace)
                trace["snapshot_ns"] = now()
            # Never refresh protocol fields after abort(), even if it causes
            # connection_lost() synchronously. Only record local cleanup status.
            pending = [task for task in self.tasks if not task.done()]
            if ws is not None:
                keepalive = getattr(ws, "keepalive_task", None)
                if keepalive is not None and not keepalive.done():
                    pending.append(keepalive)
                if not forced:
                    try:
                        ws.transport.abort()
                    except Exception:
                        trace["cleanup_error"] = True
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            trace["end_ns"] = now()
        return closing.outcome(trace)

    async def run(self, pilot):
        loop = asyncio.get_running_loop()
        signals = (signal.SIGINT, signal.SIGTERM)
        for sig in signals:
            loop.add_signal_handler(sig, pilot.stop, "CANCELLED")
        try:
            pilot.start()
            while not pilot.stopped:
                if self.error:
                    raise self.error
                remaining = pilot.queue[0][0]-pilot.clock.now()
                if remaining > 0:
                    self.alert.clear()
                    try:
                        async with asyncio.timeout(remaining/SEC):
                            await self.alert.wait()
                    except TimeoutError:
                        pass
                else:
                    pilot.dispatch()
                    await asyncio.sleep(0)
        finally:
            try:
                result = await self.close(pilot.clock.now, pilot.model.stop)
            finally:
                for sig in signals:
                    loop.remove_signal_handler(sig)
        return result


def capture(path):
    require(websockets.__version__ == "16.0", "websockets 16.0 required")
    with Writer(path) as writer:
        return asyncio.run(collect(writer), loop_factory=FixedLoop)


async def collect(writer):
    transport = Public()
    transport.context = tls()
    name = g2io.interface()
    before = g2io.counter(name)
    pilot = Pilot(writer, SystemClock(), transport)
    result = await transport.run(pilot)
    after = g2io.counter(name)
    if before and after and g2io.interface() == name and all(b >= a for a, b in zip(before, after)):
        writer.network = dict(name=name, rx_bytes=after[0]-before[0], tx_bytes=after[1]-before[1])
    return pilot.end(result)
