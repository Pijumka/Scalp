"""Opt-in public adapter. No network operations on import."""
import asyncio
from pathlib import Path
import signal
import ssl
import time

import websockets
from websockets.protocol import CLOSED
from websockets.exceptions import ConnectionClosed, InvalidStatus, WebSocketException
from lab.depth_capture import live as g2io

from . import closing, diagnostics
from .ws_close import ObservedClient, empty, transport_ended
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
                              max_size=g2.MESSAGE, max_queue=8, compression=None,
                              create_connection=ObservedClient)


class TimedReader(asyncio.StreamReader):
    def __init__(self, trace):
        super().__init__(limit=32768)
        self.trace = trace

    def feed_data(self, data):
        if data:
            self.trace.mark("first_ns")
        super().feed_data(data)

    async def readuntil(self, separator=b"\n"):
        result = await super().readuntil(separator)
        if separator == b"\r\n\r\n":
            self.trace.mark("headers_ns")
        return result


async def http_connection(host, port, reader, **kwargs):
    # Same streams and connection factory as open_connection, with a timed reader.
    loop = asyncio.get_running_loop()
    protocol = asyncio.StreamReaderProtocol(reader)
    transport, _ = await loop.create_connection(lambda: protocol, host, port, **kwargs)
    return asyncio.StreamWriter(transport, protocol, reader, loop)


async def get(context, route, receive, deadline, now, trace):
    reader = TimedReader(trace)
    writer = await http_connection(g2.HOST, 443, reader, ssl=context, server_hostname=g2.HOST)
    try:
        trace.mark("ready_ns")
        if now() >= deadline:
            raise TimeoutError
        # route is generated locally by plan(), never from an input file.
        request = (f"GET {route['path']} HTTP/1.1\r\nHost: {g2.HOST}\r\n"
                   "Accept: application/json\r\nAccept-Encoding: identity\r\nConnection: close\r\n\r\n")
        trace.mark("write_ns")
        writer.write(request.encode("ascii"))
        await writer.drain()
        trace.mark("drain_ns")
        status, body = await g2io.response(reader)
        receive(body, route, status)
    finally:
        writer.transport.abort()


class Public:
    origin = "PUBLIC_CAPTURE"

    def __init__(self):
        self.context = self.http_context = None
        self.requests = {}
        self.ws = self.error = None
        self.alert = asyncio.Event()
        self.tasks = []
        self.close_trace = None

    def diagnostics(self, model):
        # A bad observation cannot invalidate a market event. This fallback is
        # only for capture. Replay always validates the stored values strictly.
        rest = {}
        for rid in model.request_ends:
            trace = self.requests.get(rid)
            row = trace.snapshot(model.slots[rid], model.start["mono_ns"]) if trace else None
            try:
                diagnostics.check_row(row, rid, model)
            except ValueError:
                row = None
            rest[rid] = row
        notices = self.notices.snapshot(self.close_trace)
        try:
            diagnostics.check_notices(notices, model.dial_end, self.close_trace)
        except ValueError:
            notices = diagnostics.unavailable()
        return dict(rest=rest, close_notify=notices)

    def wake(self):
        self.alert.set()

    def halt(self):
        self.wake()
        for trace in self.requests.values():
            trace.done = True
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
                    trace = diagnostics.Request(pilot.clock.now)
                    self.requests[route["rid"]] = trace
                    try:
                        await get(self.http_context, route, pilot.receive, deadline, pilot.clock.now, trace)
                    finally:
                        # Ignore late feed_data callbacks after failure or cancellation.
                        trace.done = True
                    return
                self.ws = await dial(self.context)
            self.notices.bind(self.ws)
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
                                        stop_reason=stop["data"]["reason"] if stop and "data" in stop else None)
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
                    ws = self.ws
                    obs = ws.observations
                    require(not obs.frozen, "forced abort before close")
                    obs.deadline = deadline
                    obs.schedule(ws)
                    # A peer-initiated echo is sent by data_received without
                    # drain(). Do not initiate TLS shutdown over pending data.
                    if obs.data["sent_ns"] is not None and not ws.connection_lost_waiter.done():
                        await ws.drain()
                    await ws.close()
                    require(not obs.frozen, "forced abort during close")
                    completed("close")
                    await self.ws.wait_closed()
                    require(transport_ended(self.ws), "unconfirmed connection_lost")
                    completed("wait_closed")
        except TimeoutError:
            expired = now() >= deadline
            trace["interrupt"] = "TIMEOUT" if expired else "ERROR"
        except asyncio.CancelledError:
            trace["interrupt"] = "CANCELLED"
            if asyncio.current_task().cancelling():
                raise
        except Exception as exc:
            trace["interrupt"] = "ERROR"
            if trace["tasks_done_ns"] is not None and isinstance(exc, OSError):
                self.ws.observations.data["io_error"] = True
        finally:
            ws = self.ws
            trace["ws"] = ws is not None
            pending = [task for task in self.tasks if not task.done()]
            if ws is None:
                trace.update(empty(), snapshot_ns=now())
            else:
                obs = ws.observations
                obs.deadline = None
                obs.cancel()
                keepalive = getattr(ws, "keepalive_task", None)
                if keepalive is not None and not keepalive.done():
                    pending.append(keepalive)
                if not obs.frozen:
                    obs.freeze(ws)
                    if not obs.data["transport_ended"]:
                        obs.data["abort_ns"] = now()
                        try:
                            ws.transport.abort()
                        except Exception:
                            obs.data["cleanup_error"] = True
                trace.update(obs.data)
                if obs.data["snapshot_ns"] < deadline and trace["interrupt"] == "TIMEOUT":
                    trace["interrupt"] = "ERROR"
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            elif trace["abort_ns"] is not None:
                # Dispatch the transport's queued shutdown callbacks. No
                # second timeout and no sampling the resulting waiter.
                await asyncio.sleep(0)
            trace["end_ns"] = now()
        trace["reason"] = closing.reason(trace)
        return closing.outcome(trace)

    async def run(self, pilot):
        self.notices = diagnostics.Notices(pilot.clock.now)
        if self.context is not self.http_context:
            self.notices.install(self.context)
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
    transport.http_context = tls()
    name = g2io.interface()
    before = g2io.counter(name)
    pilot = Pilot(writer, SystemClock(), transport)
    result = await transport.run(pilot)
    after = g2io.counter(name)
    if before and after and g2io.interface() == name and all(b >= a for a, b in zip(before, after)):
        writer.network = dict(name=name, rx_bytes=after[0]-before[0], tx_bytes=after[1]-before[1])
    return pilot.end(result)
