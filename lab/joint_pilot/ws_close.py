"""Event-driven close observation for the pinned CPython 3.12 / websockets 16 client."""
import asyncio
import time

from websockets.asyncio.client import ClientConnection
from websockets.frames import CloseCode
from websockets.protocol import CLOSING, CLOSED

from . import closing
from .protocol import SEC, require


def transport_ended(ws):
    waiter = ws.connection_lost_waiter
    return (ws.protocol.state is CLOSED and waiter.done() and
            not waiter.cancelled() and waiter.exception() is None)


def empty():
    return dict.fromkeys(closing.EVENTS) | dict(
        sent=None, received=None, received_first=None, gate=None, state=None, waiter_ready=False,
        tls=False, raw_eof=False, pending_write=False, transport_ended=False,
        io_error=False, evidence_error=False, cleanup_error=False)


class Observations:
    """All callbacks run on one loop. Keep only the first observation of each event."""

    def __init__(self, now=time.monotonic_ns):
        self.now = now
        self.data = empty()
        self.timer = None
        self.deadline = None
        self.ssl = None

    def mark(self, field):
        if not self.frozen and self.data[field] is None:
            self.data[field] = self.now()

    @property
    def frozen(self):
        return "snapshot_ns" in self.data

    def observe_frames(self, ws):
        if self.frozen:
            return
        for key, attr in (("received", "close_rcvd"), ("sent", "close_sent")):
            try:
                frame = getattr(ws.protocol, attr)
                if frame is None:
                    require(self.data[key] is None)
                    continue
                code = frame.code
                if isinstance(code, CloseCode):
                    code = int(code)
                require(closing.valid_code(code))
                if self.data[key] is None:
                    self.data[key] = code
                    self.mark(key + "_ns")
                else:
                    require(self.data[key] == code)
            except Exception:
                self.data["evidence_error"] = True

    def cancel(self):
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None

    def freeze(self, ws, *, forced=False):
        if self.frozen:
            return
        self.cancel()
        d = self.data
        # A first sighting only at the snapshot cannot establish the time
        # of the Close. Don't manufacture a timestamp from a late sample.
        for key, attr in (("received", "close_rcvd"), ("sent", "close_sent")):
            try:
                frame = getattr(ws.protocol, attr)
                require((frame is None and d[key] is None) or
                        (frame is not None and type(frame.code) in (int, CloseCode)
                         and frame.code == d[key]))
            except Exception:
                d["evidence_error"] = True
        # recv_frame records the order even when both observations share a tick.
        # A single observed frame cannot establish the order of a pair.
        if d["sent"] is not None and d["received"] is not None:
            try:
                first = ws.protocol.close_rcvd_then_sent
                require(type(first) is bool)
                d["received_first"] = first
            except Exception:
                d["evidence_error"] = True
        try:
            d["state"] = ws.protocol.state.name
        except Exception:
            d["evidence_error"] = True
        try:
            waiter = ws.connection_lost_waiter
            d["waiter_ready"] = waiter.done() and not waiter.cancelled() and waiter.exception() is None
            if waiter.done() and not d["waiter_ready"]:
                d["evidence_error"] = True
        except Exception:
            d["evidence_error"] = True
        d["transport_ended"] = d["state"] == "CLOSED" and d["waiter_ready"]
        for attr in ("recv_exc", "parser_exc"):
            try:
                obj = ws if attr == "recv_exc" else ws.protocol
                if getattr(obj, attr) is not None:
                    d["io_error"] = True
            except Exception:
                d["evidence_error"] = True
        if d["tls"] and d["sent_ns"] is not None and d["drain_ns"] is None:
            d["pending_write"] = True
        if d["tls"] and d["lost_ns"] is None and d["eof_ns"] is None:
            self.check_writes(ws)
        d["snapshot_ns"] = self.now()
        if forced:
            d["abort_ns"] = self.now()

    def check_writes(self, ws):
        try:
            if (ws.paused or ws.transport.get_write_buffer_size() or
                    self.ssl._transport.get_write_buffer_size()):
                self.data["pending_write"] = True
        except Exception:
            self.data["evidence_error"] = True

    def schedule(self, ws):
        d = self.data
        if (self.deadline is None or self.timer is not None or self.frozen or
                not d["tls"] or d["gate"] is not None or d["eof_ns"] is not None or
                d["lost_ns"] is not None or d["sent"] != 1000 or d["received"] != 1000):
            return
        due = max(d["sent_ns"], d["received_ns"]) + closing.GRACE_NS
        if due < self.deadline:
            delay = max(0, due - self.now())
            self.timer = ws.loop.call_later(delay / SEC, self.decide, ws, due)

    def decide(self, ws, due):
        self.timer = None
        if self.frozen or self.deadline is None:
            return
        if self.now() < due:  # loop.call_later may wake one clock resolution early.
            self.schedule(ws)
            return
        d = self.data
        if d["eof_ns"] is not None or d["lost_ns"] is not None:
            return
        try:
            action = self.permission(ws)
        except Exception:
            d["evidence_error"] = True
            action = "ERROR"
        stamp = self.now()
        if stamp >= self.deadline:
            return
        d.update(gate=action, gate_ns=stamp)
        if action == "LOCAL":
            # One observation for the decision and the start of this call.
            # A server-first close instead reaches ObservedTransport.close
            # from the EOF callback, with no local initiative.
            d["local_close_ns"] = d["transport_close_ns"] = stamp
            try:
                ws.transport.close()
            except Exception:
                d["io_error"] = True

    def permission(self, ws):
        d = self.data
        if ws.recv_exc is not None or ws.protocol.parser_exc is not None:
            d["io_error"] = True
        if d["io_error"] or d["evidence_error"]:
            return "ERROR"
        if (ws.protocol.state is not CLOSING or ws.transport.is_closing() or
                ws.connection_lost_waiter.done() or ws.send_in_progress is not None or
                ws.protocol.close_sent.code != 1000 or ws.protocol.close_rcvd.code != 1000):
            return "BUSY"
        if d["drain_ns"] is None:
            return "DRAIN"
        if ws.paused:
            return "BUSY"
        # CPython's SSL write buffer excludes ciphertext queued on TCP.
        if ws.transport.get_write_buffer_size() or self.ssl._transport.get_write_buffer_size():
            return "BUFFER"
        return "LOCAL"


class ObservedTransport:
    """Installed once at the asyncio protocol boundary. No field swapping during close."""

    def __init__(self, ws, wire):
        self.ws, self.wire = ws, wire

    def __getattr__(self, name):
        return getattr(self.wire, name)

    def close(self):
        self.ws.observations.mark("transport_close_ns")
        return self.wire.close()

    def abort(self):
        # send_context may abort internally and close() may swallow the error.
        # In particular, closing after a peer echo takes this path even when
        # the TLS transport has already delivered connection_lost successfully.
        if transport_ended(self.ws):
            return
        obs = self.ws.observations
        if not obs.frozen and not self.ws.connection_lost_waiter.done():
            obs.data["io_error"] = True
            obs.freeze(self.ws, forced=True)
        try:
            return self.wire.abort()
        except Exception:
            obs.data["cleanup_error"] = True
            raise


class ObservedClient(ClientConnection):
    """Client factory passed to websockets.connect via create_connection."""

    def __init__(self, *args, now=time.monotonic_ns, **kwargs):
        super().__init__(*args, **kwargs)
        self.observations = Observations(now)

    def connection_made(self, transport):
        obs = self.observations
        obs.ssl = getattr(transport, "_ssl_protocol", None)
        obs.data["tls"] = transport.get_extra_info("ssl_object") is not None
        if obs.data["tls"] and obs.ssl is None:
            obs.data["evidence_error"] = True
        super().connection_made(ObservedTransport(self, transport))

    def send_data(self):
        # data_received() parses frames before calling send_data(), including
        # automatic replies. Both directions may be visible on this callback.
        obs = self.observations
        if self.protocol.close_sent is not None or self.protocol.close_rcvd is not None:
            obs.observe_frames(self)
            obs.schedule(self)
        try:
            super().send_data()
        except Exception:
            if not obs.frozen:
                obs.data["io_error"] = True
            raise

    async def drain(self):
        closing_write = self.protocol.close_sent is not None
        try:
            await super().drain()
        except Exception:
            if not self.observations.frozen:
                self.observations.data["io_error"] = True
            raise
        if closing_write:
            self.observations.mark("drain_ns")

    def eof_received(self):
        obs = self.observations
        if not obs.frozen:
            obs.cancel()
            obs.mark("eof_ns")
            # CPython also calls eof_received on a bare TCP EOF. This private
            # flag is only a veto. False is not proof of a TLS close_notify.
            if obs.data["tls"]:
                bare = getattr(obs.ssl, "_eof_received", None)
                if type(bare) is bool:
                    obs.data["raw_eof"] = bare
                else:
                    obs.data["evidence_error"] = True
                obs.check_writes(self)
        return super().eof_received()

    def connection_lost(self, exc):
        obs = self.observations
        if not obs.frozen:
            obs.cancel()
            obs.mark("lost_ns")
            if exc is not None:
                obs.data["io_error"] = True
            if self.paused:
                obs.data["pending_write"] = True
        super().connection_lost(exc)
