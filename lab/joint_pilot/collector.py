"""One absolute timer queue, dispatcher and recorder for both transports."""
from base64 import b64encode
from heapq import heappush, heappop
from itertools import count
from uuid import uuid4

from . import protocol as p
from .protocol import g2, MS, SEC, WINDOW, CUT, GET, require


class Pilot:
    def __init__(self, writer, clock, transport):
        self.writer, self.model, self.clock = writer, writer.model, clock
        self.io = transport
        self.queue = []
        self.order = count()
        self.id = uuid4().hex
        self.zero = self.until = None
        self.stopped = False

    def emit(self, kind, sample, **data):
        seq = self.writer.seq + 1
        self.writer.feed(dict(sample, raw_seq=seq, type=kind, data=data,
                              run_id=self.id, boot_id=self.clock.boot))
        return seq

    def call(self, at, func, *args):
        heappush(self.queue, (at, next(self.order), func, args))

    def stop(self, reason, code=None, sample=None):
        if self.stopped:
            return
        self.stopped = True
        self.queue.clear()
        try:
            self.emit("STOP", sample or self.clock.sample(), reason=reason, code=code)
        finally:
            self.io.halt()

    def end(self, close):
        data = {"close": close}
        if self.io.origin == "PUBLIC_CAPTURE":
            data["transport"] = self.io.close_trace
            data["diagnostics"] = self.io.diagnostics(self.model)
        self.emit("END", self.clock.sample(), **data)
        return self.writer.finish()

    def ready(self, sample):
        if self.stopped:
            return False
        if sample["mono_ns"] >= self.until:
            self.stop("WINDOW_END", sample=sample)
        elif self.writer.seq >= p.MAX_ROWS-2:
            self.stop("ROW_LIMIT", sample=sample)
        elif self.writer.size > g2.DIRECTORY-2*g2.MIB:
            self.stop("DISK_LIMIT", sample=sample)
        return not self.stopped

    def start(self):
        sample = self.clock.sample()
        self.emit("PROFILE", sample, origin=self.io.origin, profile=p.PROFILE)
        self.check()

    def check(self):
        stamp = self.clock.sample()
        first = self.model.first
        delta = self.model.plan["W_ms"]*MS-stamp["utc_ns"]
        now = stamp["mono_ns"]
        if self.model.bad_clock or not stamp["trusted"]:
            return self.stop("CLOCK_UNCERTAIN", sample=stamp)
        if p.jump(first, stamp) or p.jump(self.model.last, stamp):
            return self.stop("CLOCK_JUMP", sample=stamp)
        if delta <= -SEC or now-first["mono_ns"] > 302*SEC:
            return self.stop("START_MISSED", sample=stamp)
        if delta > 0:
            self.emit("CHECK", stamp)
            self.call(now+min(delta, SEC), self.check)
            return
        self.zero, self.until = now, now+WINDOW
        self.emit("START", stamp)
        self.call(self.until, self.stop, "WINDOW_END")
        self.call(now+CUT, self.simple, "OBSERVE")
        self.call(now+g2.TICK, self.tick)
        self.io.dial(self)
        for route in self.model.plan["slots"].values():
            if route["due_ns"] is not None:
                self.call(now+route["due_ns"], self.io.launch, self, route)

    def simple(self, kind):
        stamp = self.clock.sample()
        if self.ready(stamp):
            self.emit(kind, stamp)

    def tick(self):
        self.simple("TICK")
        if not self.stopped:
            n = (self.clock.now()-self.zero)//g2.TICK+1
            self.call(self.zero+n*g2.TICK, self.tick)

    def dial(self):
        stamp = self.clock.sample()
        if self.ready(stamp):
            self.emit("DIAL", stamp, generation=1)
            return min(stamp["mono_ns"]+GET, self.until)

    def opened(self):
        stamp = self.clock.sample()
        if self.ready(stamp):
            if stamp["mono_ns"]-self.zero-self.model.dial >= GET:
                return self.stop("WS_TIMEOUT", sample=stamp)
            self.emit("OPEN", stamp, generation=1)
            self.io.launch(self, self.model.plan["slots"]["depth.0"])

    def request(self, route):
        stamp = self.clock.sample()
        if not self.ready(stamp):
            return
        if (stamp["mono_ns"]-self.zero >= route["expires_ns"] or self.model.busy(route["name"])
                or (route["feed"] == "klines" and
                    (not stamp["trusted"] or stamp["lo"] <= route["endTime"]))):
            self.emit("SKIP", stamp, rid=route["rid"])
            return
        self.emit("REQUEST", stamp, **route)
        return min(self.until, stamp["mono_ns"]+GET)

    def timeout(self, rid, stamp=None):
        stamp = stamp or self.clock.sample()
        slot = self.model.slots[rid]
        if self.ready(stamp) and slot["state"] == "ACTIVE":
            self.emit("TIMEOUT", stamp, rid=rid, request=slot["request"])

    def receive(self, body, route=None, status=None, available=None):
        stamp = self.clock.sample()  # First action after the transport delivers a whole message.
        if not self.ready(stamp):
            return
        if route:
            slot = self.model.slots[route["rid"]]
            if stamp["mono_ns"]-self.zero >= slot["deadline_ns"]:
                return self.timeout(route["rid"], stamp)
            if status != 200:
                self.emit("REPLY", stamp, rid=route["rid"], route=route, request=slot["request"],
                          http=status, body="")
                return self.stop("HTTP_REFUSED", status)
        excess = self.model.capacity(len(body))
        if excess:
            return self.stop(excess, len(body), stamp)
        # Even with status 200 never persist an explicit denial page as market data.
        if body.lstrip().startswith(b"<") or any(k in body for k in (b'"code"', b'"msg"', b'"error"')):
            try:
                reply = g2.decode(body, wire=True)
            except (ValueError, RecursionError):
                reply = None
            if body.lstrip().startswith(b"<") or (isinstance(reply, dict) and
                    any(k in reply for k in ("code", "msg", "error"))):
                code = reply.get("code") if isinstance(reply, dict) else None
                if not p.integer(code, -2**63):
                    code = None
                self.emit("REFUSAL", stamp, rid=route and route["rid"],
                          request=slot["request"] if route else None, http=status, code=code)
                return self.stop("SERVER_DENIAL", code)
        value = b64encode(body).decode()
        if route:
            ref = self.emit("REPLY", stamp, rid=route["rid"], request=slot["request"],
                            http=status, route=route, body=value)
        else:
            ref = self.emit("FRAME", stamp, generation=1, body=value)
        self.call(stamp["mono_ns"] if available is None else available, self.process, ref)
        self.io.wake()

    def process(self, ref):
        stamp = self.clock.sample()
        if self.ready(stamp):
            prep = self.emit("PREPARE", stamp, receive=ref)
            if self.model.terminal:
                return self.stop(self.model.terminal)
            stamp = self.clock.sample()
            if self.ready(stamp):
                self.emit("PUBLISH", stamp, receive=ref, prepare=prep)

    def dispatch(self):
        _, _, callback, args = heappop(self.queue)
        callback(*args)
