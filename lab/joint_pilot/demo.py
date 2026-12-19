"""Artificial wire deliveries. No dependency on an event loop or sockets."""
from . import protocol as p
from .protocol import SEC, MS, require
from .collector import Pilot
from .archive import Writer


def fixture():
    with (p.ROOT/"fixtures/minute.json").open("rb") as f:
        data = f.read(p.g2.MIB+1)
    require(len(data) <= p.g2.MIB)
    return p.g2.decode(data, wire=True)


class VirtualClock:
    boot = "virtual-boot"

    def __init__(self, scenario):
        self.data = scenario
        self.zero = scenario["start_mono_ns"]
        self.t = self.zero-3*SEC

    def now(self):
        return self.t

    def sample(self):
        delta = (self.t-self.zero)//MS
        return p.stamp(self.t, (self.data["start_utc_ms"]+delta)*MS,
                       self.data["clock_state"], self.data["max_error_us"], 0)


class Virtual:
    origin = "SYNTHETIC"

    def __init__(self, scenario):
        self.data = scenario
        require(scenario["format"] == "G43-VIRTUAL-1" and scenario["origin"] == self.origin and
                scenario["symbol"] == p.SYMBOL and scenario["observe_ns"] == p.CUT and
                scenario["window_ns"] == p.WINDOW)
        self.http = {}
        self.frames = []
        for d in scenario["deliveries"]:
            require(0 <= d["rx_ns"] <= d["available_ns"])
            if d["kind"] == "ws":
                self.frames.append(d)
            else:
                key = d["feed"], d.get("interval"), d["slot"]
                require(d["kind"] == "http" and key not in self.http)
                self.http[key] = d

    def dial(self, pilot):
        deadline = pilot.dial()
        at = pilot.zero+self.data["ws_open_ns"]
        if at >= deadline:
            pilot.call(deadline, pilot.stop, "WS_TIMEOUT")
        else:
            pilot.call(at, pilot.opened)
            for d in self.frames:
                self.queue(pilot, d, None)

    def queue(self, pilot, d, route):
        pilot.call(pilot.zero+d["rx_ns"], pilot.receive, d["body"].encode("utf-8"),
                   route, d.get("http"), pilot.zero+d["available_ns"])

    def launch(self, pilot, route):
        d = self.http.get((route["feed"], route.get("interval"), route["slot"]))
        if d is None:
            return
        for key in ("feed", "slot", "due_ns", "limit", "interval", "endTime"):
            require(p.pack(d.get(key)) == p.pack(route.get(key)), "unexpected synthetic request")
        require(pilot.zero+d["send_ns"] >= pilot.clock.now() and d["send_ns"] < d["rx_ns"])
        pilot.call(pilot.zero+d["send_ns"], self.send, pilot, route, d)

    def send(self, pilot, route, d):
        deadline = pilot.request(route)
        if deadline:
            if pilot.zero+d["rx_ns"] >= deadline:
                pilot.call(deadline, pilot.timeout, route["rid"])
            else:
                self.queue(pilot, d, route)

    def halt(self):
        pass

    def wake(self):
        pass


def demo(out, scenario=None, *, clock=None, transport=None):
    data = fixture() if scenario is None else scenario
    clock = clock or VirtualClock(data)
    with Writer(out) as writer:
        pilot = Pilot(writer, clock, transport or Virtual(data))
        pilot.start()
        while not pilot.stopped:
            clock.t = max(clock.t, pilot.queue[0][0])
            pilot.dispatch()
        return pilot.end("OK")
