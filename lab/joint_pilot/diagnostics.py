"""Bounded observations only. Never used to select a price or decide a close."""
from .protocol import integer, keys, require

MARKS = ("start_ns", "ready_ns", "write_ns", "drain_ns", "first_ns", "headers_ns", "body_ns")
PHASES = ("connect", "drain", "wait_first", "headers", "body")


def durations(row):
    """Application times. The reader can receive bytes before drain returns."""
    def delta(a, b):
        x, y = row[MARKS[a]], row[MARKS[b]]
        return y-x if x is not None and y is not None and y >= x else None
    return dict(zip(PHASES, (delta(0, 1), delta(2, 3), delta(3, 4), delta(4, 5), delta(5, 6))))


class Request:
    def __init__(self, now):
        self.now = now
        self.at = dict.fromkeys(MARKS)
        self.done = False
        self.last = 0
        self.mark("start_ns")

    def mark(self, field):
        if not self.done and self.at is not None and self.at[field] is None:
            try:
                ns = self.now()
                if not integer(ns, self.last):
                    self.at = None
                else:
                    self.last = self.at[field] = ns
            except Exception:
                self.at = None

    def snapshot(self, slot, zero):
        self.done = True
        if self.at is None:
            return None
        row = self.at.copy()
        # Use the original first-action receipt sample. A denial may have no body.
        if slot.get("http") == 200 and "rx_ns" in slot:
            row["body_ns"] = zero + slot["rx_ns"]
        return row


def unavailable():
    return dict(status="UNAVAILABLE", read_ns=None, write_ns=None)


class Notices:
    """Observe the two first close_notify directions on one dedicated WSS context."""
    def __init__(self, now):
        self.now = now
        self.armed = self.bound = False
        self.context = self.target = self.observations = None
        self.times = dict(read_ns=None, write_ns=None)

    def install(self, context):
        try:
            if context._msg_callback is None:
                context._msg_callback = self.observe
                self.context = context
                self.armed = context._msg_callback == self.observe
        except Exception:
            self.armed = False

    def observe(self, conn, direction, version, kind, message, unused):
        if not self.armed:
            return
        try:
            # Time alone cannot distinguish a callback after freeze on the same tick.
            if self.observations is not None and self.observations.frozen is True:
                return
            if self.target is not None and conn is not self.target:
                return
            # CPython supplies IntEnum members or plain ints. Never coerce bool,
            # strings or arbitrary objects to alert identifiers.
            require(isinstance(kind, int) and not isinstance(kind, bool))
            if self.target is None and kind == 22:  # handshake
                self.target = conn
            if self.target is None or kind != 21:  # alert
                return
            require(isinstance(message, int) and not isinstance(message, bool))
            if message != 0:  # only close_notify
                return
            field = {"write": "write_ns", "read": "read_ns"}[direction]
            if self.times[field] is None:
                ns = self.now()
                require(integer(ns) and all(t is None or t <= ns for t in self.times.values()))
                self.times[field] = ns
        except Exception:
            self.armed = False

    def bind(self, ws):
        try:
            self.observations = ws.observations
            self.bound = (self.target is not None and
                          self.target is ws.transport.get_extra_info("ssl_object"))
            if not self.bound or self.observations.frozen is True:
                self.armed = False
        except Exception:
            self.armed = False

    def snapshot(self, transport):
        armed = self.armed
        self.armed = False
        try:
            if (not armed or not self.bound or not transport["ws"] or
                    self.context._msg_callback != self.observe):
                return unavailable()
            limit = transport["snapshot_ns"]
            observed = {}
            for key, ns in self.times.items():
                if ns is not None and ns > limit:
                    # Bound clients already exclude late events by callback order.
                    # An impossible future reading on this path is a clock fault.
                    if self.observations.frozen is True:
                        return unavailable()
                    ns = None
                observed[key] = ns
            seen = any(ns is not None for ns in observed.values())
            return dict(status="OBSERVED" if seen else "NOT_OBSERVED", **observed)
        except Exception:
            return unavailable()
        finally:
            self.target = self.context = self.observations = None


def check_row(row, rid, model):
    if row is None:
        return
    keys(row, " ".join(MARKS))
    slot = model.slots[rid]
    zero = model.start["mono_ns"]
    lower = model.request_ends[rid]
    upper = model.stop["mono_ns"]
    if "rx_ns" in slot:
        upper = zero + slot["rx_ns"]
        require(row["headers_ns"] is not None, "missing response header")
    elif slot["state"] == "TIMEOUT":
        upper = zero + slot["done_ns"]
    require(row["body_ns"] == (upper if slot.get("http") == 200 else None), "body receipt")
    require(row["start_ns"] is not None, "missing request start")
    for value in row.values():
        require(value is None or integer(value, lower) and value <= upper, "REST timestamp")
    # feed_data and drain are independent after write. Both precede readuntil.
    for chain in (("start_ns", "ready_ns", "write_ns", "drain_ns", "headers_ns", "body_ns"),
                  ("write_ns", "first_ns", "headers_ns")):
        for a, b in zip(chain, chain[1:]):
            require(row[b] is None or row[a] is not None and row[a] <= row[b], "REST order")
    if row["write_ns"] is not None:
        # get() checks the absolute deadline immediately after ready_ns.
        require(row["ready_ns"] < zero + slot["deadline_ns"], "GET after deadline")


def check_notices(notices, earliest, transport):
    keys(notices, "status read_ns write_ns")
    read, write = notices["read_ns"], notices["write_ns"]
    times = [ns for ns in (read, write) if ns is not None]
    if notices["status"] == "UNAVAILABLE":
        require(not times, "unavailable TLS observer")
        return
    require(transport["ws"] and earliest is not None and
            notices["status"] == ("OBSERVED" if times else "NOT_OBSERVED"),
            "TLS observation status")
    lost, eof = transport["lost_ns"], transport["eof_ns"]
    require(all(integer(x, earliest) and x <= transport["snapshot_ns"] and
                (lost is None or x <= lost) for x in times), "TLS timestamp")
    # A peer alert may share a TLS read with a WS frame. Don't infer its order
    # relative to the application seeing that frame or to its own outgoing alert.
    require(read is None or eof is None or read <= eof, "TLS read after EOF")
    if write is not None:
        # CPython starts unwrap from transport.close or the peer EOF path.
        trigger = transport["transport_close_ns"]
        if trigger is None:
            trigger = eof
        require(trigger is not None and trigger <= write, "TLS write before shutdown")


def check(diag, model, transport):
    """Validate persisted evidence independently of the quality calculation."""
    keys(diag, "rest close_notify")
    rest = diag["rest"]
    require(type(rest) is dict and rest.keys() == {k for k, s in model.slots.items() if "request" in s},
            "diagnostic requests")
    for rid, row in rest.items():
        check_row(row, rid, model)
    check_notices(diag["close_notify"], model.dial_end, transport)
