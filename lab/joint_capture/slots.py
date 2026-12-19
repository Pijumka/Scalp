"""Slot admission, candle publication and durable intent acknowledgement."""
from lab.paired_shadow.schema import fields, require, ints, token
from scalp_v011 import rules

from .profile import CONTRACT, MS, clock, subset


def hour_close(bar):
    return (bar+1)//3600000*3600000 - 1


class Slots:
    def __init__(self, owner, expected):
        self.joint = owner
        self.expected = expected
        self.done = set()
        self.pending = set()
        self.attempts = {}
        self.retries = {}
        self.cache = {}
        self.state = None
        self.control = None
        self.acked = set()

    def control_event(self, r):
        d = r["data"]
        fields(d, "running enabled_ms health_blocks quarantine")
        require(type(d["running"]) is bool and type(d["health_blocks"]) is bool, "state types")
        subset(d["quarantine"], self.joint.symbols)
        if d["running"]:
            ints(d, "enabled_ms")
            require(d["enabled_ms"] <= r["hi"], "future activation")
        else:
            require(d["enabled_ms"] is None, "paused activation")
        if self.state and self.state["enabled_ms"] != d["enabled_ms"]:
            # G4.1a has no cancellation event. Flag any non-representable pause.
            for cid, outcome in self.joint.model.base.outcomes.items():
                if outcome["state"] == "WAIT_QUOTE":
                    self.joint.loss("REVISION_DURING_WAIT", id=cid)
        self.state, self.control = d, r["raw_seq"]

    def log(self, a, status, **more):
        self.joint.log("slots", dict(slot=a["key"], attempt=a["id"], start=a["start"],
                                     revision=a["revision"], status=status, **more))

    def begin(self, r):
        d = r["data"]
        fields(d, "attempt symbol iv bar")
        ints(d, "bar")
        key = s, iv, bar = d["symbol"], d["iv"], d["bar"]
        aid = d["attempt"]
        token(aid)
        require(key in self.expected and aid not in self.attempts, "unexpected slot or attempt")
        require(self.state is not None, "STATE required")
        attempts, retry_ns = self.retries.get(key, (0, 0))
        a = dict(key=key, id=aid, revision=self.state["enabled_ms"], state_raw=self.control,
                 start=r["raw_seq"], number=attempts+1, phase="SKIPPED", requested=set(), data={})
        self.attempts[aid] = a
        if key in self.done or key in self.pending:
            self.log(a, "DUPLICATE_SLOT")
            return
        step = rules.INTERVALS[iv]
        if not self.state["running"]:
            reason = "PAUSED"
        elif not r["trusted"]:
            reason = "CLOCK_UNCERTAIN"
        elif bar < a["revision"]:
            reason = "BEFORE_ENABLE"
        elif r["lo"]//step*step - 1 != bar or r["hi"]-bar > CONTRACT["start_limit_ms"]:
            reason = "OUTSIDE_START_WINDOW"
        elif r["mono_ns"] < retry_ns or attempts >= 3:
            reason = "RETRY_LIMIT"
        else:
            a["phase"] = "FETCH"
            self.pending.add(key)
            self.log(a, "RETRY" if attempts else "START")
            return
        self.log(a, reason)
        self.joint.loss(reason, attempt=aid)

    def request(self, d):
        a = self.attempts.get(d["attempt"])
        require(a and a["phase"] == "FETCH", "no fetching slot")
        s, iv, _ = a["key"]
        require(d["symbols"] == [s] and d["iv"] in (iv, "1h")
                and d["iv"] not in a["requested"], "wrong or repeated candle route")
        a["requested"].add(d["iv"])

    def publish(self, msg):
        d = msg["request"]
        a = self.attempts[d["attempt"]]
        if a["phase"] != "FETCH":
            self.log(a, "LATE_RESPONSE", rid=d["rid"])
            return
        a["data"][d["iv"]] = msg
        self.log(a, "CANDLE_PUBLISHED", request=msg["ref"])

    def fail(self, a, r, reason):
        a["phase"] = "FAILED"
        self.pending.remove(a["key"])
        a["data"].clear()
        delay = (2000, 5000, 0)[a["number"]-1]
        self.retries[a["key"]] = a["number"], r["mono_ns"] + delay*MS
        self.log(a, reason, attempt_number=a["number"], retry_delay_ms=delay)
        self.joint.loss(reason, attempt=a["id"])

    def signal(self, r, a):
        require(a["phase"] == "FETCH", "signal without active attempt")
        s, iv, bar = a["key"]
        hour = hour_close(bar)
        version = self.cache.get((s, hour)) if "1h" not in a["requested"] else None
        bars, hourly = a["data"].get(iv), a["data"].get("1h")
        if not bars or not (version or hourly):
            return self.fail(a, r, "INPUT_NOT_PUBLISHED")
        for msg, target in ((bars, bar), (hourly, hour)):
            if not msg:
                continue
            if msg["status"] != "OK":
                return self.fail(a, r, "INPUT_"+msg["status"])
            if not msg["trusted"] or not r["trusted"]:
                return self.fail(a, r, "CLOCK_UNCERTAIN")
            if msg["lower"] <= target:
                return self.fail(a, r, "REQUEST_BEFORE_CLOSE")
            require(msg["lower"] <= r["hi"], "candle requested after signal")
        try:
            if not version:
                hf = rules.features(hourly["decoded"], "1h", hour)
                version = dict(features={k: hf[k] for k in ("ts", "p", "fast", "slow")},
                               ref=hourly["ref"], lower=hourly["lower"],
                               received=hourly["received_ns"])
                self.cache[s, hour] = version
            f = rules.features(bars["decoded"], iv, bar)
        except (ValueError, ArithmeticError) as exc:
            return self.fail(a, r, str(exc))
        a.update(phase="SIGNAL", signal_ns=r["mono_ns"], signal_raw=r["raw_seq"],
                 input_ns=max(version["received"], bars["received_ns"]),
                 f=f, hour=version["features"], bar_request_lower=bars["lower"],
                 hour_lower=version["lower"], sources=[version["ref"], bars["ref"]])
        a["data"].clear()
        self.log(a, "SIGNAL", sources=a["sources"])

    def dispatch(self, r, a):
        if a["phase"] == "FAILED":
            self.log(a, "NO_SCAN")
            return
        require(a["phase"] == "SIGNAL", "dispatch before signal or duplicate")
        s, iv, bar = a["key"]
        model = self.joint.model
        regime = rules.regime(a["hour"])
        if r["trusted"]:
            require(a["bar_request_lower"] <= r["hi"], "SCAN bar_request_lower > hi")
            require(a["hour_lower"] <= r["hi"], "hour request lower > hi")
        data = dict(clock(r), symbol=s, iv=iv, bar_close_ms=bar, start_revision=a["revision"],
                    **{k: self.state[k] for k in ("enabled_ms", "running", "health_blocks")},
                    **{k: a[k] for k in ("bar_request_lower", "input_ns", "signal_ns", "f", "hour")},
                    occupied=model.occupied(s, iv, regime))
        n = len(model.pool.outside)
        link = model.emit(r, "SCAN", data, attempt=a["id"], start=a["start"],
                          initial_state=a["state_raw"], control=self.control,
                          signal=a["signal_raw"], requests=a["sources"])
        outside = model.pool.outside[n:]
        self.joint.check_depth_receipt(r, link)
        if any("INVALID_INPUT_TIME" in x["reasons"] for x in outside):
            self.joint.loss("INVALID_INPUT_TIME", attempt=a["id"])
        for cid in link["ids"]:
            c = model.pool.cards[cid]
            if c["filter"] == "FEATURE_MISSING":
                self.joint.loss("FEATURE_MISSING", id=cid, detail=c["reason"])
        a.update(phase="COMMITTED", scan=link["seq"])
        self.done.add(a["key"])
        self.pending.remove(a["key"])
        self.log(a, "SCAN", seq=link["seq"], ids=link["ids"], outside=outside)

    def acknowledge(self, r, a):
        model = self.joint.model
        ids = model.slot_cards.get(a["id"])
        require(a["phase"] == "COMMITTED" and ids, "ACK without durable intent or repeated ACK")
        require(all(model.base.outcomes[cid]["state"] == "WAIT_QUOTE" for cid in ids),
                "ACK after terminal outcome")
        a["phase"] = "ACK"
        self.acked.update(ids)
        if not r["trusted"] or self.state["enabled_ms"] != a["revision"]:
            self.joint.loss("NO_TRUSTED_READY", attempt=a["id"])
            return
        for cid in ids:
            model.emit(r, "READY", dict(id=cid, boot=r["boot_id"], ns=r["mono_ns"], hi=r["hi"]),
                       attempt=a["id"], scan=a["scan"], control=self.control)

    def event(self, r):
        if r["type"] == "STATE":
            return self.control_event(r)
        if r["type"] == "BEGIN":
            return self.begin(r)
        fields(r["data"], "attempt")
        a = self.attempts.get(r["data"]["attempt"])
        require(a, "unknown attempt")
        {"SIGNAL": self.signal, "DISPATCH": self.dispatch, "ACK": self.acknowledge}[r["type"]](r, a)

    def finish(self):
        for key in sorted(self.expected - self.done):
            self.joint.log("slots", dict(slot=key, status="MISSED_SLOT"))
            self.joint.loss("MISSED_SLOT", slot=key)
        for cid in self.joint.model.candidates:
            if cid not in self.acked:
                self.joint.loss("MISSING_ACK", id=cid)
        return dict(expected=len(self.expected), completed=len(self.done),
                    missed=len(self.expected-self.done), attempts=len(self.attempts))
