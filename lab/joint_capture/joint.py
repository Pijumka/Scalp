"""Chronological dispatcher. Source and persistence are independent of this state."""
from collections import Counter

from lab.paired_shadow.schema import H, fields, require, ints, token, pack
from scalp_v011 import execution

from . import profile
from .profile import BOOK, FUND, LIMITS, MS, clock, stamp
from .projection import Projection
from .slots import Slots


class Joint:
    def __init__(self, sink, first):
        self.sink = sink
        self.symbols = first["data"]["symbols"]
        self.polls, expected = profile.schedule(first)
        self.model = Projection(sink)
        self.slots = Slots(self, expected)
        self.losses = Counter()
        self.pending = {}
        self.used = set()
        self.depth = {}
        self.diff_receipts = {}
        self.buffered = self.peak_bytes = self.peak_count = 0
        self.funding = {}
        self.started = {kind: set() for kind in self.polls}
        self.published = Counter()
        self.success = Counter()
        self.sink.append("schedule", pack(dict(slots=sorted(expected),
                              polls_ns={k: list(v) for k, v in self.polls.items()})))
        self.sink.sync("schedule")
        self.observe_clock(first)

    def observe_clock(self, r):
        self.current = r["raw_seq"]
        if not r["trusted"]:
            self.loss("CLOCK_UNCERTAIN", event=r["type"])

    def log(self, name, data):
        self.sink.append(name, pack(dict(raw_seq=self.current, **data)))

    def loss(self, code, **data):
        self.losses[code] += 1
        self.log("losses", dict(reason=code, **data))

    def register(self, rid, msg):
        require(rid not in self.used, "duplicate message or request ID")
        require(len(self.pending) < LIMITS["queue"], "queue count limit")
        self.used.add(rid)
        self.pending[rid] = msg
        self.peak_count = max(self.peak_count, len(self.pending))

    def queue(self, msg, text, decoded, status, r):
        size = len(text.encode())
        self.buffered += size
        require(self.buffered <= LIMITS["queue_bytes"], "queue byte limit")
        self.peak_bytes = max(self.peak_bytes, self.buffered)
        msg.update(size=size, decoded=decoded, received_ns=r["mono_ns"], status=status)
        msg["receipt_hi"] = r["hi"] if r["trusted"] else None
        msg["ref"]["receive"] = self.current
        if status != "OK":
            self.loss(status, request=msg["ref"].copy())

    def request(self, r):
        d = r["data"]
        profile.subset(d.get("symbols"), self.symbols)
        profile.route(d)
        feed, rid = d["feed"], d["rid"]
        if feed in self.polls:
            require(d["symbols"] == self.symbols, "packet composition")
            require(r["mono_ns"] in self.polls[feed] and r["mono_ns"] not in self.started[feed],
                    "unexpected poll time")
            require(not any(m["feed"] == feed for m in self.pending.values()),
                    "previous poll not published")
            self.started[feed].add(r["mono_ns"])
            self.log("polls", dict(status="REQUEST", feed=feed, ns=r["mono_ns"], rid=rid))
        elif feed == "klines":
            self.slots.request(d)
        else:
            require(self.depth.get((d["symbols"][0], d["g"])) == d["c"], "depth request generation")
        self.register(rid, dict(request=d, feed=feed, lower=r["lo"], trusted=r["trusted"],
                                request_ns=r["mono_ns"], ref=dict(rid=rid, request=self.current)))

    def reply(self, r):
        d = r["data"]
        fields(d, "request status body")
        route = d["request"]
        require(type(route) is dict, "reply route")
        msg = self.pending.get(route.get("rid"))
        require(msg and "received_ns" not in msg and pack(msg["request"]) == pack(route),
                "orphan or mismatched reply")
        require(r["mono_ns"] > msg["request_ns"], "reply before request")
        require(d["status"] in ("OK", "GAP", "UNKNOWN") and type(d["body"]) is str, "reply status")
        if d["status"] == "OK":
            decoded = profile.decode(route, d["body"])
        else:
            if d["body"]:
                profile.body(d["body"])
            decoded = None
        self.queue(msg, d["body"], decoded, d["status"], r)

    def connection(self, r):
        d = r["data"]
        if r["type"] == "CONNECT":
            fields(d, "symbol g c")
            ints(d, "g")
            token(d["c"])
            s = d["symbol"]
            require(s in self.symbols and d["g"] > 0, "depth symbol or generation")
            key = s, d["g"]
            require(key not in self.depth, "duplicate generation")
            self.depth[key] = d["c"]
            row = dict(op="start", s=s, g=d["g"], c=d["c"])
        else:
            fields(d, "c")
            require(d["c"] in self.depth.values(), "unknown connection")
            row = dict(op="disconnect", c=d["c"])
            self.loss("DISCONNECT", c=d["c"])
        self.model.emit(r, "DEPTH", row, connection=self.current)

    def frame(self, r):
        d = r["data"]
        row = profile.diff(d)
        require(self.depth.get((d["symbol"], d["g"])) == d["c"], "unknown frame generation")
        msg = dict(feed="diff", ref=dict(mid=d["mid"]))
        self.register(d["mid"], msg)
        self.queue(msg, d["body"], row, "OK", r)

    def prepare(self, r, msg):
        require(msg["feed"] == BOOK and "prepare" not in msg["ref"], "invalid preparation")
        before = stamp(r)
        queued = before["ns"] - msg["received_ns"]
        # Queueing may tighten a trusted receipt bound, never expand it.
        projected = before["hi"] - queued*9999//10_000_000_000 if before["trusted"] else None
        if projected is not None:
            require(projected >= 0, "invalid projected UTC")
        receipt = msg["receipt_hi"]
        usable = receipt is not None and projected is not None
        upper = min(receipt, projected) if usable else 0
        watch = [s for s in self.symbols if self.model.base.active.get(s)]
        wait = execution.confirmation_wait_ms(before, [
            q["ts"] for s, q in (msg["decoded"] or {}).items()
            if usable and s in watch and q["ts"] <= upper])
        msg["ref"].update(prepare=self.current, queued_ns=queued, confirmation_wait_ms=wait,
                          projected_upper=projected, receipt_upper=receipt)
        msg.update(upper=upper, usable=usable, due=before["ns"] + wait*MS, funds=self.funding.copy())

    def book(self, r, msg, rows):
        require("due" in msg and r["mono_ns"] >= msg["due"], "unprepared or confirmation pending")
        require(self.slots.state is not None, "STATE required")
        for s in self.symbols:
            q = rows.get(s)
            source = msg["status"] if msg["status"] != "OK" else "KNOWN" if q else "GAP"
            if q and not msg["usable"]:
                q, source = None, "UNKNOWN"
            fund, ref = msg["funds"].get(s, (None, None))
            if fund is None:
                self.loss("FUNDING_UNAVAILABLE", symbol=s, packet=msg["ref"])
            data = dict(clock(r), symbol=s, request_boot=r["boot_id"], request_ns=msg["request_ns"],
                        received_ns=msg["received_ns"], confirmation_upper=msg["upper"],
                        q=q, fund=fund, quarantine=s in self.slots.state["quarantine"],
                        health_blocks=self.slots.state["health_blocks"], source=source)
            error = execution.quote_error(q, stamp(r) | data)
            if error and q:
                self.loss(error, symbol=s, packet=msg["ref"])
            self.model.emit(r, "REST", data, packet=msg["ref"], funding=ref, control=self.slots.control)

    def check_depth_receipt(self, r, link):
        # G1 sees publication time. Check actual receipt separately, including a
        # buffered diff applied at snapshot time. Keep G4.1a output diagnostic.
        book = link["book"]
        if not link["ids"] or not book or book["status"] != "SYNCED":
            return
        s = link["symbol"]
        g, u, received, raw = self.diff_receipts[s]
        require((g, u) == (book["g"], book["u"]), "unmatched depth receipt")
        age = r["mono_ns"] - received
        if age >= H["depth"]["stale_ms"] * MS:
            self.loss("DEPTH_RECEIPT_STALE", symbol=s, generation=g, u=u, frame_raw=raw,
                      age_ns=age, ids=link["ids"], seq=link["seq"])

    def publish(self, r):
        d = r["data"]
        fields(d, "ref")
        token(d["ref"])
        msg = self.pending.get(d["ref"])
        require(msg and "received_ns" in msg, "unknown or unpublished receipt")
        if r["type"] == "PREPARE":
            return self.prepare(r, msg)
        del self.pending[d["ref"]]
        self.buffered -= msg["size"]
        msg["ref"]["publish"] = self.current
        feed = msg["feed"]
        if feed in ("depth", "diff"):
            if msg["status"] != "OK":
                return
            link = self.model.emit(r, "DEPTH", msg["decoded"], message=msg["ref"])
            if feed == "diff" and link["g1"]["action"] in ("APPLIED", "BUFFERED"):
                row = msg["decoded"]
                self.diff_receipts[row["s"]] = (row["g"], row["u"], msg["received_ns"],
                                                msg["ref"]["receive"])
            if link["g1"]["action"] in ("INVALID", "IGNORED_INVALID", "IGNORED_OLD"):
                self.loss(link["g1"]["action"], detail=link["book"]["reason"], seq=link["seq"])
        elif feed == "klines":
            self.slots.publish(msg)
        else:
            self.published[feed] += 1
            rows = msg["decoded"] or {}
            missing = [s for s in self.symbols if s not in rows]
            self.success[feed] += int(not missing)
            self.log("polls", dict(status="PUBLISHED", feed=feed, request=msg["ref"], missing=missing))
            if missing:
                self.loss("PACKET_MISSING", feed=feed, symbols=missing)
            if feed == FUND:
                # A failed/missing refresh is unknown. A packet already prepared is immutable.
                for s in self.symbols:
                    value = rows.get(s)
                    if msg["receipt_hi"] is None:
                        value = None
                    elif value and value["ts"] > msg["receipt_hi"]:
                        self.loss("FUNDING_AFTER_RECEIPT", symbol=s, packet=msg["ref"],
                                  ts=value["ts"], receipt_upper=msg["receipt_hi"])
                        value = None
                    self.funding[s] = (value, msg["ref"])
            else:
                self.book(r, msg, rows)

    def accept(self, r):
        self.observe_clock(r)
        t = r["type"]
        if t in ("STATE", "BEGIN", "SIGNAL", "DISPATCH", "ACK"):
            self.slots.event(r)
        elif t in ("CONNECT", "DISCONNECT"):
            self.connection(r)
        elif t == "FRAME":
            self.frame(r)
        elif t == "REQUEST":
            self.request(r)
        elif t == "REPLY":
            self.reply(r)
        elif t in ("PUBLISH", "PREPARE"):
            self.publish(r)
        else:
            raise ValueError("unexpected raw event")

    def close(self, end):
        self.observe_clock(end)
        reason = end["data"]["reason"]
        if reason != "WINDOW_END":
            self.loss(reason)
        for msg in self.pending.values():
            self.loss("NOT_PUBLISHED", feed=msg["feed"], message=msg["ref"])
        stats = {}
        for feed, times in self.polls.items():
            for ns in times:
                if ns not in self.started[feed]:
                    self.loss("POLL_NOT_STARTED", feed=feed, due_ns=ns)
            stats[feed] = dict(expected=len(times), started=len(self.started[feed]),
                               published=self.published[feed], completed=self.success[feed],
                               missed=len(times)-self.success[feed])
        slots = self.slots.finish()
        if self.model.seq == 0:
            # G4.1a requires a nonempty journal. A virtual clock tick carries no
            # market observation, no price and no opportunity to trade.
            self.loss("NO_EXPORTABLE_OBSERVATIONS")
            self.model.emit(end, "DEPTH", {"op": "tick"}, clock_only=self.current)
        self.model.close_index()
        return dict(reason=reason, profile=profile.PROFILE, raw_rows=self.current,
                    export_rows=self.model.seq, queue_peak=self.peak_count, queue_bytes=self.peak_bytes,
                    slots=slots, polls=stats, losses=dict(self.losses))
