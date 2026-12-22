"""A single deterministic, incremental consumer for collection and offline replay."""
from base64 import b64decode, b64encode
from collections import Counter, deque

from lab.depth_replay.depth import Replay
from . import closing, diagnostics, protocol as p
from .protocol import g2, require, integer, keys, pack, MS, SEC, CUT, WINDOW, GET, SYMBOL

FEEDS = ("depth", "diff", "bookTicker", "premiumIndex", "klines_5m", "klines_1h")
STOP_CODES = {"WINDOW_END", "CANCELLED", "CLOCK_UNCERTAIN", "CLOCK_JUMP", "START_MISSED",
              "WS_ERROR", "WS_TIMEOUT", "WS_DISCONNECT", "PING_TIMEOUT", "TLS_ERROR",
              "GET_ERROR", "QUEUE_LIMIT", "MESSAGE_LIMIT", "PAYLOAD_LIMIT", "SERVER_DENIAL",
              "HTTP_REFUSED", "INTERNAL_ERROR", "ROW_LIMIT", "DISK_LIMIT"}


def stats(samples):
    if not samples:
        return None
    values = sorted(samples)
    return dict(n=len(values), min=values[0], max=values[-1],
                **{f"p{q}": values[(q*len(values)-1)//100] for q in (50, 95, 99)})


class Minute:
    def __init__(self, sink):
        self.sink = sink
        self.first = self.start = self.last = self.stop = self.end = None
        self.seq = self.offset = 0
        self.losses = Counter()
        self.slots = {}
        # Local lower bounds for the observer. Keep the existing schedule unchanged.
        self.request_ends = {}
        self.dial_end = None
        self.engine = Replay(g2.CONFIG)
        self.dial = self.opened = self.synced = self.last_diff = self.snapshot = None
        self.cut = self.observe = self.final = None
        self.pending = {}
        self.fifo = deque()
        self.queued = self.peak = self.peak_bytes = self.dropped = 0
        self.counts = dict.fromkeys(FEEDS, 0)
        self.payload = dict.fromkeys(FEEDS, 0)
        self.arrivals, self.delays, self.ages = [], [], []
        self.ticks = 0
        self.last_tick = 0
        self.terminal = None
        self.bad_clock = False

    def loss(self, reason, **data):
        self.losses[reason] += 1
        self.sink("losses", dict(raw_seq=self.seq, reason=reason, **data))

    def event(self, r):
        p.recheck(r)
        self.seq += 1
        require(r["raw_seq"] == self.seq and self.end is None, "sequence or after END")
        kind, d = r["type"], r["data"]
        if self.first is None:
            require(kind == "PROFILE" and d.get("origin") in p.ORIGINS)
            keys(d, "origin profile")
            require(pack(d["profile"]) == pack(p.PROFILE), "profile")
            self.first = r
            self.plan = p.plan(r)
            self.slots = {rid: dict(route=route, due_ns=route["due_ns"], state="PLANNED")
                          for rid, route in self.plan["slots"].items()}
        else:
            require(r["mono_ns"] >= self.last["mono_ns"] and
                    all(r[k] == self.first[k] for k in ("run_id", "boot_id")), "timeline")
            # The dispatcher samples synchronously. A later sample cannot begin
            # before the previous clock read ended, even with a wide UTC bound.
            require(r["mono_ns"] - self.last["mono_ns"] >= self.last["span_ns"],
                    "overlapping clock samples")
        if not r["trusted"]:
            self.bad_clock = True
            self.loss("CLOCK_UNCERTAIN", event=kind)
        if p.jump(self.first, r) or (self.last and p.jump(self.last, r)):
            self.bad_clock = True
            self.loss("CLOCK_JUMP", event=kind)
        self.last = r
        if kind == "PROFILE":
            require(self.seq == 1)
            return
        if self.stop:
            public = self.first["data"]["origin"] == "PUBLIC_CAPTURE"
            keys(d, "close transport diagnostics" if public else "close")
            require(kind == "END" and d["close"] in ("OK", "CLOSE_TIMEOUT", "CLOSE_ERROR"))
            if public:
                earliest = self.start["mono_ns"] + self.dial if self.dial is not None else 0
                t = d["transport"]
                closing.check(t, self.stop, r, self.opened is not None, self.dial is not None, earliest)
                diagnostics.check(d["diagnostics"], self, t)
                if self.stop["data"]["reason"] == "WINDOW_END" and any(
                        t[k] is not None and t[k] < self.start["mono_ns"] + WINDOW
                        for k in ("sent_ns", "received_ns", "eof_ns", "lost_ns")):
                    self.loss("WS_EARLY_CLOSE")
            if d["close"] != "OK":
                self.loss(d["close"])
            self.end = r
            return
        if self.terminal:
            require(kind == "STOP" and d.get("reason") == self.terminal, "after refusal")
        if kind in ("CHECK", "START"):
            keys(d, "")
            require(not self.start)
            if kind == "START":
                late = r["utc_ns"]-self.plan["W_ms"]*MS
                require(not self.bad_clock and 0 <= late < SEC and
                        r["mono_ns"]-self.first["mono_ns"] <= 302*SEC, "invalid start")
                self.start = r
            return
        if self.start:
            self.offset = r["mono_ns"]-self.start["mono_ns"]
            # Freeze BEFORE the first post-cut input, even if OBSERVE wakes up late.
            if self.cut is None and self.observe is None and self.offset > CUT:
                self.cut = self.view(CUT)
            # Preserve the cut first. Test the previous receipt BEFORE a frame
            # can replace it. A late STOP cannot extend the measured window.
            self.expire_receipt(min(self.offset, WINDOW))
        if kind == "STOP":
            return self.finish(d)
        require(self.start and self.offset < WINDOW, "outside window")
        if kind == "REFUSAL":
            keys(d, "rid request http code")
            require(d["code"] is None or integer(d["code"], -2**63))
            if d["rid"] is None:
                require(self.opened is not None and d["request"] is None and d["http"] is None)
            else:
                slot = self.match(d)
                require(integer(d["http"]) and d["http"] == 200 and
                        slot["send_ns"] < self.offset < slot["deadline_ns"])
                slot.update(receive=self.seq, rx_ns=self.offset, http=200, state="REFUSED",
                            done_ns=self.offset)
            self.terminal = "SERVER_DENIAL"
        elif kind == "DIAL":
            keys(d, "generation")
            require(self.dial is None and integer(d["generation"]) and d["generation"] == 1)
            self.dial = self.offset
            self.dial_end = r["mono_ns"] + r["span_ns"]
        elif kind == "OPEN":
            keys(d, "generation")
            require(self.opened is None and self.dial is not None and
                    self.offset-self.dial < GET and integer(d["generation"]) and d["generation"] == 1)
            self.opened = self.offset
            self.slots["depth.0"]["due_ns"] = self.offset
            self.step("start", self.offset)
        elif kind == "TICK":
            keys(d, "")
            require(self.offset >= (self.last_tick//g2.TICK+1)*g2.TICK, "early tick")
            self.last_tick = self.offset
            self.ticks += 1
            self.step("tick", self.offset)
        elif kind == "OBSERVE":
            keys(d, "")
            require(self.observe is None and self.offset >= CUT, "observe order")
            self.observe = self.cut or self.view(CUT)
            self.observe.update(dispatch_ns=self.offset, late_ns=self.offset-CUT, raw_seq=self.seq)
        elif kind == "SKIP":
            keys(d, "rid")
            s = self.slots[d["rid"]]
            route = s["route"]
            require(s["state"] == "PLANNED" and s["due_ns"] is not None
                    and self.offset >= s["due_ns"], "impossible skip")
            if self.offset >= route["expires_ns"]:
                why = "EXPIRED"
            elif self.busy(route["name"]):
                why = "BUSY"
            else:
                require(route["feed"] == "klines" and
                        (not r["trusted"] or r["lo"] <= route["endTime"]), "invalid skip")
                why = "UNCONFIRMED_CLOSE"
            s.update(state="SKIPPED", reason=why, done_ns=self.offset)
            self.loss("MISSED", rid=d["rid"], detail=why)
        elif kind == "REQUEST":
            self.request(d)
        elif kind == "TIMEOUT":
            keys(d, "rid request")
            slot = self.match(d)
            require(self.offset-slot["send_ns"] >= GET, "early timeout")
            slot.update(state="TIMEOUT", done_ns=self.offset)
            self.loss("GET_TIMEOUT", rid=d["rid"])
        elif kind in ("REPLY", "FRAME"):
            self.receive(r)
        elif kind == "PREPARE":
            self.prepare(r)
        elif kind == "PUBLISH":
            self.publish(d)
        else:
            raise ValueError("unknown event")

    def request(self, route):
        rid = route["rid"]
        slot = self.slots[rid]
        require(slot["state"] == "PLANNED" and pack(route) == pack(slot["route"]), "route")
        due = self.opened if route["feed"] == "depth" else route["due_ns"]
        require(due is not None and due <= self.offset < route["expires_ns"], "slot time")
        require(not self.busy(route["name"]), "overlapping GET")
        if route["feed"] == "klines":
            require(self.last["trusted"] and self.last["lo"] > route["endTime"], "open candle")
        self.request_ends[rid] = self.last["mono_ns"] + self.last["span_ns"]
        slot.update(request=self.seq, state="ACTIVE", send_ns=self.offset, late_ns=self.offset-due,
                    deadline_ns=min(WINDOW, self.offset+GET))

    def busy(self, name):
        return any(s["route"]["name"] == name and s["state"] in ("ACTIVE", "RECEIVED")
                   for s in self.slots.values())

    def match(self, d):
        slot = self.slots[d["rid"]]
        require(slot["state"] == "ACTIVE" and integer(d["request"]) and
                slot["request"] == d["request"], "wrong request")
        return slot

    def capacity(self, size):
        if size > g2.MESSAGE:
            return "MESSAGE_LIMIT"
        if size+sum(self.payload.values()) > g2.PAYLOAD:
            return "PAYLOAD_LIMIT"
        if len(self.pending) >= g2.QUEUE_COUNT or self.queued+size > g2.QUEUE_BYTES:
            return "QUEUE_LIMIT"

    def receive(self, r):
        d = r["data"]
        if r["type"] == "FRAME":
            keys(d, "generation body")
            require(self.opened is not None and integer(d["generation"]) and d["generation"] == 1)
            name, slot = "diff", None
            self.arrivals.append(self.offset)
            self.fifo.append(self.seq)
        else:
            keys(d, "rid request route http body")
            slot = self.match(d)
            require(pack(d["route"]) == pack(slot["route"]), "swapped response")
            require(slot["send_ns"] < self.offset < slot["deadline_ns"], "late reply")
            name = slot["route"]["name"]
            status = d["http"]
            require(integer(status, 100) and status <= 599)
            slot.update(receive=self.seq, rx_ns=self.offset, http=status, state="RECEIVED",
                        rtt_ns=self.offset-slot["send_ns"])
            if status != 200:
                require(d["body"] == "", "error page")
                self.terminal = "HTTP_REFUSED"
                self.loss("HTTP_"+str(status), rid=d["rid"])
                slot.update(state="REFUSED", done_ns=self.offset)
                return
        raw = d["body"]
        require(type(raw) is str and len(raw) <= 4*((g2.MESSAGE+2)//3), "body size")
        body = b64decode(raw, validate=True)
        require(b64encode(body).decode() == raw and not self.capacity(len(body)), "body limit")
        self.payload[name] += len(body)
        self.queued += len(body)
        self.pending[self.seq] = dict(name=name, slot=slot, body=body, receipt=r,
                                      rx_ns=self.offset, receive=self.seq)
        self.peak = max(self.peak, len(self.pending))
        self.peak_bytes = max(self.peak_bytes, self.queued)

    def prepare(self, r):
        d = r["data"]
        keys(d, "receive")
        require(integer(d["receive"]))
        m = self.pending[d["receive"]]
        require("prepare" not in m, "duplicate preparation")
        m.update(prepare=self.seq, prepare_ns=self.offset)
        name, rx = m["name"], m["receipt"]
        route = m["slot"]["route"] if m["slot"] else None
        try:
            obj = p.decode(name, m["body"], route)
            if name in ("bookTicker", "premiumIndex"):
                if not rx["trusted"] or not r["trusted"]:
                    raise g2.Fault("UNTRUSTED_REST")
                hi = p.market_upper(rx)
                m["receipt_hi"] = hi
                if name == "bookTicker":
                    projected = p.market_upper(r) - (r["mono_ns"]-rx["mono_ns"])*9999//10_000_000_000
                    m.update(projected_hi=projected, upper=min(hi, projected))
                    if obj["time"] > m["upper"]:
                        raise g2.Fault("UNCONFIRMED_EXCHANGE_TIME")
                elif obj["time"] > hi:
                    raise g2.Fault("FUNDING_AFTER_RECEIPT")
            m["obj"] = obj
        except g2.Fault as exc:
            m["error"] = str(exc)
            if str(exc) in ("SERVER_DENIAL", "SERVER_ERROR"):
                self.terminal = "SERVER_DENIAL"
                self.loss("SERVER_DENIAL", receive=m["receive"])
        except (ValueError, KeyError, TypeError, RecursionError, ArithmeticError, IndexError):
            m["error"] = "INVALID_"+name.upper()

    def expire_receipt(self, at):
        book = self.engine.books.get(SYMBOL)
        if book is None or book.status != "SYNCED" or not self.arrivals:
            return
        last = self.arrivals[-1]
        if at - last >= g2.CONFIG.stale_ms * MS:
            book.invalidate("STALE")
            self.loss("STALE", source="WS_RECEIPT", at_ns=at,
                      last_rx_ns=last, gap_ns=at-last)

    def step(self, op, at, obj=None):
        if self.opened is None:
            return
        if obj is None:
            obj = g2.normalize(g2.Frame(op, at, 0), self.seq, 0)
        # One synthetic tick may precede the current event on a delayed wake.
        seq = self.engine.seq + 1
        old = self.engine.books.get(SYMBOL)
        valid = not old or old.status != "INVALID"
        result = self.engine.step(dict(obj, seq=seq, ms=at//MS))
        view = result["books"][SYMBOL]
        if view["status"] == "INVALID" and valid:
            self.loss(view["reason"], at_ns=at)
        if self.synced is None and view["status"] == "SYNCED":
            # A bridge or a buffered diff may already be stale on first use.
            self.expire_receipt(at)
            if self.engine.books[SYMBOL].status == "SYNCED":
                self.synced = at
        return result["action"]

    def publish(self, d):
        keys(d, "receive prepare")
        require(integer(d["receive"]) and integer(d["prepare"]))
        m = self.pending.pop(d["receive"])
        require(d["prepare"] == m["prepare"], "preparation mismatch")
        self.queued -= len(m["body"])
        name, obj, slot = m["name"], m.get("obj"), m["slot"]
        link = {k: v for k, v in m.items() if k not in ("slot", "body", "receipt", "obj")}
        delay = self.offset-m["rx_ns"]
        self.delays.append(delay)
        link.update(publish=self.seq, available_ns=self.offset, delay_ns=delay)
        if slot:
            link.update(request=slot["request"], rid=slot["route"]["rid"])
            if obj and "time" in obj:
                if m["receipt"]["trusted"] and not self.bad_clock:
                    link.update(age_time_ns=m["receipt"]["utc_ns"]-obj["time"]*MS)
                else:
                    link.update(age_time_ns=None, age_reason="CLOCK_UNCERTAIN")
        if name == "diff":
            require(self.fifo.popleft() == m["receive"], "WS order")
        if "error" in m:
            self.loss(m["error"], receive=m["receive"], feed=name)
            if name in ("diff", "depth"):
                self.engine.books[SYMBOL].invalidate(m["error"])
        elif name in ("depth", "diff"):
            action = self.step("data", self.offset, obj)
            book = self.engine.books[SYMBOL]
            link.update(action=action, status=book.status, u=obj.get("u", book.u))
            if name == "diff":
                if action in ("APPLIED", "BUFFERED"):
                    self.last_diff = dict(frame_raw=m["receive"], diff_publish=self.seq,
                                          rx_ns=m["rx_ns"], u=obj["u"])
                age = m["receipt"]["utc_ns"]-obj["E"]*MS
                if m["receipt"]["trusted"] and not self.bad_clock:
                    self.ages.append(age)
                    link.update(age_E_ns=age)
                else:
                    link.update(age_E_ns=None, age_reason="CLOCK_UNCERTAIN")
            else:
                self.snapshot = dict(reply=m["receive"], publication=self.seq)
            if book.status == "INVALID":
                link["error"] = book.reason
        else:
            link["value"] = obj
        if "error" not in link:
            self.counts[name] += 1
        if slot:
            slot.update(state="INVALID" if "error" in link else "OK", done_ns=self.offset,
                        publish=self.seq)
            if "value" in link:
                slot["value"] = obj
        self.sink("links", link)

    def view(self, at):
        # A late OBSERVE can reconstruct a cut strictly between two raw events.
        self.expire_receipt(at)
        self.step("tick", at)
        book = self.engine.books.get(SYMBOL)
        v = dict(at_ns=at, status=book.status if book else "NO_WS", u=None,
                 book_sha256=None, age_ns=None, features=None, snapshot=self.snapshot,
                 frame_raw=None, diff_publish=None, book_slot=None, premium_slot=None,
                 close_5m=None, close_1h=None, rest={})
        if book and book.status == "SYNCED":
            require(self.last_diff and self.last_diff["u"] == book.u, "wrong diff")
            age = at-self.last_diff["rx_ns"]
            v.update(self.last_diff, age_ns=age, book_sha256=g2.book_hash(book),
                     features=book.published.copy())
            if age >= p.PROFILE["receipt_ns"]:
                v.update(status="DEPTH_RECEIPT_STALE")
                self.loss("DEPTH_RECEIPT_STALE", at_ns=at, frame_raw=v["frame_raw"], age_ns=age)
        else:
            v["reason"] = book.reason if book else "NO_WS"
            self.loss("UNSYNCED", at_ns=at)
        for name, field in (("bookTicker", "book_slot"), ("premiumIndex", "premium_slot"),
                            ("klines_5m", "close_5m"), ("klines_1h", "close_1h")):
            due = [s for s in self.slots.values() if s["route"]["name"] == name
                   and s["route"]["due_ns"] <= at]
            if not due:
                continue
            s = due[-1]
            if s["state"] == "OK":
                v[field] = s["value"].get("close", s["route"]["slot"])
                v["rest"][name] = dict(publish=s["publish"], receive=s["receive"], **s["value"])
            elif at == CUT:
                self.loss("SLICE_MISSING", rid=s["route"]["rid"])
        return v

    def finish(self, d):
        keys(d, "reason code")
        reason = d["reason"]
        require(reason in STOP_CODES and (d["code"] is None or integer(d["code"], -2**63)))
        self.stop = self.last
        if reason == "WINDOW_END":
            require(self.start and self.offset >= WINDOW, "early window end")
            at = WINDOW
        else:
            self.loss(reason, code=d["code"])
            at = min(self.offset, WINDOW)
            if reason in ("QUEUE_LIMIT", "MESSAGE_LIMIT", "PAYLOAD_LIMIT"):
                self.dropped += 1
            if reason in ("WS_DISCONNECT", "PING_TIMEOUT", "WS_ERROR"):
                self.step("disconnect", at)
        if self.start:
            self.final = self.view(at)
        if not self.observe:
            self.loss("NO_OBSERVATION")
        if not self.ticks:
            self.loss("NO_TICKS")
        elif reason == "WINDOW_END" and self.ticks < WINDOW//g2.TICK-1:
            self.loss("TIMER_GAP", missed=WINDOW//g2.TICK-1-self.ticks)
        for mid in self.pending:
            self.loss("NOT_PUBLISHED", receive=mid)
        for rid, s in self.slots.items():
            if s["state"] in ("PLANNED", "ACTIVE", "RECEIVED"):
                state = {"PLANNED": "MISSED", "ACTIVE": "UNFINISHED",
                         "RECEIVED": "UNPUBLISHED"}[s["state"]]
                self.loss(state, rid=rid)
                s.update(state=state)
        if not self.counts["diff"]:
            self.loss("NO_DIFF")

    def quality(self):
        require(self.end is not None, "missing END")
        reason = self.stop["data"]["reason"]
        elapsed = (self.stop["mono_ns"]-self.start["mono_ns"]) if self.start else None
        length = min(elapsed, WINDOW) if self.start else 0
        gaps = [b-a for a, b in zip(self.arrivals, self.arrivals[1:])]
        edges = [0, *self.arrivals, length]
        silences = [(b-a, a, b) for a, b in zip(edges, edges[1:])]
        gap, left, right = max(silences)
        missing = sum(s["state"] != "OK" for s in self.slots.values())
        return dict(origin=self.first["data"]["origin"], eligible=False, effect_R=None,
                    capture=reason, quality="INCOMPLETE" if self.losses else "COMPLETE",
                    symbol=SYMBOL, window_ns=length, start_mono_ns=self.start and self.start["mono_ns"],
                    start_utc_ns=self.start and self.start["utc_ns"],
                    late_ns=self.start and self.start["utc_ns"]-self.plan["W_ms"]*MS,
                    planned_utc_ms=self.plan["W_ms"], forecast_ns=self.plan["forecast_ns"],
                    wait_ns=(self.start or self.stop)["mono_ns"]-self.first["mono_ns"],
                    start_check_delta_ns=(self.start or self.stop)["utc_ns"]-self.plan["W_ms"]*MS,
                    stop_code=self.stop["data"]["code"],
                    stop_dispatch_ns=elapsed, T_ms=self.plan["T_ms"], rows=self.seq,
                    losses=dict(self.losses), observe=self.observe, final=self.final,
                    counts=dict(self.counts, missed=missing, local_drop=self.dropped,
                                received_ws=len(self.arrivals), ticks=self.ticks),
                    open_ns=self.opened, dial_ns=self.dial, first_sync_ns=self.synced,
                    sync_duration_ns=self.synced-self.opened if self.synced is not None else None,
                    gaps_ns=stats(gaps), longest_silence_ns=gap, silence_edges_ns=[left, right],
                    queue_peak=self.peak, queue_peak_bytes=self.peak_bytes,
                    delivery_ns=stats(self.delays), payload_bytes=self.payload,
                    age_E_ns=None if self.bad_clock else stats(self.ages),
                    age_reason="CLOCK_UNCERTAIN" if self.bad_clock else None,
                    **self.end["data"])
