"""One causal pass. Selection has no access to the execution state."""
from collections import defaultdict
from datetime import UTC, datetime
from decimal import Decimal, localcontext

from lab.depth_replay.depth import Config, Replay
from scalp_v011 import execution as ex, rules

from .schema import H, records, require

MS = 1_000_000
DELAY = H["stresses"]["ready_delay_ms"]
SPLIT = H["partition"]["holdout_from_utc_ms"]


class Pool:
    def __init__(self):
        self.depth = Replay(Config(**H["depth"]))
        self.mapping = []
        self.slots = set()
        self.business_keys = set()
        self.outside = []
        self.cards = {}

    def step(self, ev, data):
        local = len(self.mapping) + 1
        ns = ev["mono_ns"]
        state = self.depth.step(dict(data, seq=local, ms=ns // MS))
        self.mapping.append(dict(local=local, seq=ev["seq"], mono_ns=ns,
                                 op=data["op"], action=state["action"]))
        return state["books"]

    def select(self, book, side, ns):
        if not book or book["status"] != "SYNCED":
            reason = (book["reason"] or book["status"]) if book else "NO_BOOK"
            return dict(filter="FEATURE_MISSING", reason=reason, book=book)
        publication = self.mapping[book["available_seq"] - 1]
        age = ns - book["last_diff_ms"] * MS
        require(0 <= age < H["depth"]["stale_ms"] * MS, "G1 freshness mismatch")
        amounts = book["features"]
        with localcontext() as ctx:
            ctx.prec = 2 * H["depth"]["max_decimal_chars"] + 4
            difference = Decimal(amounts["B"]) - Decimal(amounts["A"])
            passed = side * difference > 0
        return dict(filter="ACCEPT" if passed else "FILTER_REJECT",
                    reason="ALIGNED" if passed else "BALANCED" if not difference else "OPPOSED",
                    book=book, publication=publication, age_ns=age, difference=str(difference))

    def scan(self, ev, e):
        symbol, iv, bar = e["symbol"], e["iv"], e["bar_close_ms"]
        book = self.step(ev, {"op": "tick"}).get(symbol)
        slot = (symbol, iv, bar)
        common = dict(run_id=ev["run_id"], seq=ev["seq"], symbol=symbol, iv=iv, bar_close_ms=bar)
        if slot in self.slots:
            self.outside.append(dict(common, reasons=["DUPLICATE_SLOT"]))
            return []
        self.slots.add(slot)
        f, hour = e["f"], e["hour"]
        if (not ex.clock_ok(e) or not 0 < e["input_ns"] <= e["signal_ns"] <= e["ns"]
                or e["bar_request_lower"] <= bar or bar != f["ts"]
                or (bar + 1) % rules.INTERVALS[iv] or bar >= e["lo"]
                or hour["ts"] != (bar + 1) // 3600000 * 3600000 - 1
                or e["hi"] - hour["ts"] >= H["context_max_age_exclusive_ms"]):
            self.outside.append(dict(common, reasons=["INVALID_INPUT_TIME"]))
            return []
        regime = rules.regime(hour)
        choices = rules.candidates(f, regime)
        if not choices:
            self.outside.append(dict(common, regime=regime, reasons=["NO_SETUP"]))
        created = []
        for strategy, side in choices:
            key = dict(common, strategy=strategy, side=side)
            business = tuple(key[k] for k in H["key"] if k != "seq")
            require(business not in self.business_keys, "duplicate business key")
            self.business_keys.add(business)
            reasons = []
            if e["health_blocks"]:
                reasons.append("HEALTH_HALT")
            if not e["running"] or e["start_revision"] != e["enabled_ms"]:
                reasons.append("PAUSED")
            if e["enabled_ms"] is None or bar < e["enabled_ms"]:
                reasons.append("BEFORE_ENABLE")
            if e["hi"] - bar >= H["execution"]["expiration_inclusive_ms"]:
                reasons.append("SIGNAL_EXPIRED")
            if strategy in e["occupied"]:
                reasons.append("SHADOW_OCCUPIED")
            if reasons:
                self.outside.append(dict(key, regime=regime, reasons=reasons))
                continue

            cid = f"C{len(self.cards) + 1}"
            card = dict(id=cid, key=key, regime=regime, utc_ms=e["ms"], boot=e["boot"],
                        decision_ns=e["ns"], decision_hi=e["hi"], f=f, hour=hour,
                        A="WAIT_QUOTE", **self.select(book, side, e["ns"]))
            self.cards[cid] = card
            created.append(card)
        return created


def mark(out, code):
    if code not in out["issues"]:
        out["issues"].append(code)


def terminal(out, state, ev, reasons):
    out.update(state=state, terminal_ms=ev["utc_ms"], terminal_seq=ev["seq"], reasons=reasons)


def enter(card, out, ev, e):
    """Match engine.enter's wait/expire/ready/error/first-plan order."""
    key, ready = card["key"], out["ready"]
    bar = key["bar_close_ms"]
    waits = out["waits"]
    seq = ev["seq"]
    if not ex.clock_ok(e):
        waits.append([seq, "CLOCK_UNCERTAIN"])
        mark(out, "CLOCK_UNCERTAIN")
        return
    if e["hi"] - bar >= H["execution"]["expiration_inclusive_ms"]:
        terminal(out, "EXPIRED", ev, ["NO_CAUSAL_QUOTE"])
        return
    if (not ready or ready["boot"] != card["boot"] or ready["ns"] < card["decision_ns"]
            or ready["hi"] < card["decision_hi"] or e["ns"] < ready["ns"]):
        waits.append([seq, "NOT_READY"])
        return
    q = e["q"]
    error = ex.quote_error(q, e, ready=ready, bar=bar)
    if e["request_ns"] > ready["ns"]:
        previous = out.get("last_request_ns", ready["ns"])
        if e["request_ns"] - previous > H["coverage"]["slow_above_ms"] * MS:
            mark(out, "COVERAGE_UNKNOWN")
        out["last_request_ns"] = e["request_ns"]
        if e["source"] != "KNOWN":
            mark(out, "DATA_GAP" if e["source"] == "GAP" else "COVERAGE_UNKNOWN")
    if error:
        waits.append([seq, error])
        if error not in ("REQUEST_BEFORE_READY", "PRE_SIGNAL_QUOTE"):
            mark(out, error)
        return
    plan, reasons = rules.plan(q, card["f"], key["side"], key["iv"], e["ms"])
    if e["quarantine"]:
        reasons.append("SOURCE_RECOVERING")
    if e["health_blocks"]:
        reasons.append("HEALTH_HALT")
    fund = e["fund"]
    if not ex.fund_valid(fund, e):
        reasons.append("FUNDING_STALE")
    elif plan["deadline"] + H["execution"]["funding_buffer_ms"] >= fund["next"]:
        reasons.append("FUNDING_NEAR")
    mid = (q["ask"] + q["bid"]) / 2
    out.update(price_seq=seq, price_ms=e["ms"], quote=q, plan=plan, fund=fund,
               spread=(q["ask"] - q["bid"]) / mid, drift=abs(mid / card["f"]["p"] - 1),
               wait_ms=(e["ns"] - card["decision_ns"]) / MS)
    if reasons:
        terminal(out, "REJECTED", ev, reasons)
    else:
        p = ex.open_shadow(plan, key["symbol"], q, e, seq, fund)
        out.update(state="OPEN", entry_reason="FIRST_CAUSAL_QUOTE", position=p)


class Paths:
    """One trajectory per candidate, independent of B, for one readiness schedule."""
    def __init__(self, delay):
        self.delay = delay
        self.outcomes = {}
        self.active = defaultdict(dict)
        self.early = set()

    def start(self, card):
        cid = card["id"]
        if card["utc_ms"] < SPLIT:
            self.early.add(cid)
        self.active[card["key"]["symbol"]][cid] = card
        self.outcomes[cid] = dict(id=cid, outcome_id=f"{card['key']['run_id']}:{cid}:{self.delay}",
                                  state="WAIT_QUOTE", ready=None, waits=[], issues=[],
                                  reasons=[], terminal_ms=None, terminal_seq=None, crossed=False)

    def boundary(self, ev):
        if ev["utc_ms"] >= SPLIT and self.early:
            for cid in self.early:
                self.outcomes[cid]["crossed"] = True
            self.early.clear()

    def ready(self, ev):
        d = ev["data"]
        out = self.outcomes.get(d["id"])
        require(out is not None and out["ready"] is None, "unknown or duplicate READY")
        out["ready"] = dict(boot=d["boot"], seq=ev["seq"],
                            ns=d["ns"] + self.delay * MS, hi=d["hi"] + self.delay)

    def rest(self, ev, e):
        symbol = e["symbol"]
        e["funds"] = {symbol: e["fund"]}
        active = self.active[symbol]
        # Snapshot order before changing OPEN/WAIT states, never re-use an entry tick.
        for cid in sorted(active, key=lambda k: self.outcomes[k]["state"]):
            out = self.outcomes[cid]
            if out["state"] == "OPEN":
                if e["source"] != "KNOWN":
                    mark(out, "DATA_GAP" if e["source"] == "GAP" else "COVERAGE_UNKNOWN")
                p = out["position"]
                if ex.observe(p, e["q"], e, ev["seq"]):
                    terminal(out, p["status"], ev, p["hits"])
            else:
                enter(active[cid], out, ev, e)
            if out["terminal_ms"] is not None:
                self.early.discard(cid)
                del active[cid]


def replay(raw, save_card=None):
    pool = Pool()
    schedules = (Paths(0), Paths(DELAY))
    count = 0
    for ev in records(raw):
        count += 1
        for schedule in schedules:
            schedule.boundary(ev)
        data = ev["data"]
        e = dict(data, ns=ev["mono_ns"], ms=ev["utc_ms"], boot=ev["boot_id"])
        if ev["type"] == "DEPTH":
            pool.step(ev, data)
        elif ev["type"] == "SCAN":
            for card in pool.scan(ev, e):
                if save_card:
                    save_card(card)
                for schedule in schedules:
                    schedule.start(card)
        elif ev["type"] == "READY":
            for schedule in schedules:
                schedule.ready(ev)
        else:
            for schedule in schedules:
                schedule.rest(ev, e)
    return pool, schedules, count


def strict(out):
    """Allowlist, never convert unknown evidence to a zero return."""
    state = out["state"]
    p = out.get("position", {})
    flags = p.get("flags", [])
    bad = [v for v in flags if v != H["coverage"]["only_allowed_flag"]]
    if out["issues"] or bad:
        return None, (out["issues"] + bad)[0]
    if state == "REJECTED":
        missing = [v for v in out["reasons"] if v not in H["coverage"]["known_no_fill"]]
        if missing or not out["reasons"]:
            return None, missing[0] if missing else "UNKNOWN_REASON"
        return 0.0, "NO_FILL"
    if state != "CLOSED_OBSERVED":
        return None, state
    if (p["r"] is None or not out["reasons"]
            or any(v not in H["coverage"]["known_closed"] for v in out["reasons"])):
        return None, "UNKNOWN_EXIT"
    return p["r"], "FILLED"


def paired(card, out, extra_fee=0):
    a, quality = strict(out)
    p = out.get("position", {})
    flags = p.get("flags", [])
    extra = None
    if a is not None:
        extra = extra_fee * p.get("fee", 0.0) / p.get("r0", 1.0)
        a -= extra
    choice = card["filter"]
    b = 0.0 if choice == "FILTER_REJECT" else a if choice == "ACCEPT" else None
    end = out["terminal_ms"]
    period = "holdout" if card["utc_ms"] >= SPLIT else "development"
    if period == "development" and (end is None or out["crossed"] or end >= SPLIT):
        period = "purged"
    known = a is not None and b is not None
    reason = quality if a is None or known else "FEATURE_MISSING"
    return dict(id=card["id"], key=card["key"], outcome_id=out["outcome_id"],
                day=datetime.fromtimestamp(card["utc_ms"] // 1000, UTC).date().isoformat(),
                regime=card["regime"], period=period, end_ms=end,
                A=out["state"], B=out["state"] if choice == "ACCEPT" else choice,
                filter=choice, filter_reason=card["reason"], reasons=out["reasons"],
                flags=flags, issues=out["issues"], slow="SLOW_SAMPLE" in flags,
                quality_A=quality, included=known and period != "purged",
                reason="CROSS_BOUNDARY_OR_OPEN" if period == "purged" else reason,
                strict_funding_USDT=p["funding"] if quality == "FILLED" else None,
                extra_fee_R=extra, r_A=a, r_B=b, diff_R=b-a if known else None)


def pairs(pool, schedule, extra_fee=0):
    return [paired(c, schedule.outcomes[cid], extra_fee) for cid, c in pool.cards.items()]
