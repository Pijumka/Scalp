"""Causal G3 flow. Only local reception times advance the windows."""
from collections import Counter, deque
from dataclasses import dataclass
import json
import re

NS = 1_000_000_000
WINDOWS = (1, 5, 30)
SILENCE = 2 * NS
LIMIT = 16_384
LINE_LIMIT = 65_536
SCHEMA = "trade-card/1"
RULES = "g3-aggtrade/1"
KEYS = {"run_id", "seq", "mono_ns", "utc_ms", "symbol", "generation", "kind", "payload"}
KINDS = ("OPEN", "TRADE", "HEARTBEAT", "GAP", "CLOSE", "DECISION")
AMOUNT = re.compile(r"[0-9]{1,12}(?:\.[0-9]{1,12})?")
TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
PAIR = re.compile(r"[A-Z0-9]{1,24}USDT")
SUMS = ("buy_qty", "sell_qty", "buy_quote", "sell_quote", "delta_qty", "delta_quote")
CAUSES = {
    "NOT_OPEN": "Серия ещё не открыта.",
    "OLD_GENERATION": "Запрошено старое поколение.",
    "GAP": "Зафиксирован разрыв потока.",
    "LOCAL_LOSS": "Зафиксирована локальная потеря данных.",
    "CLOSED": "Канал закрыт.",
    "STALE": "Канал не подтверждал активность более двух секунд.",
    "BAD_PAYLOAD": "Получены некорректные данные сделки.",
    "DUPLICATE_CONFLICT": "Данные повторного агрегата отличаются.",
    "ID_BACKWARD": "Номер агрегата уменьшился.",
    "ID_GAP": "Нарушена последовательность номеров агрегатов.",
    "OVERFLOW": "Превышен лимит очереди сделок.",
}


class Invalid(ValueError):
    """Invalid recording, parameter or persisted artifact."""


def identifier(value, name="decision_id"):
    if type(value) is not str or not TOKEN.fullmatch(value):
        raise Invalid(f"invalid {name}")
    return value


def natural(value, minimum=0):
    return type(value) is int and value >= minimum


def profile(limit):
    if not natural(limit, 1) or limit > LIMIT:
        raise Invalid(f"queue_limit must be in 1..{LIMIT}")
    return dict(windows_s=list(WINDOWS), interval="(t-W,t]", max_silence_ns=SILENCE,
                queue_limit=limit, qty_places=12, quote_places=24)


def canonical(obj):
    return (json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                       allow_nan=False) + "\n").encode("utf-8")


class Object(dict):
    """Retain duplicate-key errors until the addressable payload is known."""
    def __init__(self, pairs):
        super().__init__(pairs)
        self.repeated = len(self) != len(pairs)


@dataclass(frozen=True, slots=True)
class FractionToken:
    # Preserve the spelling of numeric extras without accepting them as strings.
    literal: str


def reject(token):
    raise Invalid(f"invalid JSON constant {token}")


def parse(line):
    if len(line) > LINE_LIMIT:
        raise Invalid("line exceeds byte limit")
    try:
        row = json.loads(line.decode("utf-8"), parse_constant=reject, parse_float=FractionToken,
                         object_pairs_hook=Object)
    except (ValueError, RecursionError) as exc:
        raise Invalid(f"invalid JSON: {exc}") from None
    if not isinstance(row, Object) or row.repeated or row.keys() != KEYS:
        raise Invalid("invalid envelope or duplicate field")
    identifier(row["run_id"], "run_id")
    if type(row["symbol"]) is not str or not PAIR.fullmatch(row["symbol"]):
        raise Invalid("invalid symbol")
    for name in ("seq", "generation", "mono_ns", "utc_ms"):
        if not natural(row[name], int(name in ("seq", "generation"))):
            raise Invalid(f"invalid {name}")
    if row["kind"] not in KINDS:
        raise Invalid("unknown kind")
    return row


def valid_tree(obj):
    if isinstance(obj, Object):
        return not obj.repeated and all(valid_tree(v) for v in obj.values())
    if isinstance(obj, list):
        return all(valid_tree(v) for v in obj)
    return True


def identical(left, right):
    """Compare every field, including extras. JSON true must differ from 1."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(identical(v, right[k]) for k, v in left.items())
    if isinstance(left, list):
        return len(left) == len(right) and all(identical(a, b) for a, b in zip(left, right))
    return left == right


def amount(text):
    if type(text) is not str or not AMOUNT.fullmatch(text):
        return 0
    whole, _, digits = text.partition(".")
    return int(whole + digits.ljust(12, "0"))


def exact(value, places=12):
    digits = str(abs(value)).zfill(places + 1)
    result = (digits[:-places] + "." + digits[-places:]).rstrip("0").rstrip(".")
    return ("-" if value < 0 else "") + result


@dataclass(frozen=True, slots=True)
class Trade:
    mono_ns: int
    buy: bool
    qty: int
    quote: int


class Window:
    """Queues share references to the same immutable trades."""
    def __init__(self, seconds):
        self.width = seconds * NS
        self.queue = deque()
        self.buy_qty = self.sell_qty = self.buy_quote = self.sell_quote = 0

    def change(self, trade, sign):
        if trade.buy:
            self.buy_qty += sign * trade.qty
            self.buy_quote += sign * trade.quote
        else:
            self.sell_qty += sign * trade.qty
            self.sell_quote += sign * trade.quote

    def expire(self, now):
        left = now - self.width
        while self.queue and self.queue[0].mono_ns <= left:
            self.change(self.queue.popleft(), -1)

    def accept(self, trade):
        self.queue.append(trade)
        self.change(trade, 1)

    def snapshot(self, now, reason):
        result = dict(status=reason or "READY", reason=reason,
                      left_exclusive_ns=now - self.width)
        if reason:
            result.update(count=None, **dict.fromkeys(SUMS))
        else:
            result.update(count=len(self.queue),
                          buy_qty=exact(self.buy_qty), sell_qty=exact(self.sell_qty),
                          buy_quote=exact(self.buy_quote, 24), sell_quote=exact(self.sell_quote, 24),
                          delta_qty=exact(self.buy_qty - self.sell_qty),
                          delta_quote=exact(self.buy_quote - self.sell_quote, 24))
        return result


def point(row):
    return {k: row[k] for k in ("seq", "mono_ns", "utc_ms")}


def control(kind, payload):
    if not isinstance(payload, Object) or payload.repeated:
        raise Invalid(f"bad {kind} payload")
    if kind == "OPEN" and payload.keys() == {"connection_id"}:
        return identifier(payload["connection_id"], "connection_id")
    if kind == "DECISION" and payload.keys() == {"decision_id"}:
        return identifier(payload["decision_id"])
    if kind == "GAP" and payload == {"reason": "LOCAL_LOSS"}:
        return "LOCAL_LOSS"
    if kind in ("CLOSE", "HEARTBEAT", "GAP") and not payload:
        return {"CLOSE": "CLOSED", "GAP": "GAP"}.get(kind)
    raise Invalid(f"bad {kind} payload")


class Series:
    """At most one live generation per instrument. First loss reason is sticky."""
    def __init__(self, limit):
        self.limit = limit
        self.events = Counter()
        self.losses = Counter()
        self.generation = 0
        self.opening = self.connection = self.confirmed = None
        self.reason = "NOT_OPEN"
        self.peak = 0
        self.reset()

    def reset(self):
        self.windows = {s: Window(s) for s in WINDOWS}
        self.cvd = 0
        self.last = self.last_payload = None

    def invalidate(self, reason):
        self.reason = reason
        self.losses[reason] += 1
        self.events["cleared"] += len(self.windows[30].queue)
        self.reset()

    def advance(self, now):
        if self.reason:
            return
        if now - self.confirmed > SILENCE:
            self.invalidate("STALE")
            return
        before = len(self.windows[30].queue)
        for window in self.windows.values():
            window.expire(now)
        self.events["expired_30s"] += before - len(self.windows[30].queue)

    def trade(self, row):
        obj = row["payload"]
        if (not isinstance(obj, Object) or not valid_tree(obj) or obj.get("e") != "aggTrade"
                or obj.get("s") != row["symbol"] or type(obj.get("m")) is not bool
                or not all(natural(obj.get(k)) for k in ("a", "E", "T"))):
            return self.invalidate("BAD_PAYLOAD")
        price, qty = amount(obj.get("p")), amount(obj.get("q"))
        if not price or not qty:
            return self.invalidate("BAD_PAYLOAD")
        if self.last is not None:
            move = obj["a"] - self.last["a"]
            if move == 0:
                if identical(obj, self.last_payload):
                    self.events["duplicates"] += 1
                    return
                return self.invalidate("DUPLICATE_CONFLICT")
            if move < 0:
                return self.invalidate("ID_BACKWARD")
            if move > 1:
                return self.invalidate("ID_GAP")
        if len(self.windows[30].queue) >= self.limit:
            return self.invalidate("OVERFLOW")
        entry = Trade(row["mono_ns"], not obj["m"], qty, price * qty)
        for window in self.windows.values():
            window.accept(entry)
        self.cvd += qty if entry.buy else -qty
        self.last = dict(point(row), a=obj["a"], E=obj["E"], T=obj["T"])
        self.last_payload = obj
        self.confirmed = entry.mono_ns
        self.events["accepted"] += 1
        self.peak = max(self.peak, len(self.windows[30].queue))

    def apply(self, row):
        now, g, kind = row["mono_ns"], row["generation"], row["kind"]
        self.advance(now)
        value = control(kind, row["payload"]) if kind != "TRADE" else None
        if kind == "OPEN" and g > self.generation:
            self.events["cleared"] += len(self.windows[30].queue)
            self.reset()
            self.generation, self.connection, self.opening = g, value, point(row)
            self.reason, self.confirmed = None, now
            self.events["opened"] += 1
        elif kind == "DECISION":
            return self.decide(row, value)
        elif g < self.generation:
            self.events["old_generation"] += 1
        elif g > self.generation:
            self.events["before_open"] += 1
        elif kind == "OPEN":
            self.events["repeat_open"] += 1
        elif self.reason:
            self.events["after_loss"] += 1
        elif kind == "HEARTBEAT":
            self.confirmed = now
            self.events["heartbeats"] += 1
        elif kind == "TRADE":
            self.trade(row)
        else:
            self.invalidate(value)
        return None

    def decide(self, row, decision_id):
        now, g = row["mono_ns"], row["generation"]
        known = g == self.generation
        reason = self.reason if known else ("OLD_GENERATION" if g < self.generation else "NOT_OPEN")
        symbol = row["symbol"]
        series = f"{row['run_id']}:{symbol}:{g}:{self.opening['seq']}" if known else None
        windows = {}
        for seconds, window in self.windows.items():
            unavailable = reason
            if reason is None and now - self.opening["mono_ns"] < window.width:
                unavailable = "WARMUP"
            windows[str(seconds)] = window.snapshot(now, unavailable)
        missing = [w for w in windows if windows[w]["reason"]]
        status = "SKIP" if missing else "OBSERVATION"
        self.events[status] += 1
        used = self.last if reason is None else None
        return dict(schema=SCHEMA, rules=RULES, parameters=profile(self.limit),
                    run_id=row["run_id"], symbol=symbol, generation=g, series_id=series,
                    connection_id=self.connection if known else None, decision_id=decision_id,
                    decision_seq=row["seq"], received=point(row),
                    cutoff=dict(mono_ns=now, seq_exclusive=row["seq"]),
                    last_confirmation_ns=self.confirmed if known else None,
                    trade_seq=used["seq"] if used else None, a=used["a"] if used else None,
                    last_trade=used.copy() if used else None,
                    units=dict(qty=symbol[:-4], quote="USDT", cvd=symbol[:-4], count="aggTrade"),
                    windows=windows, cvd=exact(self.cvd) if reason is None else None,
                    cvd_start=self.opening.copy() if reason is None else None,
                    cvd_reason=reason, status=status,
                    reasons=[reason or "WARMUP"] if missing else [],
                    explanation=explain(windows, missing, reason, symbol[:-4]))

    def diagnostics(self):
        return dict(generation=self.generation, connection_id=self.connection,
                    reason=self.reason, last_confirmation_ns=self.confirmed,
                    events=dict(self.events), losses=dict(self.losses),
                    peak_queue=self.peak, queued=len(self.windows[30].queue),
                    cvd=exact(self.cvd) if self.reason is None else None)


def explain(windows, missing, reason, unit):
    if missing:
        times = ", ".join(missing)
        if reason:
            return f"Окна {times} с и CVD недоступны. {CAUSES[reason]}"
        return f"Окна {times} с ещё прогреваются. CVD доступен с начала серии."
    if windows["5"]["count"] == 0:
        return "За 5 с при подтверждённой активности канала агрегатов не получено."
    delta = windows["5"]["delta_qty"]
    if delta == "0":
        return "За 5 с объёмы агрессивных покупок и продаж равны."
    sides = "продажи превысили покупки" if delta.startswith("-") else "покупки превысили продажи"
    return f"За 5 с агрессивные {sides} на {delta.lstrip('-')} {unit}."


class Flow:
    def __init__(self, queue_limit=LIMIT):
        self.parameters = profile(queue_limit)
        self.pairs = {}
        self.run_id = None
        self.seq = self.mono = self.decisions = 0

    def step(self, line):
        row = parse(line)
        if row["seq"] != self.seq + 1:
            raise Invalid("seq must start at 1 and advance by one")
        if row["mono_ns"] < self.mono:
            raise Invalid("mono_ns moved backwards")
        if self.run_id is not None and row["run_id"] != self.run_id:
            raise Invalid("run_id changed")
        self.run_id, self.seq, self.mono = row["run_id"], row["seq"], row["mono_ns"]
        symbol = row["symbol"]
        if symbol not in self.pairs:
            self.pairs[symbol] = Series(self.parameters["queue_limit"])
        card = self.pairs[symbol].apply(row)
        self.decisions += card is not None
        return card

    def diagnostics(self):
        return dict(run_id=self.run_id, rows=self.seq, decisions=self.decisions,
                    last_mono_ns=self.mono,
                    symbols={s: pair.diagnostics() for s, pair in self.pairs.items()})
