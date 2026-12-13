"""Deterministic G1 depth replay. The only clock is the input's ms field."""
from dataclasses import dataclass, fields
import re

SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT",
           "XRPUSDT", "ADAUSDT", "LINKUSDT", "DOGEUSDT")
BASE = {"seq", "ms", "op"}
TARGET = BASE | {"s", "g"}
DIFF_KEYS = TARGET | {"U", "u", "pu", "b", "a", "E", "T"}
SNAPSHOT_KEYS = TARGET | {"lastUpdateId", "bids", "asks"}
DECIMAL = re.compile(r"[0-9]+(?:\.[0-9]+)?")


class RecordError(ValueError):
    """The recording cannot be routed or ordered. Abort this replay."""


class BookError(Exception):
    """The addressed generation is unusable, but replay may continue."""


def integer(value, minimum=0):
    return type(value) is int and value >= minimum


@dataclass(frozen=True)
class Config:
    levels: int
    buffer_limit: int = 3
    book_limit: int = 5
    sync_timeout_ms: int = 1000
    stale_ms: int = 500
    max_decimal_chars: int = 64

    def __post_init__(self):
        for field in fields(self):
            if not integer(getattr(self, field.name), 1):
                raise ValueError(f"{field.name} must be a positive integer")
        if self.levels > self.book_limit:
            raise ValueError("levels exceeds book_limit")
        if self.max_decimal_chars > 256:
            raise ValueError("max_decimal_chars cannot exceed 256")


def units(text, places):
    """An integer at scale 10**places. Check length before numeric conversion."""
    if (not isinstance(text, str) or len(text) > places
            or not DECIMAL.fullmatch(text)):
        raise BookError("BAD_DATA")
    whole, _, fraction = text.partition(".")
    return int(whole + fraction.ljust(places, "0"))


def exact(value, places):
    digits = str(value).zfill(places + 1)
    return (digits[:-places] + "." + digits[-places:]).rstrip("0").rstrip(".")


def ratio(num, den):
    """Positive denominator. Round the exact quotient once, ties to even."""
    q, remainder = divmod(abs(num) * 100_000_000, den)
    if 2 * remainder > den or (2 * remainder == den and q % 2):
        q += 1
    sign = "-" if num < 0 and q else ""
    return f"{sign}{q // 100_000_000}.{q % 100_000_000:08d}"


def features(bids, asks, cfg):
    buy = sorted(bids, reverse=True)[:cfg.levels]
    sell = sorted(asks)[:cfg.levels]
    bid, ask = buy[0], sell[0]
    b = sum(bids[p] for p in buy)
    a = sum(asks[p] for p in sell)
    amounts = dict(bid=bid, ask=ask, spread=ask - bid, B=b, A=a)
    result = {key: exact(value, cfg.max_decimal_chars) for key, value in amounts.items()}
    result["spread_bps"] = ratio(20_000 * (ask - bid), ask + bid)
    result["imbalance"] = ratio(b - a, b + a)
    return result


def side(rows, cfg, *, snapshot):
    if not isinstance(rows, list):
        raise BookError("BAD_DATA")
    parsed = {}
    for pair in rows:
        if not isinstance(pair, list) or len(pair) != 2:
            raise BookError("BAD_DATA")
        price, size = (units(x, cfg.max_decimal_chars) for x in pair)
        if price == 0 or price in parsed or (snapshot and size == 0):
            raise BookError("BAD_DATA")
        parsed[price] = size
    return parsed


@dataclass(frozen=True)
class Diff:
    ms: int
    first: int
    last: int
    previous: int
    bids: dict
    asks: dict

    @classmethod
    def parse(cls, row, cfg):
        first, last, prev = row.get("U"), row.get("u"), row.get("pu")
        if (row.keys() - DIFF_KEYS or not integer(first, 1)
                or not integer(last, 1) or first > last or not integer(prev)
                or any(k in row and not integer(row[k]) for k in ("E", "T"))):
            raise BookError("BAD_DATA")
        return cls(row["ms"], first, last, prev,
                   side(row.get("b"), cfg, snapshot=False),
                   side(row.get("a"), cfg, snapshot=False))


def updated(original, changes, boundary, *, bid):
    candidate = original.copy()
    for price, size in changes.items():
        if (price < boundary if bid else price > boundary):
            continue
        if size:
            candidate[price] = size
        else:
            candidate.pop(price, None)
    return candidate


class Book:
    """One generation. Nothing escapes the book until Replay.step returns."""
    def __init__(self, start, cfg):
        self.cfg = cfg
        self.g = start["g"]
        self.connection = start["c"]
        self.started = start["ms"]
        self.status = "BUFFERING"
        self.reason = None
        self.queue = []
        self.bids, self.asks = {}, {}
        self.snapshot_id = self.bid_floor = self.ask_ceiling = None
        self.u = self.last_diff_ms = self.available_seq = None
        self.diagnostics = None
        self.published = None

    def invalidate(self, reason):
        if self.status == "INVALID":
            return
        self.status, self.reason = "INVALID", reason
        self.queue = []
        self.bids, self.asks = {}, {}
        self.published = self.u = self.last_diff_ms = self.available_seq = None

    def expire(self, ms):
        if self.status in ("BUFFERING", "WAIT_BRIDGE"):
            if ms - self.started >= self.cfg.sync_timeout_ms:
                self.invalidate("SYNC_TIMEOUT")
        elif self.status == "SYNCED" and ms - self.last_diff_ms >= self.cfg.stale_ms:
            self.invalidate("STALE")

    def check(self, bids, asks):
        if max(len(bids), len(asks)) > self.cfg.book_limit:
            raise BookError("BOOK_LIMIT")
        if min(len(bids), len(asks)) < self.cfg.levels:
            raise BookError("INSUFFICIENT_DEPTH")
        if max(bids) >= min(asks):
            raise BookError("CROSSED")

    def apply(self, diff):
        if self.u is None:
            if diff.last < self.snapshot_id:
                return False
            if diff.first > self.snapshot_id:
                raise BookError("BRIDGE_MISSED")
        elif diff.last <= self.u:
            raise BookError("NON_ADVANCING")
        elif diff.previous != self.u:
            raise BookError("PU_GAP")

        bids = updated(self.bids, diff.bids, self.bid_floor, bid=True)
        asks = updated(self.asks, diff.asks, self.ask_ceiling, bid=False)
        self.check(bids, asks)
        self.bids, self.asks = bids, asks
        self.u, self.last_diff_ms = diff.last, diff.ms
        return True

    def restore(self, row):
        if self.snapshot_id is not None:
            raise BookError("EXTRA_SNAPSHOT")
        if row.keys() - SNAPSHOT_KEYS or not integer(row.get("lastUpdateId"), 1):
            raise BookError("BAD_DATA")
        bids = side(row.get("bids"), self.cfg, snapshot=True)
        asks = side(row.get("asks"), self.cfg, snapshot=True)
        self.check(bids, asks)
        self.bids, self.asks = bids, asks
        self.bid_floor, self.ask_ceiling = min(bids), max(asks)
        self.snapshot_id = row["lastUpdateId"]
        self.status = "WAIT_BRIDGE"
        for diff in self.queue:
            self.apply(diff)
        self.queue = []

    def accept(self, row):
        if self.status == "INVALID":
            return "IGNORED_INVALID"
        try:
            if row["op"] == "snapshot":
                self.restore(row)
                if self.u is None:
                    return "WAIT_BRIDGE"
            else:
                diff = Diff.parse(row, self.cfg)
                tags = {k: row[k] for k in ("E", "T") if k in row}
                self.diagnostics = dict(seq=row["seq"], **tags) if tags else None
                if self.status == "BUFFERING":
                    if len(self.queue) >= self.cfg.buffer_limit:
                        raise BookError("BUFFER_LIMIT")
                    self.queue.append(diff)
                    return "BUFFERED"
                if not self.apply(diff):
                    return "DISCARDED_BEFORE_BRIDGE"

            # Only the last applied diff determines freshness after a full drain.
            self.status = "SYNCED"
            self.expire(row["ms"])
            if self.status == "INVALID":
                return "INVALID"
            self.published = features(self.bids, self.asks, self.cfg)
            self.available_seq = row["seq"]
            return "APPLIED"
        except BookError as exc:
            self.invalidate(str(exc))
            return "INVALID"

    def view(self):
        result = dict(g=self.g, status=self.status, reason=self.reason,
                      u=self.u, available_seq=self.available_seq,
                      last_diff_ms=self.last_diff_ms,
                      features=self.published.copy() if self.published else None)
        if self.diagnostics:
            result["diagnostics"] = self.diagnostics.copy()
        return result


class Replay:
    def __init__(self, config):
        self.cfg = config
        self.seq = self.ms = 0
        self.books = {}
        self.closed = set()

    def validate(self, row):
        if not isinstance(row, dict):
            raise RecordError("expected an event object")
        if not integer(row.get("seq"), 1) or row["seq"] <= self.seq:
            raise RecordError("seq must be a strictly increasing positive integer")
        if not integer(row.get("ms")) or row["ms"] < self.ms:
            raise RecordError("ms must be a nondecreasing nonnegative integer")
        op = row.get("op")
        if op not in ("tick", "disconnect", "start", "diff", "snapshot"):
            raise RecordError("unknown or missing op")
        if op in ("disconnect", "start"):
            if not isinstance(row.get("c"), str) or not row["c"].strip():
                raise RecordError("expected a nonempty connection ID c")
        if op in ("tick", "disconnect"):
            allowed = BASE if op == "tick" else BASE | {"c"}
            if row.keys() != allowed:
                raise RecordError(f"unexpected fields for {op}")
            return
        if row.get("s") not in SYMBOLS or not integer(row.get("g"), 1):
            raise RecordError("unknown symbol s or invalid generation g")
        current = self.books.get(row["s"])
        if op == "start":
            if row.keys() != TARGET | {"c"}:
                raise RecordError("unexpected fields for start")
            if (not current or row["g"] > current.g) and row["c"] in self.closed:
                raise RecordError("start cannot reuse a disconnected connection ID")
        elif current is None or row["g"] > current.g:
            raise RecordError("missing start for this generation")

    def dispatch(self, row):
        op = row["op"]
        if op == "tick":
            return "TICK"
        if op == "disconnect":
            self.closed.add(row["c"])
            for book in self.books.values():
                if book.connection == row["c"]:
                    book.invalidate("DISCONNECT")
            return "DISCONNECT"
        s, g = row["s"], row["g"]
        book = self.books.get(s)
        if book and g < book.g:
            return "IGNORED_OLD"
        if op == "start":
            if book and g == book.g:
                return "IGNORED_REPEAT"
            self.books[s] = Book(row, self.cfg)
            return "STARTED"
        return book.accept(row)

    def step(self, row):
        self.validate(row)
        self.seq, self.ms = row["seq"], row["ms"]
        for book in self.books.values():
            book.expire(self.ms)
        action = self.dispatch(row)
        return dict(seq=self.seq, ms=self.ms, op=row["op"], action=action,
                    books={s: book.view() for s, book in self.books.items()})


def replay(events, config):
    """Stream snapshots of the public state, starting empty on every call."""
    engine = Replay(config)
    for row in events:
        yield engine.step(row)
