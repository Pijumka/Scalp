"""G2 journal format, one wire adapter and a fresh G1 state machine per pass."""
from base64 import b64encode
from dataclasses import asdict, dataclass
import hashlib
import json
from pathlib import Path

from lab.depth_replay.depth import Config, Replay

BTC = "BTCUSDT"
STREAM = "btcusdt@depth"
WS_URL = "wss://fstream.binance.com/public/stream?streams=" + STREAM
HOST = "fapi.binance.com"
PATH = "/fapi/v1/depth?symbol=BTCUSDT&limit=1000"
CONFIG = Config(levels=5, buffer_limit=64, book_limit=4096, sync_timeout_ms=8000,
                stale_ms=2000, max_decimal_chars=64)
MS = 1_000_000
WINDOW = 60_000 * MS
TICK = 250 * MS
MIB = 1 << 20
MESSAGE = MIB
PAYLOAD = 16 * MIB
DIRECTORY = 64 * MIB
RESERVE = 64 * 1024
QUEUE_COUNT = 128
QUEUE_BYTES = 4 * MIB
FORMAT = "scalp-depth-g2/1"


def profile():
    return dict(config=asdict(CONFIG), ws=WS_URL, rest="https://" + HOST + PATH,
                window_ns=WINDOW, tick_ns=TICK, open_s=5, rest_s=5, close_s=3,
                message_bytes=MESSAGE, total_bytes=PAYLOAD, directory_bytes=DIRECTORY,
                reserve_bytes=RESERVE, queue_count=QUEUE_COUNT, queue_bytes=QUEUE_BYTES,
                websockets="16.0", scale=CONFIG.max_decimal_chars)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def sources():
    lab = Path(__file__).resolve().parents[1]
    files = [lab / "depth_replay/depth.py"]
    files += [lab / "depth_capture" / name for name in (
        "__main__.py", "protocol.py", "recording.py", "verify.py", "demo.py", "live.py")]
    return {f.relative_to(lab).as_posix(): sha(f.read_bytes()) for f in files}


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode() + b"\n"


def _unique(items):
    obj = dict(items)
    if len(obj) != len(items):
        raise ValueError("duplicate key")
    return obj


def _reject(_):
    raise ValueError("invalid numeric token")


def decode(data, *, wire=False):
    # The wire adapter never accepts a floating point token as a price or size.
    return json.loads(data.decode("utf-8"), object_pairs_hook=_unique,
                      parse_constant=_reject, parse_float=_reject if wire else float)


@dataclass(frozen=True, slots=True)
class Frame:
    kind: str
    mono_ns: int
    utc_ns: int
    body: bytes = b""
    http: int | None = None
    requested_ns: int | None = None

    def record(self, run_id, seq):
        return dict(run_id=run_id, c="A", g=1, seq=seq, kind=self.kind,
                    mono_ns=self.mono_ns, utc_ns=self.utc_ns, http=self.http,
                    requested_ns=self.requested_ns, body=b64encode(self.body).decode("ascii"))


class Fault(Exception):
    """Stop code safe to store and display. Never include remote response text."""


def normalize(frame, seq, origin):
    """Allowlist the G1 fields. G1 validates all levels, integer IDs and continuity."""
    base = dict(seq=seq, ms=(frame.mono_ns - origin) // MS)
    if frame.kind == "tick":
        return dict(base, op="tick")
    if frame.kind == "disconnect":
        return dict(base, op="disconnect", c="A")
    base.update(s=BTC, g=1)
    if frame.kind == "start":
        return dict(base, op="start", c="A")
    if frame.kind == "rest" and frame.http != 200:
        raise Fault(f"HTTP_{frame.http}")
    try:
        obj = decode(frame.body, wire=True)
    except (ValueError, RecursionError):
        raise Fault("BAD_JSON") from None
    if not isinstance(obj, dict):
        raise Fault("BAD_ENVELOPE")
    if any(key in obj for key in ("code", "msg", "error")):
        raise Fault("SERVER_ERROR")
    if frame.kind == "ws":
        data = obj.get("data")
        if obj.get("stream") != STREAM or not isinstance(data, dict):
            raise Fault("BAD_ENVELOPE")
        if data.get("e") != "depthUpdate":
            raise Fault("BAD_EVENT")
        if data.get("s") != BTC or ("st" in data and
                                  (type(data["st"]) is not int or data["st"] != 1)):
            raise Fault("BAD_SYMBOL")
        base["op"] = "diff"
        keys = ("U", "u", "pu", "b", "a", "E", "T")
    elif frame.kind == "rest":
        data = obj
        if data.get("s", BTC) != BTC or data.get("symbol", BTC) != BTC:
            raise Fault("BAD_SYMBOL")
        base["op"] = "snapshot"
        keys = ("lastUpdateId", "bids", "asks")
    else:
        raise Fault("BAD_KIND")
    # Retain REST metadata only in the raw bytes. Fail closed on bad timestamps.
    for key in ("E", "T"):
        if key in data and (type(data[key]) is not int or not 0 <= data[key] < 10**16):
            raise Fault("BAD_TIME")
    return base | {key: data[key] for key in keys if key in data}


def book_hash(book):
    # Prices and quantities are G1's integer units (10^-64), not rounded features.
    full = dict(scale=CONFIG.max_decimal_chars, bid_floor=book.bid_floor,
                ask_ceiling=book.ask_ceiling, bids=sorted(book.bids.items(), reverse=True),
                asks=sorted(book.asks.items()))
    return sha(canonical(full))


class Model:
    def __init__(self):
        self.engine = Replay(CONFIG)
        self.start = self.last = self.first_diff = self.prev_diff = None
        self.first_sync = self.sync_end = None
        self.snapshot = self.followup = self.synced = self.complete = False
        self.error = None
        self.count = self.max_gap = self.ticks = self.diffs = 0
        self.payload = {"ws": 0, "rest": 0}
        self.min_offset = self.max_offset = 0
        self.age_min = self.age_max = None
        self.ages = self.age_sum = self.negative = 0
        self.digest = None

    def step(self, frame):
        if self.start is None:
            self.start = frame
        self.last = frame
        self.count += 1
        if frame.kind in self.payload:
            self.payload[frame.kind] += len(frame.body)
        self.ticks += frame.kind == "tick"
        offset = (frame.utc_ns - self.start.utc_ns) - (frame.mono_ns - self.start.mono_ns)
        self.min_offset = min(self.min_offset, offset)
        self.max_offset = max(self.max_offset, offset)
        self.complete = frame.kind == "tick" and frame.mono_ns == self.start.mono_ns + WINDOW
        public = None
        try:
            event = normalize(frame, self.count, self.start.mono_ns)
            if frame.kind == "rest":
                if self.first_diff is None or self.snapshot:
                    raise Fault("REST_ORDER")
                if not self.first_diff <= frame.requested_ns <= frame.mono_ns:
                    raise Fault("REST_ORDER")
                if frame.mono_ns - frame.requested_ns >= 5000 * MS:
                    raise Fault("REST_TIMEOUT")
            public = self.engine.step(event)
            view = public["books"][BTC]
            if view["status"] == "INVALID":
                raise Fault(view["reason"])
            if frame.kind == "rest":
                self.snapshot = True
            if frame.kind == "ws":
                self.observe_diff(frame, event)
            self.synced = view["status"] == "SYNCED"
            if self.synced and public["action"] == "APPLIED":
                if self.first_sync is None:
                    self.first_sync = frame.mono_ns
                elif frame.kind == "ws":
                    self.followup = True
                self.digest = book_hash(self.engine.books[BTC])
        except Fault as exc:
            self.error = str(exc)
            self.synced = False
            self.sync_end = frame.mono_ns
        return dict(seq=self.count, g1=public, book_sha256=self.digest if self.synced else None,
                    error=self.error)

    def observe_diff(self, frame, event):
        self.diffs += 1
        if self.prev_diff is not None:
            self.max_gap = max(self.max_gap, frame.mono_ns - self.prev_diff)
        else:
            self.first_diff = frame.mono_ns
        self.prev_diff = frame.mono_ns
        if "E" in event:
            age = frame.utc_ns - event["E"] * MS
            self.age_min = age if not self.ages else min(age, self.age_min)
            self.age_max = age if not self.ages else max(age, self.age_max)
            self.ages += 1
            self.age_sum += age
            self.negative += age < 0

    def summary(self, trusted):
        elapsed = self.last.mono_ns - self.start.mono_ns if self.start else 0
        active = 0
        first_ms = None
        if self.first_sync is not None:
            first_ms = (self.first_sync - self.start.mono_ns) / MS
            active = (self.sync_end if self.sync_end is not None else self.last.mono_ns) - self.first_sync
        drift = self.max_offset - self.min_offset
        age = None
        if trusted and drift < 5 * MS and self.ages:
            age = dict(n=self.ages, min=self.age_min / MS, max=self.age_max / MS,
                       mean=self.age_sum / self.ages / MS, negative=self.negative)
        return dict(events=self.count, diffs=self.diffs, ticks=self.ticks,
                    start_ns=self.start.mono_ns if self.start else None,
                    end_ns=self.last.mono_ns if self.last else None,
                    duration_ms=elapsed / MS, first_sync_ms=first_ms,
                    synced_fraction=active / elapsed if elapsed else 0,
                    max_diff_gap_ms=self.max_gap / MS if self.diffs > 1 else None,
                    age_E_ms=age, clock_range_ms=drift / MS, payload_bytes=self.payload.copy(),
                    window_complete=self.complete, snapshot=self.snapshot, followup=self.followup,
                    end_synced=self.synced, error=self.error)
