"""Closed G4.2 synthetic input contract. No transport or wall-clock decisions."""
import math
import re
from pathlib import Path

from lab.paired_shadow import bundle, schema
from lab.paired_shadow.schema import fields, ints, pack, parse, require, token
from scalp_v011 import rules

HERE = Path(__file__).resolve().parent
MS = 1_000_000
MIB = 1024**2
PROFILE = "G4.2-synthetic-v1"
BASE = "06a68843e6962d51acd81b26432305f9b4cb4aae"
PAIRED_PIN = "1474914141934670e5ec37cdfa13d94eb93ae5bbd7ca9d4e8bae11eec47cc5a2"
LIMITS = dict(lines=40000, line_bytes=262144, raw_bytes=24*MIB, queue=64,
              queue_bytes=2*MIB, exports=12000, export_bytes=8*MIB,
              derived_bytes=32*MIB, slots=128, polls=5000, run_bytes=96*MIB)
PERIODS = {"bookTicker": 3000, "premiumIndex": 45000}
BOOK, FUND = PERIODS
CONTRACT = dict(profile=PROFILE, version="1.0.0", origin="SYNTHETIC_ONLY", python="3.12",
                market="Binance USDT-M Futures", empty_export="G1_TICK_AT_END",
                paired="G4.1a", paired_version="1.0.1", paired_sha256=PAIRED_PIN,
                protocol_sha256=schema.PIN, intervals_ms=PERIODS, context="1h",
                candle_limit=120, start_limit_ms=90000, expiry_ms=120000,
                limits=LIMITS, base=BASE, network=False, PAPER="FROZEN_VALIDATION", eligible=False)


def release():
    require(bundle.digest(bundle.version()) == PAIRED_PIN, "unexpected G4.1a version")
    sources = {p.name: bundle.digest(p.read_bytes()) for p in sorted(HERE.glob("*.py"))}
    return dict(contract=CONTRACT, validator="G4.2a-1.0.1", sources=sources)


def envelope(r, seq, previous):
    fields(r, "run_id boot_id raw_seq mono_ns utc_ms lo hi trusted type data")
    ints(r, "raw_seq mono_ns utc_ms lo hi")
    token(r["run_id"])
    token(r["boot_id"])
    require(type(r["trusted"]) is bool and type(r["data"]) is dict and
            type(r["type"]) is str, "envelope types")
    require(r["raw_seq"] == seq and r["mono_ns"] >= previous, "raw_seq or mono order")
    require(0 < r["mono_ns"] and r["utc_ms"] < 253402300800000, "clock range")
    if r["type"] == "ACK":
        require(r["hi"] >= r["utc_ms"], "READY hi < utc_ms")
    if r["trusted"]:
        require(r["lo"] <= r["utc_ms"] <= r["hi"] <= r["lo"] + 1000, "trusted UTC bounds")


def clock(r):
    return {k: r[k] for k in ("lo", "hi", "trusted")}


def stamp(r):
    return dict(clock(r), ms=r["utc_ms"], ns=r["mono_ns"], boot=r["boot_id"])


def subset(values, domain):
    require(type(values) is list and all(x in domain for x in values)
            and len(set(values)) == len(values), "invalid or repeated selection")


def schedule(first):
    d = first["data"]
    require(first["type"] == "PROFILE", "PROFILE first")
    fields(d, "contract symbols intervals end_ns end_ms first_ns")
    require(pack(d["contract"]) == pack(CONTRACT), "profile mismatch")
    ints(d, "end_ns end_ms")
    subset(d["symbols"], rules.SYMBOLS)
    subset(d["intervals"], ("5m", "15m"))
    require(d["symbols"] and d["intervals"], "empty selection")
    require(first["mono_ns"] <= d["end_ns"] and
            first["utc_ms"] <= d["end_ms"] < 253402300800000, "invalid window")
    fields(d["first_ns"], "bookTicker premiumIndex")
    ints(d["first_ns"], "bookTicker premiumIndex")
    polls = {}
    for kind, step in PERIODS.items():
        start = d["first_ns"][kind]
        require(first["mono_ns"] <= start <= d["end_ns"] + step*MS, "poll phase")
        times = range(start, d["end_ns"] + 1, step*MS)
        require(len(times) <= LIMITS["polls"], "poll limit")
        polls[kind] = times
    slots = set()
    for iv in d["intervals"]:
        step = rules.INTERVALS[iv]
        start = ((first["utc_ms"] + step - 1) // step) * step
        for t in range(start, d["end_ms"] + 1, step):
            for s in d["symbols"]:
                slots.add((s, iv, t-1))
                require(len(slots) <= LIMITS["slots"], "slot limit")
    return polls, slots


def route(d):
    feed = d.get("feed")
    extra = {BOOK: "", FUND: "", "depth": " g c limit", "klines": " attempt iv limit"}
    require(type(feed) is str and feed in extra, "request feed")
    fields(d, "rid feed symbols" + extra[feed])
    token(d["rid"])
    if feed in ("klines", "depth"):
        ints(d, "limit")
        require(len(d["symbols"]) == 1, "single-symbol request")
        if feed == "klines":
            token(d["attempt"])
            require(d["limit"] == 120, "candle limit")
        else:
            token(d["c"])
            ints(d, "g")
            require(d["limit"] == 1000 and d["g"] > 0, "depth route")


def number(x):
    # Preserve the JSON int/float distinction in the reference vector.
    if type(x) is str:
        require(re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", x), "decimal text")
        x = float(x)
    require(type(x) in (float, int) and abs(x) <= 1e30 and math.isfinite(x), "finite number")
    return x


def body(text):
    require(type(text) is str, "expected original response text")
    return parse(text.encode("utf-8"))


def diff(d):
    fields(d, "mid c g symbol body")
    token(d["mid"])
    token(d["c"])
    ints(d, "g")
    obj = body(d["body"])
    fields(obj, "stream data")
    data = obj["data"]
    fields(data, "e s U u pu b a E T")
    require(obj["stream"] == d["symbol"].lower()+"@depth" and data["s"] == d["symbol"]
            and data["e"] == "depthUpdate", "foreign depth update")
    row = {k: v for k, v in data.items() if k != "e"}
    row.update(op="diff", g=d["g"])
    schema.check_depth(row)
    return row


def decode(request, text):
    obj = body(text)
    feed, symbols = request["feed"], request["symbols"]
    if feed == "depth":
        fields(obj, "symbol lastUpdateId bids asks")
        require(obj.pop("symbol") == symbols[0], "foreign snapshot")
        row = dict(obj, op="snapshot", s=symbols[0], g=request["g"])
        schema.check_depth(row)
        return row
    if feed == "klines":
        require(type(obj) is list and len(obj) <= 120, "klines response")
        for bar in obj:
            require(type(bar) is list and len(bar) == 12, "kline layout")
            for i, x in enumerate(bar):
                if i in (0, 6, 8):
                    require(type(x) is int and 0 <= x < 2**63, "kline integer")
                else:
                    number(x)
        return obj
    require(type(obj) is list, "expected packet")
    rows = {}
    for item in obj:
        fields(item, "symbol time " + ("bidPrice askPrice" if feed == BOOK else
                                        "markPrice lastFundingRate nextFundingTime"))
        s = item["symbol"]
        require(s in symbols and s not in rows, "foreign or duplicate packet symbol")
        ints(item, "time")
        if feed == BOOK:
            rows[s] = dict(ts=item["time"], bid=number(item["bidPrice"]),
                           ask=number(item["askPrice"]))
        else:
            ints(item, "nextFundingTime")
            rows[s] = dict(ts=item["time"], next=item["nextFundingTime"],
                           mark=number(item["markPrice"]), rate=number(item["lastFundingRate"]))
    return rows
