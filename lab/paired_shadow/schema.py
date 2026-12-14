"""Closed synthetic profile. Parse JSON strictly before any model sees it."""
from contextlib import contextmanager
import hashlib
import json
import math
from pathlib import Path
import re
import sys

from lab.depth_replay import depth
from scalp_v011 import rules

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
PIN = "f72d64b3b959f3bd14d7407f9b1b3283b8e3e0e3d00db6f87b84335a09008354"
PROTOCOL = (HERE / "protocol.json").read_bytes()
if hashlib.sha256(PROTOCOL).hexdigest() != PIN:
    raise ValueError("unregistered protocol")
H = json.loads(PROTOCOL)
RELEASE = "G4.1a"
VERSION = "1.0.1"  # Validator release, independent of the preregistered H01 protocol.

# Process-local accident guard for the CLI and the duration of each G4 test.
_offline = 0


def _deny(event, args):
    if _offline and event.startswith("socket."):
        raise PermissionError(f"offline {RELEASE}")


sys.addaudithook(_deny)


@contextmanager
def offline():
    global _offline
    _offline += 1
    try:
        yield
    finally:
        _offline -= 1


def require(condition, message):
    if not condition:
        raise ValueError(message)


def pack(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True,
                       allow_nan=False, separators=(",", ":")) + "\n").encode()


def unique(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON key " + key)
        result[key] = value
    return result


def finite(s):
    v = float(s)
    require(math.isfinite(v), "nonfinite number")
    return v


def parse(raw):
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique,
                      parse_constant=finite, parse_float=finite)


def fields(obj, names):
    require(type(obj) is dict and obj.keys() == set(names.split()), "expected " + names)


def ints(obj, names):
    for k in names.split():
        require(type(obj[k]) is int and 0 <= obj[k] < 2**63, "invalid integer " + k)


def numbers(obj, names):
    for k in names.split():
        x = obj[k]
        require(type(x) in (float, int) and abs(x) <= 1e30 and math.isfinite(x),
                "invalid number " + k)


def token(value):
    require(type(value) is str and re.fullmatch(r"[a-zA-Z0-9._:-]{1,80}", value), "bad ID")


def check_depth(d):
    require(type(d) is dict, "depth object")
    op = d.get("op")
    if op in ("tick", "disconnect", "start"):
        return  # Replay validates routing, shape, symbol and generation.
    if op == "snapshot":
        fields(d, "op s g lastUpdateId bids asks")
        ints(d, "lastUpdateId")
        keys = ("bids", "asks")
    else:
        fields(d, "op s g U u pu b a E T")
        require(op == "diff", "unknown depth operation")
        ints(d, "U u pu E T")
        keys = ("b", "a")
    for k in keys:
        require(type(d[k]) is list, "depth side")
        for pair in d[k]:
            require(type(pair) is list and len(pair) == 2 and
                    all(type(x) is str and depth.DECIMAL.fullmatch(x) for x in pair),
                    "expected pair of unsigned decimals")


CLOCK = "lo hi trusted "


def payload(event):
    d, kind = event["data"], event["type"]
    ns, boot = event["mono_ns"], event["boot_id"]
    if kind == "DEPTH":
        require(ns % 1_000_000 == 0, "DEPTH must be ms-aligned")
        check_depth(d)
        require("seq" not in d and "ms" not in d, "local G1 clocks are derived")
        return
    if kind == "READY":
        fields(d, "id boot ns hi")
        ints(d, "ns hi")
        token(d["id"])
        require(d["boot"] == boot and d["ns"] == ns, "READY clock")
        # Both endpoints are UTC milliseconds. Monotonic ns only orders local events.
        require(d["hi"] >= event["utc_ms"], "READY hi < utc_ms (UTC ms)")
        return
    if kind == "SCAN":
        fields(d, CLOCK + "symbol iv bar_close_ms input_ns signal_ns bar_request_lower "
               "f hour running enabled_ms start_revision health_blocks occupied")
        ints(d, "bar_close_ms input_ns signal_ns bar_request_lower")
        for key in ("enabled_ms", "start_revision"):
            if d[key] is not None:
                ints(d, key)
        require(type(d["occupied"]) is list and
                all(x in rules.STRATEGIES for x in d["occupied"]), "occupied strategies")
        require(d["iv"] in ("5m", "15m"), "interval")
        for key, names in (("hour", "p fast slow"),
                           ("f", "p atr fast slow rsi vol buy high low prev_h prev_l")):
            f = d[key]
            fields(f, "ts " + names)
            ints(f, "ts")
            numbers(f, names)
            require(f["p"] >= 1e-30, "positive price")
        require(f["atr"] >= 0 and f["vol"] >= 0 and 0 <= f["rsi"] <= 100
                and 0 <= f["buy"] <= 1, "feature range")
        extra = "running"
    elif kind == "REST":
        fields(d, CLOCK + "symbol request_boot request_ns received_ns confirmation_upper "
               "q fund quarantine health_blocks source")
        ints(d, "request_ns received_ns confirmation_upper")
        require(d["request_boot"] == boot, "REST boot")
        require(d["source"] in ("KNOWN", "UNKNOWN", "GAP"), "source")
        if (q := d["q"]) is not None:
            fields(q, "ts bid ask")
            ints(q, "ts")
            numbers(q, "bid ask")
        if (fund := d["fund"]) is not None:
            fields(fund, "ts next mark rate")
            ints(fund, "ts next")
            numbers(fund, "mark rate")
        extra = "quarantine"
    else:
        raise ValueError("unknown event")
    ints(d, "lo hi")
    require(d["symbol"] in rules.SYMBOLS, "unsupported symbol")
    for key in ("trusted", "health_blocks", extra):
        require(type(d[key]) is bool, "boolean " + key)
    if kind == "SCAN" and d["trusted"]:
        # A request's lower UTC bound cannot follow the decision's upper UTC bound.
        require(d["bar_request_lower"] <= d["hi"], "SCAN bar_request_lower > hi (UTC ms)")


def records(raw):
    require(raw, "empty journal")
    lines = raw.split(b"\n")
    if lines[-1] == b"":
        lines.pop()
    previous = 0
    for i, line in enumerate(lines, 1):
        try:
            event = parse(line)
            fields(event, "run_id seq boot_id mono_ns utc_ms type data")
            ints(event, "seq mono_ns utc_ms")
            token(event["run_id"])
            token(event["boot_id"])
            if i == 1:
                run, boot = event["run_id"], event["boot_id"]
            require((event["run_id"], event["boot_id"]) == (run, boot), "run/boot changed")
            require(event["seq"] == i and event["mono_ns"] >= previous, "seq/mono order")
            require(event["utc_ms"] < 253402300800000, "UTC range")
            previous = event["mono_ns"]
            payload(event)
        except ValueError as exc:
            raise ValueError(f"line {i}: {exc}") from exc
        yield event
