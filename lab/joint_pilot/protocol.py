"""G4.3 closed recording profile. All time arithmetic is integer arithmetic."""
from dataclasses import asdict
from decimal import Decimal
from pathlib import Path
import re
from urllib.parse import urlencode

from lab.depth_capture import protocol as g2

MS, SEC = g2.MS, 1_000_000_000
WINDOW, CUT, GET = g2.WINDOW, 21_500_000_000, 5*SEC
SYMBOL = g2.BTC
VERSION = "G4.3-minute/1.0.3"
ROOT = Path(__file__).parent
ORIGINS = ("SYNTHETIC", "PUBLIC_CAPTURE")
MAX_ROWS = 50_000
MAX_LINE = 2*g2.MIB
PROFILE = dict(version=VERSION, market="USD-M", symbol=SYMBOL, generation=1,
               mode="SHADOW", PAPER="FROZEN_VALIDATION", eligible=False, effect_R=None,
               config=asdict(g2.CONFIG), ws=g2.WS_URL, https="https://"+g2.HOST,
               window_ns=WINDOW, observe_ns=CUT, tick_ns=g2.TICK, timeout_ns=GET,
               close_s=3, peer_grace_ns=SEC, websockets="16.0", error_us=50000, receipt_ns=500*MS,
               limits=dict(body=g2.MESSAGE, total=g2.PAYLOAD, folder=g2.DIRECTORY,
                           queue=g2.QUEUE_COUNT, queued_bytes=g2.QUEUE_BYTES,
                           line=MAX_LINE, rows=MAX_ROWS))
pack = g2.canonical


def version():
    files = [ROOT.parent / path for path in
             ("depth_replay/depth.py", "depth_capture/protocol.py", "depth_capture/live.py")]
    files += sorted(ROOT.glob("*.py"))
    return dict(profile=PROFILE, sources={f.relative_to(ROOT.parent).as_posix():
                                          g2.sha(f.read_bytes()) for f in files})


def require(ok, message="invalid data"):
    if not ok:
        raise ValueError(message)


def integer(x, lower=0):
    return type(x) is int and lower <= x < 2**63


def keys(obj, names):
    require(type(obj) is dict and obj.keys() == set(names.split()), "unexpected fields")


def stamp(mono_ns, utc_ns, state, max_error_us, span_ns):
    require(integer(mono_ns, 1) and integer(utc_ns, 1) and integer(span_ns), "time")
    require((state is None and max_error_us is None) or
            (integer(state, -2**63) and integer(max_error_us, -2**63)), "clock sample")
    ok = state == 0 and 0 <= max_error_us <= 50_000
    ms = utc_ns // MS
    radius = (span_ns + max_error_us * 1000 + MS-1)//MS if ok else None
    return dict(mono_ns=mono_ns, utc_ns=utc_ns, span_ns=span_ns, state=state,
                max_error_us=max_error_us, trusted=ok, lo=ms-radius if ok else None,
                hi=ms+radius if ok else None)


def market_upper(sample):
    """Upper bound for a trusted sample, without credit for clock read duration."""
    # The wall-clock read follows the monotonic start. The remainder of the
    # synchronous sample cannot make a later exchange timestamp observable.
    return sample["utc_ns"]//MS + (sample["max_error_us"]+999)//1000


def recheck(r):
    expected = stamp(*(r[k] for k in ("mono_ns", "utc_ns", "state", "max_error_us", "span_ns")))
    keys(r, "type run_id boot_id raw_seq data " + " ".join(expected))
    require(pack(expected) == pack({k: r[k] for k in expected}), "clock bounds")
    require(type(r["type"]) is str and type(r["data"]) is dict and integer(r["raw_seq"], 1))
    for k in ("run_id", "boot_id"):
        require(isinstance(r[k], str) and re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", r[k]), k)


def jump(a, b):
    if not a["trusted"] or not b["trusted"]:
        return False
    dt = b["mono_ns"] - a["mono_ns"]
    error = (a["max_error_us"]+b["max_error_us"])*1000 + a["span_ns"]+b["span_ns"]
    return abs(b["utc_ns"]-a["utc_ns"]-dt) > error + MS + dt//10000


def plan(sample):
    t = ((sample["utc_ns"]+22*SEC+300*SEC-1)//(300*SEC))*300_000
    w = t-20_000
    slots = {}

    def add(feed, n, due, expires, **extra):
        name = feed + ("_"+extra["interval"] if feed == "klines" else "")
        route = "ticker/bookTicker" if feed == "bookTicker" else feed
        path = "/fapi/v1/" + route + "?" + urlencode(dict(symbol=SYMBOL, **extra))
        rid = name+"."+str(n)
        slots[rid] = dict(rid=rid, name=name, feed=feed, slot=n, due_ns=due,
                          expires_ns=expires, path=path, **extra)

    for name, period in (("bookTicker", 3), ("premiumIndex", 45)):
        for n, due in enumerate(range(0, 60, period)):
            add(name, n, due*SEC, min(WINDOW, (due+period)*SEC))
    for iv, width in (("5m", 300000), ("1h", 3600000)):
        add("klines", 0, 21*SEC, WINDOW, interval=iv, limit=120, endTime=t//width*width-1)
    add("depth", 0, None, WINDOW, limit=1000)
    return dict(T_ms=t, W_ms=w, forecast_ns=sample["mono_ns"]+w*MS-sample["utc_ns"],
                slots=slots, observe_ns=CUT, window_ns=WINDOW)


def decimal(value, signed=False):
    require(type(value) is str and len(value) <= 64 and
            re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", value), "decimal")
    x = Decimal(value)
    require(signed or x >= 0)
    return x


def bars(rows, route):
    width = {"5m": 300000, "1h": 3600000}[route["interval"]]
    require(type(rows) is list and len(rows) == 120)
    for i, row in enumerate(rows):
        require(type(row) is list and len(row) == 12)
        close = route["endTime"] - (119-i)*width
        require(all(integer(row[k]) for k in (0, 6, 8)) and
                row[0] == close+1-width and row[6] == close)
        o, high, low, c, volume, quote, buy, buy_quote, _ = (
            decimal(row[k]) for k in (1, 2, 3, 4, 5, 7, 9, 10, 11))
        require(0 < low <= min(o, c) <= max(o, c) <= high)
        require(buy <= volume and buy_quote <= quote)
    return dict(close=rows[-1][6], bars=len(rows))


def market(obj):
    require(type(obj) is dict and obj.get("symbol", SYMBOL) == obj.get("s", SYMBOL) == SYMBOL)
    require("st" not in obj or (integer(obj["st"]) and obj["st"] == 1))
    require(obj.get("market", "USD-M") == "USD-M" and
            obj.get("contractType", "PERPETUAL") == "PERPETUAL")


def decode(name, body, route):
    """No normalized book or validity claims on the wire. Retain decimal strings."""
    obj = g2.decode(body, wire=True)
    if type(obj) is dict and any(k in obj for k in ("error", "code", "msg")):
        raise g2.Fault("SERVER_DENIAL")
    if name.startswith("klines_"):
        return bars(obj, route)
    market(obj)
    if name in ("diff", "depth"):
        if name == "diff":
            market(obj["data"])
            require(all(integer(obj["data"][k]) for k in ("E", "T")))
        else:
            require(all(type(obj[k]) is list and len(obj[k]) <= 1000 for k in ("bids", "asks")))
        # Only the content projection is used here. G1 gets actual publication time later.
        frame = g2.Frame("ws" if name == "diff" else "rest", 0, 0, body, 200)
        return g2.normalize(frame, 1, 0)
    require(obj["symbol"] == SYMBOL and integer(obj["time"], 1))
    if "lastUpdateId" in obj:
        require(integer(obj["lastUpdateId"], 1))
    if name == "bookTicker":
        require(0 < decimal(obj["bidPrice"]) < decimal(obj["askPrice"]))
        require(decimal(obj["bidQty"]) > 0 and decimal(obj["askQty"]) > 0)
        fields = ("bidPrice", "askPrice", "bidQty", "askQty")
    else:
        require(decimal(obj["markPrice"]) > 0 and decimal(obj["indexPrice"]) > 0)
        decimal(obj["lastFundingRate"], True)
        if "interestRate" in obj:
            decimal(obj["interestRate"], True)
        if "estimatedSettlePrice" in obj:
            decimal(obj["estimatedSettlePrice"])
        require(integer(obj["nextFundingTime"]) and obj["nextFundingTime"] > obj["time"])
        fields = ("markPrice", "indexPrice", "lastFundingRate", "nextFundingTime")
    return dict(time=obj["time"], **{k: obj[k] for k in fields})
