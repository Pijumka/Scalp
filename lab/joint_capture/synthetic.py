"""Artificial sources only. All times are offsets from T in virtual milliseconds."""
from copy import deepcopy
from heapq import merge

from lab.paired_shadow import synthetic as paired
from lab.paired_shadow.schema import pack
from scalp_v011 import rules

from .profile import CONTRACT, BOOK, FUND, MS

T = 1767225600000
BTC = "BTCUSDT"
ETH = "ETHUSDT"
CASES = tuple(f"J{i}" for i in range(1, 9)) + ("long",)


def ns(t):
    return (86400000+t)*MS


def ev(t, kind, **data):
    return dict(type=kind, utc_ms=T+t, mono_ns=ns(t), trusted=True, lo=T+t, hi=T+t, data=data)


def header(end=6200, symbols=(BTC,), intervals=("5m",), first=80):
    return ev(-1000, "PROFILE", contract=deepcopy(CONTRACT), end_ms=T+end, end_ns=ns(end),
              symbols=list(symbols), intervals=list(intervals),
              first_ns={BOOK: ns(first), FUND: ns(-300)})


def state(t=-900, running=True, enabled=1, health=False, quarantine=()):
    return ev(t, "STATE", running=running, enabled_ms=enabled if running else None,
              health_blocks=health, quarantine=list(quarantine))


def candles(iv, close, extra=True):
    # Same bars as test_causal.candle_data, without importing a test in the recorder.
    step = rules.INTERVALS[iv]
    for i in range(100+int(extra)):
        end = close-(99-i)*step
        p = 90+i/10 if i < 99 else 102 if i == 99 else 50
        volume = 200 if i == 99 else 100
        yield [end-step+1, p, p+.12, p-.12, p, volume/p, end, volume,
               10, .6*volume/p, .6*volume, 0]


def response(t, req, data, status="OK"):
    return ev(t, "REPLY", request=req["data"].copy(), status=status,
              body=pack(data).decode().rstrip() if data is not None else "")


def rest(t, received, feed, rid, symbols, payload, status="OK", **route):
    req = ev(t, "REQUEST", feed=feed, rid=rid, symbols=list(symbols), **route)
    yield req
    yield response(received, req, payload, status)
    if feed == BOOK:
        yield ev(received, "PREPARE", ref=rid)
    yield ev(received, "PUBLISH", ref=rid)


def funding(t=-300, symbols=(BTC,)):
    data = [dict(symbol=s, time=T+t+100, nextFundingTime=T+28800000,
                 markPrice=102, lastFundingRate=0) for s in symbols]
    yield from rest(t, t+100, FUND, f"fund.{t}", symbols, data)


def poll(t=80, symbols=(BTC,), price=(101.98, 102.02), gap=False):
    data = [dict(symbol=s, bidPrice=price[0], askPrice=price[1], time=T+t+50) for s in symbols]
    yield from rest(t, t+70, BOOK, f"book.{t}", symbols,
                    None if gap else data, "GAP" if gap else "OK")


def frame(t, d, c, mid):
    payload = dict(e="depthUpdate", **{k: d[k] for k in ("s", "U", "u", "pu", "E", "T", "b", "a")})
    text = pack(dict(stream=d["s"].lower()+"@depth", data=payload)).decode().rstrip()
    yield ev(t, "FRAME", mid=mid, symbol=d["s"], g=d["g"], c=c, body=text)
    yield ev(t, "PUBLISH", ref=mid)


def depth(t=0, symbol=BTC, g=1, b=6, a=4):
    begin, snapshot, diff = paired.book(T+t, b, a, symbol, g)
    c = begin["data"]["c"]
    yield ev(t-100, "CONNECT", symbol=symbol, g=g, c=c)
    payload = dict(symbol=symbol, **{k: snapshot["data"][k] for k in ("lastUpdateId", "bids", "asks")})
    yield from rest(t-95, t-90, "depth", "snap."+c, [symbol], payload, c=c, g=g, limit=1000)
    yield from frame(t-80, diff["data"], c, "diff."+c)


def imbalance():
    d = dict(s=BTC, g=1, U=12, u=12, pu=11, E=T+90, T=T+89, b=[], a=[["101", "99"]])
    yield from frame(100, d, BTC+"-1", "extra")


def slot(t=0, s=BTC, iv="5m", aid="a", fetch_hour=True, case="J1", start=0):
    bar = T+t-1
    yield ev(t+start, "BEGIN", attempt=aid, symbol=s, iv=iv, bar=bar)
    if fetch_hour:
        hour = (bar+1)//3600000*3600000-1
        yield from rest(t+10, t+40, "klines", aid+".hour", [s],
                        list(candles("1h", hour)), attempt=aid, iv="1h", limit=120)
    yield from rest(t+50, t+80, "klines", aid+".bars", [s],
                    list(candles(iv, bar)), attempt=aid, iv=iv, limit=120)
    yield ev(t+95, "SIGNAL", attempt=aid)
    if case == "J2":
        yield from imbalance()
    yield ev(t+100, "DISPATCH", attempt=aid)
    if case == "J3":
        yield from imbalance()
    yield ev(t+110, "ACK", attempt=aid)


def numbered(items, run="J1"):
    for i, item in enumerate(items, 1):
        yield dict(item, run_id=run, boot_id="lab", raw_seq=i)


def control(case):
    end = 3200 if case == "J6" else 6200
    yield header(end)
    yield state()
    # The source merges already chronological streams lazily; the writer never sorts.
    yield from merge(funding(), depth({"J4": -320, "J5": -319}.get(case, 0)),
                     slot(case=case), poll(price=(102.90, 102.91)), key=lambda r: r["mono_ns"])
    yield from poll(3080, price=(101.90, 102.10) if case == "J7" else (101.98, 102.02),
                    gap=case == "J8")
    if case != "J6":
        yield from poll(6080, price=(101.98, 102.02) if case == "J7" else (104, 104.02))
    yield ev(end, "END", reason="WINDOW_END")


def long_stream():
    end = 3606200
    symbols = [BTC, ETH]
    yield header(end, symbols, ["5m", "15m"])
    yield state()

    def scan_source():
        for i in range(13):
            t = i*300000
            sources = []
            for s in symbols:
                sources.append(depth(t, s, i+1))
                for iv in (("5m", "15m") if i % 3 == 0 else ("5m",)):
                    # Both intervals request their own hour at the boundary.
                    sources.append(slot(t, s, iv, f"{s}.{iv}.{i}", i % 12 == 0))
            yield from merge(*sources, key=lambda x: x["mono_ns"])

    def premiums():
        for t in range(-300, end, 45000):
            yield from funding(t, symbols)

    def prices():
        for t in range(80, end, 3000):
            yield from poll(t, symbols, (104, 104.02) if t % 300000 == 6080 else (101.98, 102.02))

    yield from merge(scan_source(), premiums(), prices(), key=lambda r: r["mono_ns"])
    yield ev(end, "END", reason="WINDOW_END")


def journal(case="J1"):
    if case not in CASES:
        raise ValueError("unknown synthetic case")
    return numbered(long_stream() if case == "long" else control(case), case)
