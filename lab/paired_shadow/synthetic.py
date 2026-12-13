"""Artificial inputs only. No expected decisions, side or returns on the tape."""
from decimal import Decimal

from .schema import H, pack

START = H["partition"]["holdout_from_utc_ms"]
BTC = "BTCUSDT"
MS = 1_000_000
DAY = 86400000
ENTRY = (99.98, 100.02)
HIGH = (104, 104.02)
LOW = (98, 98.02)


def mono(t):
    return (t - START + DAY) * MS


def event(t, kind, **data):
    return dict(utc_ms=t, mono_ns=mono(t), type=kind, data=data,
                run_id="synthetic", boot_id="lab")


def encode(events, run="synthetic"):
    return b"".join(pack(dict(e, seq=i, run_id=run)) for i, e in enumerate(events, 1))


def book(t=START, b=6, a=4, symbol=BTC, g=1):
    def levels(side, volume):
        return [[str(100 + side * n), str(Decimal(volume) / 5)] for n in range(1, 6)]

    def item(delta, op, **data):
        return event(t + delta, "DEPTH", op=op, s=symbol, g=g, **data)

    return [item(-100, "start", c=f"{symbol}-{g}"),
            item(-90, "snapshot", lastUpdateId=10, bids=levels(-1, b), asks=levels(1, a)),
            item(-80, "diff", U=10, u=11, pu=9, E=t-81, T=t-82, b=[], a=[])]


def scan(t=START, symbol=BTC, down=False, iv="5m"):
    bar = t - 1
    f = dict(ts=bar, p=100, atr=1, fast=98, slow=97, rsi=55, high=99.5, low=95,
             vol=1.5, buy=0.6, prev_l=99, prev_h=99.5)
    if down:
        f.update(fast=102, slow=103, rsi=45, high=105, low=100.5, buy=0.4,
                 prev_l=100.5, prev_h=101)
    hour = dict(ts=t // 3600000 * 3600000 - 1, p=100, fast=99 if down else 101, slow=100)
    return event(t, "SCAN", symbol=symbol, iv=iv, bar_close_ms=bar, f=f, hour=hour,
                 input_ns=mono(t), signal_ns=mono(t), bar_request_lower=t,
                 lo=t, hi=t, trusted=True, running=True, enabled_ms=1, start_revision=1,
                 health_blocks=False, occupied=[])


def ready(t=START, i=1):
    return event(t+10, "READY", id=f"C{i}", boot="lab", ns=mono(t+10), hi=t+10)


def rest(t=START+3000, price=ENTRY, symbol=BTC):
    return event(t, "REST", symbol=symbol, lo=t, hi=t, trusted=True,
                 request_boot="lab", request_ns=mono(t-80), received_ns=mono(t-5),
                 confirmation_upper=t, q=dict(bid=price[0], ask=price[1], ts=t-20) if price else None,
                 fund=dict(ts=t-100, next=START+60*DAY, rate=0, mark=100),
                 quarantine=False, health_blocks=False, source="KNOWN")


def small(short=False):
    data = [(6, 4, HIGH), (4, 6, LOW), (5, 5, HIGH), (7, 3, LOW), (0, 0, HIGH), (6, 4, None)]
    if short:
        data = [(4, 6, (95.98, 96)), (4, 6, (101.98, 102))]
    for i, (b, a, price) in enumerate(data):
        t = START + i * 300000
        if b:
            yield from book(t, b, a, g=i+1)
        else:
            yield event(t-100, "DEPTH", op="disconnect", c=f"{BTC}-{i}")
        yield scan(t, down=short)
        yield ready(t, i+1)
        if price:
            yield rest(t+3000)
            yield rest(t+6000, price)
        else:
            for offset in range(3000, 120000, 3000):
                yield rest(t+offset, None)
            yield rest(t+119999, None)


def blocks():
    # Earlier decision crosses at exactly the split, irrespective of B's skip.
    early = START - 300000
    yield from book(early, 4, 6, "DOGEUSDT")
    yield scan(early, "DOGEUSDT")
    yield ready(early)
    pending = [rest(early+offset, ENTRY, "DOGEUSDT") for offset in range(3000, 300000, 3000)]
    pending.append(rest(START, LOW, "DOGEUSDT"))
    cid = 1
    for day in range(22):
        t = START + day * DAY
        for n, s in enumerate(H["symbols"][:2 + day % 2]):
            cid += 1
            if day != 21:
                pending.extend(book(t, 6 if n == 1 else 4, 5, s, day+1))
            pending.extend([scan(t, s), ready(t, cid), rest(t+3000, ENTRY, s),
                            rest(t+6000, ENTRY, s), rest(t+9000, HIGH if day % 3 == n else LOW, s)])
    yield from sorted(pending, key=lambda e: e["mono_ns"])


def fixtures():
    return {"C1-C6": encode(small(), "controls"), "short": encode(small(True), "short"),
            "blocks": encode(blocks(), "blocks")}
