"""Synthetic BTCUSDT depth messages and virtual receive clocks; no sockets."""
from . import protocol as p

EPOCH = 1_800_000_000_000
ORIGIN = 7_000_000_000


def frame(kind, ms, body=b"", status=None, requested_ms=None):
    return p.Frame(kind, ORIGIN + ms * p.MS, (EPOCH + ms) * p.MS, body, status,
                   None if requested_ms is None else ORIGIN + requested_ms * p.MS)


def diff(ms, first, last, prev, bids=None, asks=None, times=True):
    data = dict(e="depthUpdate", s=p.BTC, U=first, u=last, pu=prev, b=bids or [], a=asks or [])
    if times:
        data.update(E=EPOCH + ms - 37, T=EPOCH + ms - 39, st=1)
    return frame("ws", ms, p.canonical(dict(stream=p.STREAM, data=data)))


def snapshot(ms=180, last=105, *, times=True, request=100):
    obj = dict(lastUpdateId=last,
               bids=[[str(100 - i), q] for i, q in enumerate("321111")],
               asks=[[str(101 + i), q] for i, q in enumerate("121112")])
    if times:
        obj.update(E=EPOCH + ms - 30, T=EPOCH + ms - 31)
    return frame("rest", ms, p.canonical(obj), 200, request)


def synthetic():
    yield frame("start", 0)
    yield diff(100, 102, 105, 101, [["100", "5"]])
    yield diff(120, 109, 110, 105, asks=[["101", "3"]])
    yield diff(160, 111, 112, 110, [["99", "4"]])
    yield snapshot()
    last = 112
    for i in range(1, 241):
        ms = i * 250
        yield frame("tick", ms)
        if i % 4 == 1:
            yield diff(ms + 50, last + 1, last + 2, last, [["100", str(1 + i % 7)]])
            last += 2


def play(rec, info, frames=None):
    info.update(clock_source="virtual", clock_trusted=True, network_source="unavailable (demo)",
                rest_requests=0)
    for event in synthetic() if frames is None else frames:
        rec.offer(event)
        rec.drain()
        if rec.model.first_diff is not None:
            info["rest_requests"] = 1
        if rec.stop_requested:
            break
