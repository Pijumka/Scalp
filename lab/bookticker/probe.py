"""Independent, read-only USDⓈ-M bookTicker lab. Python 3.12 on Linux."""
import argparse
import asyncio
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
import heapq
import json
import math
import re
import resource
import ssl
import sys
import time

from websockets import __version__ as ws_version
from websockets.asyncio.client import connect
from websockets.exceptions import (
    ConnectionClosed, InvalidProxyStatus, InvalidStatus, WebSocketException,
)

SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT",
           "XRPUSDT", "ADAUSDT", "LINKUSDT", "DOGEUSDT")
STREAMS = {symbol.lower() + "@bookTicker": symbol for symbol in SYMBOLS}
URL = "wss://fstream.binance.com/public/stream?streams=" + "/".join(STREAMS)
SECOND = 1_000_000_000
MS = 1_000_000
CLOCK_WARN = 5 * MS
NUMBER = re.compile(r"[0-9]{1,32}(?:\.[0-9]{1,32})?")
QUANTILES = ("min", "p50", "p95", "p99", "max")


class Distribution:
    """Signed streaming histogram. Exact extrema, nearest-rank percentiles."""
    def __init__(self):
        self.bins = Counter()
        self.n = 0
        self.low = self.high = None

    def add(self, ns):
        self.n += 1
        self.low = ns if self.low is None else min(ns, self.low)
        self.high = ns if self.high is None else max(ns, self.high)
        magnitude = abs(ns)
        unit = 100_000  # 0.1 ms under one second, 1 ms under ten, etc.
        while magnitude >= 10_000 * unit:
            unit *= 10
        key = ((magnitude + unit // 2) // unit) * unit
        self.bins[-key if ns < 0 else key] += 1

    def summary(self):
        if not self.n:
            return dict(n=0, **dict.fromkeys(QUANTILES))
        values = {}
        seen = 0
        for key, count in sorted(self.bins.items()):
            seen += count
            for pct in (50, 95, 99):
                if seen * 100 >= pct * self.n and pct not in values:
                    values[pct] = max(self.low, min(key, self.high)) / MS
        return dict(n=self.n, min=self.low / MS, p50=values[50], p95=values[95],
                    p99=values[99], max=self.high / MS)


@dataclass(frozen=True, slots=True)
class Sample:
    mono: int
    event_ms: int
    age_ns: int
    update_id: int


class Instrument:
    def __init__(self):
        self.received = self.payload = self.valid_bytes = 0
        self.bad = Counter()
        self.age = Distribution()
        self.gaps = Distribution()
        self.first = self.last = None
        self.longest = []
        self.negative = self.outside = self.regression = self.non_increasing = 0

    def observe(self, point, size, bound):
        self.valid_bytes += size
        self.age.add(point.age_ns)
        self.negative += point.age_ns < 0
        if bound is not None:
            self.outside += point.age_ns < -bound
        if self.last is None:
            self.first = point
        else:
            prev = self.last
            gap = point.mono - prev.mono
            self.gaps.add(gap)
            self.regression += point.event_ms < prev.event_ms
            self.non_increasing += point.update_id <= prev.update_id
            # Earlier observation wins a tie. No assumption of contiguous IDs.
            item = (gap, -self.age.n, prev, point)
            if len(self.longest) < 3:
                heapq.heappush(self.longest, item)
            elif item > self.longest[0]:
                heapq.heapreplace(self.longest, item)
        self.last = point

    def summary(self, start, end, bound):
        def stamp(p):
            return dict(E=p.event_ms, u=p.update_id, age_ms=p.age_ns / MS,
                        received_ms=(p.mono - start) / MS)

        duration = (end - start) / SECOND if start is not None else 0
        return dict(received=self.received, valid=self.age.n,
                    received_per_s=self.received / duration if duration else None,
                    valid_per_s=self.age.n / duration if duration else None,
                    invalid=dict(self.bad), payload_bytes=self.payload,
                    valid_bytes=self.valid_bytes, age_ms=self.age.summary(),
                    negative=self.negative, below_bound=self.outside if bound is not None else None,
                    E_backwards=self.regression, u_non_increasing=self.non_increasing,
                    gap_ms=self.gaps.summary(),
                    initial_wait_ms=(self.first.mono - start) / MS if self.first else None,
                    final_silence_ms=(end - self.last.mono) / MS if self.last else None,
                    top_gaps=[dict(gap_ms=gap / MS, delta_E_ms=b.event_ms - a.event_ms,
                                   before=stamp(a), after=stamp(b))
                              for gap, _, a, b in sorted(self.longest, reverse=True)])


def timestamp(value):
    return type(value) is int and 10**12 <= value < 10**13


def invalid_reason(data, symbol):
    if not isinstance(data, dict) or data.get("e") != "bookTicker":
        return "event"
    if data.get("s") != symbol:
        return "symbol"
    if "st" in data and not (data["st"] == "1" or
                             (type(data["st"]) is int and data["st"] == 1)):
        return "not_um"
    if not timestamp(data.get("E")) or ("T" in data and not timestamp(data["T"])):
        return "time"
    if type(data.get("u")) is not int or data["u"] < 0:
        return "update_id"
    fields = [data.get(k) for k in ("b", "B", "a", "A")]
    if not all(isinstance(s, str) and NUMBER.fullmatch(s) for s in fields):
        return "number"
    bid, bid_qty, ask, ask_qty = map(Decimal, fields)
    if not (0 < bid <= ask and bid_qty > 0 and ask_qty > 0):
        return "quote"
    return None


def unique_object(items):
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("duplicate key")
    return result


def reject_constant(_):
    raise ValueError("non-finite")


class ServerError(Exception):
    """Stop on an application error response without echoing its contents."""


class Window:
    def __init__(self, seconds, bound_ms=None):
        self.seconds = seconds
        self.bound = None if bound_ms is None else round(bound_ms * MS)
        self.symbols = {symbol: Instrument() for symbol in SYMBOLS}
        self.frames = self.payload = self.unknown_bytes = 0
        self.unassigned = Counter()
        self.start = self.wall = self.end = None
        self.offset_min = self.offset_max = self.previous_offset = 0
        self.steps = 0
        self.stop = "NOT_CONNECTED"
        self.http = self.close_in = self.close_out = None
        self.ping_ms = None
        self.disconnects = 0

    def begin(self, mono, wall):
        self.start = self.end = mono
        self.wall = wall
        self.deadline = mono + self.seconds * SECOND

    def clock(self, mono, wall):
        # Common wall-clock bias is unknowable from these two clocks alone.
        offset = (wall - self.wall) - (mono - self.start)
        self.offset_min = min(self.offset_min, offset)
        self.offset_max = max(self.offset_max, offset)
        self.steps += abs(offset - self.previous_offset) >= CLOCK_WARN
        self.previous_offset = offset

    def ingest(self, message, mono, wall):
        if not self.start <= mono < self.deadline:
            return
        self.clock(mono, wall)
        size = len(message.encode("utf-8")) if isinstance(message, str) else len(message)
        self.frames += 1
        self.payload += size

        def unknown(code):
            self.unassigned[code] += 1
            self.unknown_bytes += size

        if not isinstance(message, str):
            return unknown("binary")
        try:
            frame = json.loads(message, object_pairs_hook=unique_object, parse_constant=reject_constant)
        except (ValueError, RecursionError):
            return unknown("json")
        if not isinstance(frame, dict):
            return unknown("envelope")
        data = frame.get("data")
        if any(isinstance(obj, dict) and
               (obj.get("e") == "error" or "error" in obj or "code" in obj or "msg" in obj)
               for obj in (frame, data)):
            unknown("server_error")
            raise ServerError
        stream = frame.get("stream")
        if not isinstance(stream, str) or stream not in STREAMS:
            return unknown("stream")
        symbol = STREAMS[stream]
        series = self.symbols[symbol]
        series.received += 1
        series.payload += size
        reason = invalid_reason(data, symbol)
        if reason:
            series.bad[reason] += 1
            return
        point = Sample(mono, data["E"], wall - data["E"] * MS, data["u"])
        series.observe(point, size, self.bound)

    def finish(self, mono, wall):
        self.clock(mono, wall)
        self.end = min(self.deadline, mono)

    def report(self):
        elapsed = (self.end - self.start) / SECOND if self.start is not None else 0
        rows = {s: inst.summary(self.start, self.end, self.bound)
                for s, inst in self.symbols.items()}
        for row in rows.values():
            row["disconnects"] = self.disconnects  # One shared connection.
        valid = sum(r["valid"] for r in rows.values())
        missing = [s for s in SYMBOLS if not rows[s]["valid"]]
        invalid = self.frames - valid
        complete = self.stop == "WINDOW_END" and elapsed == self.seconds
        rate = self.payload / elapsed if elapsed else None
        project = complete and not missing and not invalid
        spread = self.offset_max - self.offset_min
        check = "negative" if self.bound is None else "below_bound"
        clock_warn = spread >= CLOCK_WARN or any(r[check] for r in rows.values())
        return dict(
            schema=1, url=URL, python=sys.version.split()[0], websockets=ws_version,
            started_utc=datetime.fromtimestamp(self.wall / SECOND, timezone.utc).isoformat()
            if self.wall is not None else None,
            requested_s=self.seconds, elapsed_s=elapsed, stop=self.stop,
            complete=complete, http_status=self.http, close_received=self.close_in,
            close_sent=self.close_out, disconnects=self.disconnects,
            last_ping_rtt_ms=self.ping_ms, missing=missing, unassigned=dict(self.unassigned),
            unassigned_bytes=self.unknown_bytes,
            clock=dict(bound_ms=None if self.bound is None else self.bound / MS,
                       offset_change_ms=self.previous_offset / MS, range_ms=spread / MS,
                       steps_ge_5ms=self.steps, warning=clock_warn),
            total=dict(received=self.frames, valid=valid, invalid=invalid,
                       received_per_s=self.frames / elapsed if elapsed else None,
                       valid_per_s=valid / elapsed if elapsed else None,
                       payload_bytes=self.payload, payload_Bps=rate,
                       GB_day=rate * 86400 / 1e9 if project else None,
                       GB_30d=rate * 2592000 / 1e9 if project else None),
            symbols=rows)


class SingleConnect(connect):
    # websockets 16 follows HTTP redirects even for a single await by default.
    def process_redirect(self, exc):
        return exc


def open_feed():
    return SingleConnect(
        URL, ssl=ssl.create_default_context(), compression=None,
        open_timeout=12, close_timeout=3, ping_interval=20, ping_timeout=10,
        max_size=16_384, max_queue=32,
    )


def now():
    return time.monotonic_ns(), time.time_ns()


async def collect(window, dial=open_feed, stamp=now):
    """One handshake, one contiguous half-open window. Never retry."""
    try:
        async with dial() as ws:
            window.begin(*stamp())
            window.stop = "INTERRUPTED"
            timer = asyncio.timeout(window.seconds)
            try:
                async with timer:
                    while True:
                        message = await ws.recv()
                        mono, wall = stamp()
                        if mono >= window.deadline:
                            break  # recv() can return buffered messages without yielding.
                        window.ingest(message, mono, wall)
            except TimeoutError:
                if not timer.expired():
                    raise
            finally:
                window.finish(*stamp())
                if ws.latency:
                    window.ping_ms = ws.latency * 1000
            window.stop = "WINDOW_END"
    except (InvalidStatus, InvalidProxyStatus) as exc:
        window.http = exc.response.status_code
        if window.http in (401, 403, 407, 418, 429, 451):
            window.stop = "ACCESS_DENIED"
        else:
            window.stop = "HTTP_ERROR"
    except ConnectionClosed as exc:
        window.disconnects = 1
        window.close_in = exc.rcvd.code if exc.rcvd else None
        window.close_out = exc.sent.code if exc.sent else None
        if window.close_in == 1008:
            window.stop = "ACCESS_DENIED"
        elif exc.sent and exc.sent.reason == "keepalive ping timeout":
            window.stop = "PING_TIMEOUT"
        else:
            window.stop = "DISCONNECTED"
    except ServerError:
        window.stop = "SERVER_ERROR"
    except TimeoutError:
        window.stop = "TIMEOUT"
    except ssl.SSLError:
        window.stop = "TLS_ERROR"
    except (WebSocketException, OSError):
        window.stop = "TRANSPORT_ERROR"
    if window.start is not None and window.stop in ("TIMEOUT", "TLS_ERROR", "TRANSPORT_ERROR"):
        window.disconnects = 1


def status(report):
    if report["stop"] == "ACCESS_DENIED":
        return 4
    if report["stop"] == "INTERRUPTED":
        return 130
    if report["stop"] != "WINDOW_END":
        return 3
    if (not report["complete"] or report["missing"] or
            report["total"]["invalid"] or report["clock"]["warning"]):
        return 1
    return 0


def fmt(value):
    return "-" if value is None else f"{value:.1f}"


def compact(report):
    """Phone view. Preserve unrounded details, IDs and error counts in JSON."""
    total, clock = report["total"], report["clock"]
    yield f"{report['stop']} {report['elapsed_s']:.3f}/{report['requested_s']}s"
    if report["http_status"]:
        yield f"HTTP {report['http_status']}"
    if report["disconnects"]:
        yield f"WS close in/out {report['close_received']}/{report['close_sent']}"
    if report["stop"] in ("ACCESS_DENIED", "SERVER_ERROR", "HTTP_ERROR"):
        yield "STOP. Check access. Do not retry."
    yield f"RX {total['received']} OK {total['valid']} bad {total['invalid']}"
    yield f"{fmt(total['valid_per_s'])} OK/s {fmt(total['payload_Bps'])} B/s"
    yield f"Payload {total['payload_bytes']} B"
    if total["GB_day"] is None:
        yield "Projection unavailable"
    else:
        yield f"GB 1d {total['GB_day']:.3f} 30d {total['GB_30d']:.2f}"
    yield "Payload only. Excludes overhead."
    usage = report["process"]
    yield f"CPU {usage['cpu_pct']:.1f}% peak {usage['peak_rss_MiB']:.1f} MiB"
    yield f"Ping RTT ms {fmt(report['last_ping_rtt_ms'])}"
    yield f"Clock range {fmt(clock['range_ms'])} ms"
    if clock["warning"]:
        yield "CLOCK WARNING. Check E ages."
    if report["missing"]:
        yield f"No valid events: {len(report['missing'])}/8"
    for reason, count in report["unassigned"].items():
        yield f"Unknown {reason} {count}"
    if report["started_utc"] is None:
        return
    yield "ms: min p50 p95 p99 max"
    yield "Top gaps: gap dE age1>age2, E1>E2"
    for symbol, row in report["symbols"].items():
        yield f"\n{symbol} {row['valid']}/{row['received']} OK"
        yield f"{fmt(row['valid_per_s'])}/s {row['payload_bytes']} B neg {row['negative']}"
        for reason, count in row["invalid"].items():
            yield f"bad {reason} {count}"
        if not row["valid"]:
            yield "NO VALID EVENTS"
            continue
        for label, key in (("age", "age_ms"), ("gap", "gap_ms")):
            yield label + " " + " ".join(fmt(row[key][q]) for q in QUANTILES)
        for i, gap in enumerate(row["top_gaps"], 1):
            a, b = gap["before"], gap["after"]
            yield (f"#{i} {gap['gap_ms']:.2f} dE {gap['delta_E_ms']} "
                   f"{fmt(a['age_ms'])}>{fmt(b['age_ms'])}")
            yield f"   {a['E']}>{b['E']}"


def clock_bound(value):
    bound = float(value)
    if not math.isfinite(bound) or not 0 <= bound <= 60_000:
        raise argparse.ArgumentTypeError("expected 0..60000 ms")
    return bound


def main(args=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, choices=(60, 900), required=True)
    parser.add_argument("--clock-bound-ms", type=clock_bound,
                        help="external clock error bound in ms, no correction")
    parser.add_argument("--json-file", help="also save details to a NEW file")
    options = parser.parse_args(args)
    if options.json_file in ("-", ""):
        parser.error("--json-file requires a file name")
    try:
        target = open(options.json_file, "x", encoding="utf-8") if options.json_file else None
    except OSError as exc:
        parser.error(str(exc))

    window = Window(options.seconds, options.clock_bound_ms)
    start, cpu = time.monotonic_ns(), time.process_time_ns()
    try:
        asyncio.run(collect(window))
    except KeyboardInterrupt:
        window.stop = "INTERRUPTED"
    duration = max(1, time.monotonic_ns() - start)
    used = time.process_time_ns() - cpu
    report = window.report()
    report["process"] = dict(elapsed_s=duration / SECOND, cpu_s=used / SECOND,
                             cpu_pct=100 * used / duration,
                             peak_rss_MiB=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024)
    code = status(report)
    if target:
        try:
            with target:
                json.dump(report, target, indent=2, allow_nan=False)
                target.write("\n")
        except OSError as exc:
            print(f"JSON write failed: {exc}", file=sys.stderr)
            code = code or 5
    for line in compact(report):
        print(line)
    return code


if __name__ == "__main__":
    sys.exit(main())
