"""Bounded depth capture. Only capture with explicit opt-in can load the client."""
import argparse
import asyncio
import json
import resource
import sys
import time

from . import protocol as p
from .recording import Recording
from .verify import verify


def execute(path, mode):
    start, cpu = time.monotonic_ns(), time.process_time_ns()
    rec = Recording(path, mode)
    info = dict(interface=None, rx_bytes=None, tx_bytes=None, clock_trusted=False,
                clock_source=None, network_source=None, rest_requests=0)
    try:
        if mode == "demo":
            from .demo import play
            play(rec, info)
        elif mode == "capture":
            from .live import capture
            asyncio.run(capture(rec, info))
        else:
            raise ValueError("unknown mode")
    except KeyboardInterrupt:
        rec.abort("INTERRUPTED")
    except ImportError:
        rec.abort("DEPENDENCY_ERROR")
    except Exception:
        rec.abort("INTERNAL_ERROR")
    end = time.monotonic_ns()
    used = time.process_time_ns() - cpu
    stop = info.pop("stop_ns", None)
    if mode == "capture":
        info["preparation_ms"] = ((rec.origin if rec.origin is not None else end) - start) / p.MS
        info["shutdown_ms"] = (end - stop) / p.MS if stop is not None else None
        info["actual_open_ms"] = (stop - rec.origin) / p.MS if stop is not None else None
    else:
        info.update(preparation_ms=None, shutdown_ms=None, actual_open_ms=None)
    info.update(process_ms=(end - start) / p.MS, cpu_ms=used / p.MS,
                cpu_pct=100 * used / max(1, end - start),
                peak_rss_KiB=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    rec.finish(info)
    return verify(path)


def compact(meta):
    check = meta["verification"]
    yield ("OK " if meta["success"] else "FAIL ") + str(meta.get("reason", "INVALID"))
    yield f"Window {int(check['window_complete'])} Data {int(check['data_usable'])} Replay {int(check['replay_match'])}"
    if check["field"]:
        yield f"seq {check['first_seq']} {check['field']}"
    if not check["replay_match"]:
        return
    stats, info, counts = meta["stats"], meta["measurements"], meta["counters"]
    yield f"{meta['mode']} {stats['duration_ms'] / 1000:.3f}s  events {stats['events']}"
    yield f"diff {stats['diffs']} bad {counts['malformed']} local drop {counts['not_committed']}"
    yield f"Sync {stats['first_sync_ms']} ms {stats['synced_fraction']:.1%}"
    yield f"Max gap {stats['max_diff_gap_ms']} ms"
    age = stats["age_E_ms"]
    yield f"Mean E age {age['mean']:.2f} ms" if age else "E age n/a"
    sizes = stats["payload_bytes"]
    yield f"B WS {sizes['ws']} REST {sizes['rest']}"
    if info.get("rx_bytes") is None:
        yield "RX/TX n/a"
    else:
        yield f"RX/TX {info['interface']} {info['rx_bytes']}/{info['tx_bytes']}"
    if "cpu_pct" in info:
        yield f"CPU {info['cpu_pct']:.1f}% peak {info['peak_rss_KiB']} KiB"
    if info.get("preparation_ms") is not None:
        yield f"Prep {info['preparation_ms']:.1f} ms"
    if info.get("shutdown_ms") is not None:
        yield f"Close {info['shutdown_ms']:.1f} ms"
    yield f"Disk {meta['disk_bytes']} B"


def main(args=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="mode", required=True)
    for mode in ("demo", "verify", "capture"):
        command = commands.add_parser(mode, allow_abbrev=False)
        command.add_argument("--json", action="store_true", help="detailed machine-readable output")
        command.add_argument("--run" if mode == "verify" else "--out", required=True)
        if mode == "capture":
            command.add_argument("--allow-public-network", action="store_true", required=True)
            command.add_argument("--seconds", choices=["60"], required=True)
    opts = parser.parse_args(args)
    try:
        meta = verify(opts.run) if opts.mode == "verify" else execute(opts.out, opts.mode)
    except FileExistsError:
        print("Output already exists. Stopped before connection.", file=sys.stderr)
        return 2
    except OSError as exc:
        print(f"Storage error: {exc}", file=sys.stderr)
        return 1
    if opts.json:
        print(json.dumps(meta, sort_keys=True, indent=2, allow_nan=False))
    else:
        print("\n".join(compact(meta)))
    return 0 if meta["success"] else 1


if __name__ == "__main__":
    sys.exit(main())
