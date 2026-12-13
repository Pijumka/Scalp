"""Read-only, offline verification. Do not rely on the saved success decision."""
from base64 import b64decode
from collections import Counter
import hashlib
from pathlib import Path
import re

from . import protocol as p


class Mismatch(Exception):
    def __init__(self, field, seq=None):
        self.field, self.seq = field, seq


def require(condition, field, seq=None):
    if not condition:
        raise Mismatch(field, seq)


def compare(expected, actual, field, seq=None):
    require(type(expected) is type(actual), field, seq)
    if isinstance(expected, dict):
        for key in expected:
            require(key in actual, field + "." + key, seq)
            compare(expected[key], actual[key], field + "." + key, seq)
        require(len(expected) == len(actual), field + ".keys", seq)
    else:
        require(expected == actual, field, seq)


def parse(line, name, seq=None):
    try:
        value = p.decode(line)
        require(isinstance(value, dict) and p.canonical(value) == line, name + ".encoding", seq)
        return value
    except (ValueError, RecursionError, OverflowError):
        raise Mismatch(name + ".json", seq) from None


def checked_file(path, limit):
    require(not path.is_symlink() and path.is_file(), path.name)
    require(path.stat().st_size <= limit, path.name + ".size")
    return path


def unpack(row, run_id, seq, model):
    for key in ("mono_ns", "utc_ns"):
        require(type(row.get(key)) is int and 0 <= row[key] < 2**63, key, seq)
    mono = row["mono_ns"]
    kind = row.get("kind")
    if seq == 1:
        require(kind == "start", "kind", seq)
    else:
        require(kind in ("tick", "ws", "rest", "disconnect"), "kind", seq)
        require(not model.error and not model.complete, "after_stop", seq)
        require(mono >= model.last.mono_ns, "mono_ns.order", seq)
        elapsed = mono - model.start.mono_ns
        require(elapsed < p.WINDOW or (elapsed == p.WINDOW and kind == "tick"),
                "window", seq)
    encoded = row.get("body")
    require(isinstance(encoded, str), "body", seq)
    try:
        body = b64decode(encoded, validate=True)
    except ValueError:
        raise Mismatch("body.base64", seq) from None
    require(len(body) <= p.MESSAGE and sum(model.payload.values()) + len(body) <= p.PAYLOAD,
            "body.limit", seq)
    require(kind in ("ws", "rest") or not body, "unexpected_body", seq)
    http = requested = None
    if kind == "rest":
        http, requested = row.get("http"), row.get("requested_ns")
        require(type(http) is int and 100 <= http <= 599, "http", seq)
        require(type(requested) is int, "requested_ns", seq)
    frame = p.Frame(kind, mono, row["utc_ns"], body, http, requested)
    compare(frame.record(run_id, seq), row, "journal", seq)
    return frame


def audit_files(path, meta):
    require(meta["format"] == p.FORMAT, "format")
    require(meta["mode"] in ("demo", "capture"), "mode")
    require(re.fullmatch(r"[a-f0-9]{32}", meta["run_id"]), "run_id")
    compare(p.profile(), meta["profile"], "profile")
    compare(p.sources(), meta["modules"], "modules")
    journal = checked_file(path / "journal.jsonl", p.DIRECTORY)
    results = checked_file(path / "results.jsonl", p.DIRECTORY)
    require(journal.stat().st_size + results.stat().st_size <= p.DIRECTORY - p.RESERVE,
            "disk_limit")
    engine = p.Model()
    observed = Counter()
    raw_hash, result_hash = hashlib.sha256(), hashlib.sha256()
    with journal.open("rb") as src, results.open("rb") as dst:
        while True:
            seq = engine.count + 1
            line = src.readline(2 * p.MIB + 1)
            saved = dst.readline(p.RESERVE + 1)
            if not line and not saved:
                break
            require(line and len(line) <= 2 * p.MIB, "journal.line", seq)
            require(saved and len(saved) <= p.RESERVE, "results.line", seq)
            row = parse(line, "journal", seq)
            digest = row.pop("sha256", None)
            frame = unpack(row, meta["run_id"], seq, engine)
            observed[frame.kind] += 1
            expected = engine.step(frame)
            # Compare semantic fields before the raw hash, to localize deep changes.
            compare(expected, parse(saved, "results", seq), "results", seq)
            require(digest == p.sha(p.canonical(row)), "journal.sha256", seq)
            raw_hash.update(line)
            result_hash.update(saved)
    for file, digest in ((journal, raw_hash), (results, result_hash)):
        name = file.name
        info = meta["files"][name]
        require(info["lines"] == engine.count, name + ".lines", engine.count + 1)
        compare(dict(size=file.stat().st_size, lines=engine.count, sha256=digest.hexdigest()),
                info, name)
    require(engine.count > 0, "empty", 1)
    trusted = meta["measurements"]["clock_trusted"]
    require(type(trusted) is bool, "clock_trusted")
    stats = engine.summary(trusted)
    compare(stats, meta["stats"], "stats")
    if meta["reason"] == "WINDOW_END":
        compare(dict(observed), meta["counters"]["received"], "counters.received")
        require(observed["tick"] > 0 and observed["rest"] == 1, "window.events")
        require(meta["measurements"]["rest_requests"] == 1, "rest_requests")
    return stats


def inspect_run(path, meta):
    result = dict(replay_match=False, window_complete=False, data_usable=False,
                  eligible=False, first_seq=None, field=None)
    try:
        stats = audit_files(path, meta)
        c = meta["counters"]
        clean = (c["rejected"] is None and c["not_committed"] == 0 and
                 c["malformed"] == c["chain_errors"] == 0 and
                 sum(c["received"].values()) == stats["events"] and
                 all(c["received_bytes"].get(k, 0) == v for k, v in stats["payload_bytes"].items()))
        usable = (clean and meta["reason"] == "WINDOW_END" and stats["snapshot"]
                  and stats["first_sync_ms"] is not None
                  and stats["end_synced"] and stats["followup"] and stats["error"] is None)
        result.update(replay_match=True, window_complete=stats["window_complete"],
                      data_usable=usable, eligible=usable and stats["window_complete"])
    except Mismatch as exc:
        result.update(first_seq=exc.seq, field=exc.field)
    except (OSError, KeyError, TypeError, ValueError, AttributeError, RecursionError):
        result["field"] = "metadata_or_io"
    return result


def verify(path):
    """Report a matching prefix separately from the durable success marker."""
    path = Path(path)
    try:
        manifest = checked_file(path / "manifest.json", p.RESERVE).read_bytes()
        meta = parse(manifest, "manifest")
        check = inspect_run(path, meta)
        saved = meta.get("verification")
        meta["verification"] = check
        meta["success"] = False
        if not check["replay_match"]:
            if not isinstance(meta.get("reason"), str):
                meta["reason"] = "VERIFY_FAILED"
            return meta
        compare(check, saved, "verification")
        marker = path / "COMPLETE"
        if not marker.exists():
            check["field"] = "COMPLETE"
            return meta
        require(checked_file(marker, 65).read_bytes() == (p.sha(manifest) + "\n").encode(),
                "COMPLETE.sha256")
        require({f.name for f in path.iterdir()} ==
                {"manifest.json", "journal.jsonl", "results.jsonl", "COMPLETE"}, "directory")
        used = sum(f.stat().st_size for f in path.iterdir())
        require(used == meta["disk_bytes"] and used <= p.DIRECTORY, "disk_bytes")
        meta["success"] = check["eligible"]
        return meta
    except (Mismatch, OSError, TypeError, KeyError, ValueError, RecursionError) as exc:
        return dict(success=False, reason="VERIFY_FAILED",
                    verification=dict(replay_match=False, window_complete=False,
                                      data_usable=False, eligible=False,
                                      field=getattr(exc, "field", "io"), first_seq=None))
