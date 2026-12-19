"""Write-once recorder and independent full replay from raw.jsonl."""
from collections import Counter
import hashlib
import os
from pathlib import Path
import resource
import sys
import tempfile
import time

from lab.paired_shadow import bundle, schema
from lab.paired_shadow.schema import fields, ints, pack, parse, require

from . import profile
from .joint import Joint
from .profile import LIMITS

STREAMS = ("raw", "export", "links", "intents", "candidates", "losses", "slots", "polls", "schedule")
ROOT_FILES = {name+".jsonl" for name in STREAMS} | {"version.json", "quality.json", "resources.json"}
NESTED = bundle.FILES | bundle.MEASUREMENTS | {bundle.MANIFEST, "COMPLETE"}
ALL = ROOT_FILES | {"paired/"+f for f in NESTED}
REPEATABLE = ALL - {"resources.json", "paired/COMPLETE", "paired/"+bundle.MANIFEST,
                    *("paired/"+f for f in bundle.MEASUREMENTS)}
MANIFEST = "sha256.json"


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def manifest(folder):
    return pack({k: digest(folder/k) for k in sorted(ALL)})


def meter():
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return time.monotonic_ns(), time.process_time_ns(), rss if sys.platform == "darwin" else rss*1024


def elapsed(before):
    wall, cpu, peak = meter()
    return dict(elapsed_ns=wall-before[0], cpu_ns=cpu-before[1], process_peak_bytes=peak)


class Recorder:
    """One synchronous writer. Each call accepts a raw envelope or one UTF-8 line."""

    def __init__(self, folder):
        self.started = meter()
        self.folder = Path(folder)
        self.folder.mkdir(mode=0o700)
        self.files = {}
        self.sizes = Counter()
        self.failed = self.sealed = False
        self.first = self.end = None
        self.seq = self.previous = 0
        try:
            bundle.write(self.folder/"version.json", pack(profile.release()))
            for name in STREAMS:
                self.files[name] = (self.folder/(name+".jsonl")).open("xb", buffering=0)
        except BaseException:
            self.close()
            raise

    def close(self):
        for f in self.files.values():
            f.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def append(self, name, data):
        key = "raw_bytes" if name == "raw" else "derived_bytes"
        self.sizes[key] += len(data)
        require(self.sizes[key] <= LIMITS[key], key+" limit")
        if self.files[name].write(data) != len(data):
            raise OSError("short write")

    def sync(self, *names):
        for name in names:
            os.fsync(self.files[name].fileno())

    def feed(self, item):
        require(not self.failed and not self.sealed, "closed recorder")
        self.seq += 1
        self.failed = True
        try:
            require(self.end is None, "event after END")
            raw = item if type(item) is bytes else pack(item)
            require(self.seq <= LIMITS["lines"], "line count limit")
            require(len(raw) <= LIMITS["line_bytes"], "line byte limit")
            require(raw.endswith(b"\n") and raw.count(b"\n") == 1, "expected one LF-ended line")
            r = parse(raw)
            profile.envelope(r, self.seq, self.previous)
            self.previous = r["mono_ns"]
            if self.first is not None:
                require(r["run_id"] == self.first["run_id"] and r["boot_id"] == self.first["boot_id"],
                        "run or boot mismatch")
                bounds = self.first["data"]
                require(r["mono_ns"] <= bounds["end_ns"], "outside monotonic window")
            self.append("raw", raw)
            self.sync("raw")
            if self.first is None:
                self.first = r
                self.joint = Joint(self, r)
            elif r["type"] == "END":
                fields(r["data"], "reason")
                require(r["data"]["reason"] in ("WINDOW_END", "STOPPED"), "end reason")
                if r["data"]["reason"] == "WINDOW_END":
                    require(r["mono_ns"] == bounds["end_ns"] and r["utc_ms"] == bounds["end_ms"],
                            "incorrect window end")
                self.end = r
            else:
                self.joint.accept(r)
        except (ValueError, KeyError, TypeError, RecursionError, ArithmeticError, IndexError) as exc:
            raise ValueError(f"line {self.seq}: {exc}") from exc
        self.failed = False

    def finish(self, end=None):
        if end is not None:
            self.feed(end)
        require(not self.failed and not self.sealed, "closed recorder")
        self.failed = True
        require(self.end is not None, f"line {self.seq+1}: missing END")
        quality = self.joint.close(self.end)
        self.sync(*STREAMS)
        self.close()
        resources = dict(capture=elapsed(self.started))
        paired = self.folder/"paired"
        start = meter()
        raw = (self.folder/"export.jsonl").read_bytes()
        require(raw, "no representable G4.1a events")
        # bundle.create calls the unchanged replay, including schema.records and both stresses.
        bundle.create(paired, raw, schema.PROTOCOL)
        resources["paired_create"] = elapsed(start)
        start = meter()
        bundle.verify(paired)
        resources["paired_verify"] = elapsed(start)
        out = self.joint.model.base.outcomes
        require(bundle.jsonl(out.values()) == (paired/"outcomes.jsonl").read_bytes(),
                "incremental outcomes differ")
        require((self.folder/"intents.jsonl").read_bytes() == (paired/"cards.jsonl").read_bytes(),
                "incremental cards differ")
        summary = parse((paired/"summary.json").read_bytes())
        incomplete = bool(quality["losses"] or summary["purged_N"] or
                          any("INCOMPLETE" in summary[k]["all"]["status"]
                              for k in ("holdout", "development")))
        a = summary["holdout"]["all"]
        quality.update(status="INCOMPLETE" if incomplete else "SYNTHETIC_ONLY",
                       raw_coverage="INCOMPLETE" if quality["losses"] else "COMPLETE",
                       paired_holdout=dict(N=a["N"], K=a["K"], status=a["status"]),
                       effect_R=None if incomplete else summary["primary_R"])
        bundle.write(self.folder/"quality.json", pack(quality))
        bundle.write(self.folder/"resources.json", pack(resources))
        data = manifest(self.folder)
        marker = pack(dict(sha256=bundle.digest(data)))
        require(sum((self.folder/f).stat().st_size for f in ALL) + len(data)+len(marker)
                <= LIMITS["run_bytes"], "run size limit")
        bundle.write(self.folder/MANIFEST, data)
        # No successful-looking marker after a failed write or a failed fsync.
        temporary = self.folder/".sealing"
        bundle.write(temporary, marker)
        temporary.rename(self.folder/"COMPLETE")
        self.sealed = True
        return quality


def record(items, folder):
    with Recorder(folder) as writer:
        for item in items:
            writer.feed(item)
        return writer.finish()


def replay(source, folder):
    with Path(source).open("rb") as f:
        return record(iter(lambda: f.readline(LIMITS["line_bytes"]+1), b""), folder)


def checked(folder):
    require(not folder.is_symlink() and not (folder/"paired").is_symlink(), "linked directory")
    require({p.name for p in folder.iterdir()} == ROOT_FILES | {MANIFEST, "COMPLETE", "paired"},
            "incomplete run or extra file")
    require({p.name for p in (folder/"paired").iterdir()} == NESTED, "paired inventory")
    paths = [folder/p for p in ALL | {MANIFEST, "COMPLETE"}]
    require(all(p.is_file() and not p.is_symlink() for p in paths), "regular files only")
    require(sum(p.stat().st_size for p in paths) <= LIMITS["run_bytes"], "run size limit")
    data = manifest(folder)
    require(data == (folder/MANIFEST).read_bytes() and
            pack(dict(sha256=bundle.digest(data))) == (folder/"COMPLETE").read_bytes(),
            "run SHA-256 mismatch")
    require((folder/"version.json").read_bytes() == pack(profile.release()), "wrong release")
    measurements = parse((folder/"resources.json").read_bytes())
    fields(measurements, "capture paired_create paired_verify")
    for timing in measurements.values():
        names = "elapsed_ns cpu_ns process_peak_bytes"
        fields(timing, names)
        ints(timing, names)


def verify(folder):
    folder = Path(folder)
    checked(folder)
    bundle.verify(folder/"paired")
    with tempfile.TemporaryDirectory() as tmp:
        other = Path(tmp)/"fresh"
        replay(folder/"raw.jsonl", other)
        for name in sorted(REPEATABLE):
            require(digest(folder/name) == digest(other/name), "replay mismatch "+name)
    return "OK  "+digest(folder/"quality.json")


def show(folder, cid):
    folder = Path(folder)
    checked(folder)
    quality = parse((folder/"quality.json").read_bytes())
    display = bundle.show(folder/"paired", cid)
    if quality["status"] == "INCOMPLETE":
        display = ("G4.2a INCOMPLETE · effect_R=null · только диагностика\n"
                   + pack(quality["losses"]).decode() + display)
    with (folder/"candidates.jsonl").open("rb") as f:
        rows = [r for line in f if (r := parse(line))["id"] == cid]
    require(len(rows) == 1, "candidate link mismatch")
    index = rows[0]
    wanted = {index["scan"], index["ready"], *index["observations"]}
    book = index["book"] or {}
    depth_rows = {book[k] for k in ("start_raw", "snapshot_raw", "diff_raw", "disconnect_raw")
                  if k in book}
    depth, links = [], []
    with (folder/"links.jsonl").open("rb") as f:
        for line in f:
            link = parse(line)
            if link["seq"] in wanted:
                links.append(line)
            if link["type"] == "DEPTH" and link["raw_seq"] in depth_rows:
                depth.append(line)
    require(len(links) == len(wanted - {None}), "missing source links")
    return display + "Исходные строки\n" + (pack(index)+b"".join(depth+links)).decode()
