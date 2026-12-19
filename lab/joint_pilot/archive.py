"""Write-once Linux directories. Offline verification rebuilds from raw only."""
from contextlib import contextmanager, ExitStack
import hashlib
import os
from pathlib import Path
import resource
import stat
import sys
import tempfile
import time

from . import protocol as p
from .protocol import require, pack, g2
from .model import Minute

STREAMS = ("raw", "links", "losses")
FIXED = {"version.json", "plan.json", "schedule.json", "quality.json",
         *(k+".jsonl" for k in STREAMS)}
ALL = FIXED | {"resources.json"}
DIR = os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY


@contextmanager
def directory(path, new=False):
    path = Path(path)
    require(".." not in path.parts, "parent traversal")
    fd = os.open("/" if path.is_absolute() else ".", DIR)
    try:
        parts = path.parts[int(path.is_absolute()):]
        if new:
            require(parts, "new directory required")
        for i, part in enumerate(parts):
            if new and i == len(parts)-1:
                os.mkdir(part, 0o700, dir_fd=fd)
            child = os.open(part, DIR, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def reading(fd, name, limit):
    file = os.fdopen(os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                             dir_fd=fd), "rb")
    info = os.fstat(file.fileno())
    if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
        file.close()
        raise ValueError("not a bounded regular file")
    return file


def small(fd, name, limit=g2.MIB):
    with reading(fd, name, limit) as f:
        data = f.read(limit+1)
        require(len(data) <= limit, "file limit")
        return data


def parsed(raw):
    obj = g2.decode(raw, wire=True)
    require(type(obj) is dict and pack(obj) == raw, "non-canonical record")
    return obj


def digest(fd, name):
    h = hashlib.sha256()
    size = 0
    with reading(fd, name, g2.DIRECTORY) as f:
        while chunk := f.read(65536):
            size += len(chunk)
            require(size <= g2.DIRECTORY)
            h.update(chunk)
    return h.hexdigest()


def meter():
    return time.monotonic_ns(), time.process_time_ns()


class Writer:
    def __init__(self, path):
        self.path = path
        self.stack = ExitStack()
        self.start = meter()
        self.seq = self.size = 0
        self.model = Minute(self.append)
        self.network = None
        self.failed = False

    def __enter__(self):
        self.fd = self.stack.enter_context(directory(self.path, new=True))
        try:
            self.files = {k: self.stack.enter_context(self.create(k+".jsonl")) for k in STREAMS}
            self.save("version.json", p.version())
            return self
        except BaseException:
            self.__exit__(*sys.exc_info())
            raise

    def __exit__(self, typ, exc, tb):
        if exc:
            try:
                self.save("failure.json", dict(reason="IO_ERROR" if isinstance(exc, OSError)
                                               else "INTERRUPTED_OR_INVALID", raw_seq=self.seq))
            except Exception:
                pass  # stderr and missing marker remain authoritative if disk writes fail.
        self.stack.close()

    def create(self, name):
        return os.fdopen(os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                                 0o600, dir_fd=self.fd), "wb", buffering=0)

    def write(self, f, data):
        require(self.size+len(data) <= g2.DIRECTORY, "disk limit")
        if f.write(data) != len(data):
            raise OSError("short write")
        self.size += len(data)

    def save(self, name, obj):
        with self.create(name) as f:
            self.write(f, pack(obj))
            os.fsync(f.fileno())

    def append(self, key, obj):
        self.write(self.files[key], pack(obj))

    def feed(self, row):
        require(not self.failed, "prior write failure")
        self.failed = True
        self._feed(row)
        self.failed = False

    def _feed(self, row):
        self.seq += 1
        require(self.seq <= p.MAX_ROWS, "row limit")
        data = pack(row)
        require(len(data) <= p.MAX_LINE, "line limit")
        self.write(self.files["raw"], data)
        self.model.event(row)
        if self.seq == 1:
            self.save("plan.json", self.model.plan)
            os.fsync(self.files["raw"].fileno())
            os.fsync(self.fd)

    def finish(self):
        require(not self.failed, "incomplete write")
        q = self.model.quality()
        for f in self.files.values():
            os.fsync(f.fileno())
            f.close()
        self.save("schedule.json", self.model.slots)
        self.save("quality.json", q)
        wall, cpu = meter()
        self.save("resources.json", dict(elapsed_ns=wall-self.start[0], cpu_ns=cpu-self.start[1],
                  peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024,
                  deterministic_bytes=self.size, interface=self.network))
        self.save("manifest.json", {k: digest(self.fd, k) for k in sorted(ALL)})
        if q["capture"] == "WINDOW_END":
            os.fsync(self.fd)
            self.save(".pending", dict(manifest=digest(self.fd, "manifest.json")))
            os.rename(".pending", "SEALED", src_dir_fd=self.fd, dst_dir_fd=self.fd)
        return q


def replay(source, target):
    path = Path(source)
    with directory(path.parent) as fd, reading(fd, path.name, g2.DIRECTORY) as f, Writer(target) as w:
        while line := f.readline(p.MAX_LINE+1):
            require(len(line) <= p.MAX_LINE, "line limit")
            w.feed(parsed(line))
        return w.finish()


def resources(path):
    with directory(path) as fd:
        measurements = parsed(small(fd, "resources.json"))
        measurements["disk_bytes"] = sum(
            os.stat(name, dir_fd=fd, follow_symlinks=False).st_size
            for name in ALL | {"manifest.json", "SEALED"})
        return measurements


def verify(path):
    path = Path(path)
    with directory(path) as fd:
        expected = ALL | {"manifest.json", "SEALED"}
        size = 0
        with os.scandir(fd) as entries:
            for entry in entries:
                require(entry.name in expected, "extra file or unsealed prefix")
                expected.remove(entry.name)
                st = entry.stat(follow_symlinks=False)
                size += st.st_size
                require(stat.S_ISREG(st.st_mode) and size <= g2.DIRECTORY, "inventory or size")
        require(not expected, "missing file or unsealed prefix")
        require(small(fd, "version.json") == pack(p.version()), "version")
        manifest = {k: digest(fd, k) for k in sorted(ALL)}
        require(small(fd, "manifest.json") == pack(manifest), "manifest")
        require(small(fd, "SEALED") == pack(dict(manifest=digest(fd, "manifest.json"))), "seal")
        resources = parsed(small(fd, "resources.json"))
        keys = "elapsed_ns cpu_ns peak_rss_bytes deterministic_bytes"
        p.keys(resources, keys+" interface")
        require(all(p.integer(resources[k]) for k in keys.split()))
        net = resources["interface"]
        if net is not None:
            p.keys(net, "name rx_bytes tx_bytes")
            require(type(net["name"]) is str and p.integer(net["rx_bytes"]) and p.integer(net["tx_bytes"]))
        with tempfile.TemporaryDirectory(dir="/tmp") as work:
            fresh = Path(work)/"rebuild"
            q = replay(path/"raw.jsonl", fresh)
            require(q["capture"] == "WINDOW_END", "prefix")
            with directory(fresh) as other:
                for k in sorted(FIXED):
                    require(manifest[k] == digest(other, k), "replay mismatch "+k)
        return q
