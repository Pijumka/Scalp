"""Single ordered ingress, bounded first pass and durable completion marker."""
from collections import Counter, deque
import hashlib
import os
from pathlib import Path
import platform
import uuid

from . import protocol as p


class Sink:
    def __init__(self, path):
        self.file = path.open("xb", buffering=0)
        self.digest = hashlib.sha256()
        self.size = self.count = 0

    def append(self, data):
        if self.file.write(data) != len(data):
            raise OSError("short write")
        self.digest.update(data)
        self.size += len(data)
        self.count += 1

    def close(self):
        with self.file:
            os.fsync(self.file.fileno())

    def stats(self):
        return dict(size=self.size, lines=self.count, sha256=self.digest.hexdigest())


def write_once(path, data):
    with path.open("xb") as target:
        if target.write(data) != len(data):
            raise OSError("short write")
        target.flush()
        os.fsync(target.fileno())


class Recording:
    """All producers timestamp and offer on one event loop, with no await in offer."""
    def __init__(self, path, mode):
        self.path = Path(path)
        self.path.mkdir(mode=0o700, exist_ok=False)
        self.mode = mode
        self.id = uuid.uuid4().hex
        self.modules = p.sources()
        self.raw = Sink(self.path / "journal.jsonl")
        try:
            self.results = Sink(self.path / "results.jsonl")
        except OSError:
            self.raw.file.close()
            raise
        self.model = p.Model()
        self.pending = deque()
        self.pending_bytes = self.peak_count = self.peak_bytes = self.accepted_bytes = 0
        self.seen = Counter()
        self.received = Counter()
        self.rejection = self.origin = self.reason = None
        self.stop_requested = False

    def seal(self, reason):
        if not self.stop_requested:
            self.reason = reason
            self.stop_requested = True

    def reject(self, kind, reason, size, *, exact=True):
        self.rejection = dict(kind=kind, reason=reason, bytes=size, exact=exact)
        self.seal(reason)

    def offer(self, frame):
        if self.stop_requested:
            return
        if self.origin is None:
            if frame.kind != "start":
                raise ValueError("first event must be start")
            self.origin = frame.mono_ns
        deadline = self.origin + p.WINDOW
        boundary = frame.mono_ns >= deadline
        if boundary:
            # Logical timer at the boundary, even when recv() never blocks.
            frame = p.Frame("tick", deadline, frame.utc_ns - (frame.mono_ns - deadline))
        size = len(frame.body)
        self.seen[frame.kind] += 1
        self.received[frame.kind] += size
        if size > p.MESSAGE:
            return self.reject(frame.kind, "MESSAGE_LIMIT", size)
        if self.accepted_bytes + size > p.PAYLOAD:
            return self.reject(frame.kind, "PAYLOAD_LIMIT", size)
        if len(self.pending) >= p.QUEUE_COUNT or self.pending_bytes + size > p.QUEUE_BYTES:
            return self.reject(frame.kind, "QUEUE_LIMIT", size)
        self.pending.append(frame)
        self.accepted_bytes += size
        self.pending_bytes += size
        self.peak_bytes = max(self.peak_bytes, self.pending_bytes)
        self.peak_count = max(self.peak_count, len(self.pending))
        if boundary:
            self.seal("WINDOW_END")
        elif frame.kind == "disconnect":
            self.seal("DISCONNECT")
        elif frame.kind == "rest" and frame.http != 200:
            self.seal(f"HTTP_{frame.http}")

    def abort(self, reason):
        self.stop_requested = True
        self.reason = reason
        self.pending.clear()
        self.pending_bytes = 0

    def consume(self):
        """One commit attempt. Never publish or retry after a failed write."""
        frame = self.pending.popleft()
        self.pending_bytes -= len(frame.body)
        row = frame.record(self.id, self.raw.count + 1)
        row["sha256"] = p.sha(p.canonical(row))
        raw = p.canonical(row)
        # Reserve one whole result line as well as the final manifest and marker.
        if self.raw.size + self.results.size + len(raw) + 2 * p.RESERVE > p.DIRECTORY:
            self.reject(frame.kind, "DISK_LIMIT", len(frame.body))
            self.abort("DISK_LIMIT")
            return
        try:
            self.raw.append(raw)
            output = p.canonical(self.model.step(frame))
            if len(output) > p.RESERVE:
                self.abort("RESULT_LIMIT")
                return
            self.results.append(output)
            if self.model.error:
                self.abort(self.model.error)
        except OSError:
            self.abort("WRITE_ERROR")

    def drain(self):
        while self.pending:
            self.consume()

    def finish(self, measurements):
        from .verify import inspect_run
        self.drain()
        for sink in (self.raw, self.results):
            try:
                sink.close()
            except OSError:
                self.abort("WRITE_ERROR")
        reason = self.reason or "INCOMPLETE"
        stats = self.model.summary(measurements["clock_trusted"])
        if reason == "WINDOW_END" and not stats["followup"]:
            reason = "NO_FOLLOWUP"
        uncommitted = sum(self.seen.values()) - self.results.count
        counters = dict(received=dict(self.seen), received_bytes=dict(self.received),
                        rejected=self.rejection, not_committed=uncommitted,
                        malformed=int(bool(self.model.error and self.model.error.startswith("BAD_"))),
                        chain_errors=int(reason in ("BRIDGE_MISSED", "NON_ADVANCING", "PU_GAP")),
                        queue_peak_count=self.peak_count, queue_peak_bytes=self.peak_bytes,
                        upstream_loss=None)
        meta = dict(format=p.FORMAT, run_id=self.id, mode=self.mode, profile=p.profile(),
                    modules=self.modules, python=platform.python_version(), reason=reason,
                    measurements=measurements, counters=counters, stats=stats,
                    files={"journal.jsonl": self.raw.stats(), "results.jsonl": self.results.stats()})
        check = inspect_run(self.path, meta)
        meta["verification"] = check
        complete = check["eligible"]
        # Size includes the manifest itself and the 64-hex + LF marker.
        used = self.raw.size + self.results.size + (65 if complete else 0)
        meta["disk_bytes"] = 0
        for _ in range(8):
            encoded = p.canonical(meta)
            if meta["disk_bytes"] == used + len(encoded):
                break
            meta["disk_bytes"] = used + len(encoded)
        if len(encoded) + 65 > p.RESERVE or meta["disk_bytes"] > p.DIRECTORY:
            raise OSError("manifest reserve exhausted")
        write_once(self.path / "manifest.json", encoded)
        if complete:
            marker = self.path / ".pending"
            write_once(marker, (p.sha(encoded) + "\n").encode())
            os.link(marker, self.path / "COMPLETE")
            marker.unlink()
        return meta
