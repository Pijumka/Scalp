"""Write-once run directory. Reading a card doesn't invoke the trade processor."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import stat

from .flow import Flow, Invalid, LIMIT, LINE_LIMIT, RULES, SCHEMA, canonical, identifier, natural, profile

JOURNAL = "events.jsonl"
INDEX = "index.jsonl"
DIAGNOSTICS = "diagnostics.json"
MANIFEST = "manifest.json"
FORMAT = "trade-flow/1"
ARTIFACT_LIMIT = 512 * 1024


def digest(data):
    return hashlib.sha256(data).hexdigest()


def check(ok, message):
    if not ok:
        raise Invalid(message)


def write_all(handle, data):
    if handle.write(data) != len(data):
        raise OSError("short write")


def sync(handle):
    handle.flush()
    os.fsync(handle.fileno())


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish(path, data):
    """Same-directory hard link publishes a fully written file, never replacing one."""
    pending = path.parent / ".pending"
    with pending.open("xb") as handle:
        write_all(handle, data)
        sync(handle)
    try:
        os.link(pending, path)
    except FileExistsError:
        raise Invalid(f"duplicate or occupied name: {path.name}") from None
    try:
        pending.unlink()
        sync_directory(path.parent)
    except OSError:
        # Only the name created by the successful link above is ours.
        path.unlink()
        raise


def info(data):
    return dict(bytes=len(data), sha256=digest(data))


class Totals:
    def __init__(self):
        self.hash = hashlib.sha256()
        self.size = self.rows = 0

    def add(self, data):
        self.hash.update(data)
        self.size += len(data)
        self.rows += 1

    def summary(self):
        return dict(bytes=self.size, rows=self.rows, sha256=self.hash.hexdigest())


def bounded_lines(handle):
    while True:
        line = handle.readline(LINE_LIMIT + 1)
        if not line:
            return
        yield line


def process(flow, line, number):
    try:
        return flow.step(line)
    except (Invalid, RecursionError) as exc:
        raise Invalid(f"line {number}: {exc}") from None


def entry(card, data):
    return dict(decision_id=card["decision_id"], seq=card["decision_seq"], **info(data))


def record(source, root, queue_limit=LIMIT):
    """Called for the built-in fixture and independent synthetic JSONL alike."""
    flow = Flow(queue_limit)
    root = Path(root)
    root.mkdir(mode=0o700, exist_ok=False)
    cards = root / "cards"
    cards.mkdir(mode=0o700)
    inputs, index = Totals(), Totals()
    with (root/JOURNAL).open("xb") as raw, (root/INDEX).open("xb") as listing:
        for number, line in enumerate(bounded_lines(source), 1):
            card = process(flow, line, number)
            write_all(raw, line)
            inputs.add(line)
            if card is None:
                continue
            data = canonical(card)
            check(len(data) <= ARTIFACT_LIMIT, f"line {number}: oversized card")
            name = identifier(card["decision_id"])
            sync(raw)
            publish(cards / f"{name}.json", data)
            row = canonical(entry(card, data))
            write_all(listing, row)
            index.add(row)
            sync(listing)
        check(inputs.rows, "empty recording")
        sync(raw)
        sync(listing)

    diagnostics = canonical(flow.diagnostics())
    publish(root/DIAGNOSTICS, diagnostics)
    manifest = dict(format=FORMAT, schema=SCHEMA, rules=RULES, parameters=flow.parameters,
                    run_id=flow.run_id, journal=inputs.summary(), index=index.summary(),
                    diagnostics=info(diagnostics))
    encoded = canonical(manifest)
    publish(root/MANIFEST, encoded)
    publish(root/"COMPLETE", (digest(encoded) + "\n").encode())
    return flow.diagnostics()


@contextmanager
def regular(path):
    check(stat.S_ISREG(path.lstat().st_mode), f"not a regular file: {path.name}")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as handle:
        yield handle


def read(path, limit=ARTIFACT_LIMIT):
    with regular(path) as handle:
        data = handle.read(limit + 1)
    check(len(data) <= limit, f"oversized file: {path.name}")
    return data


def decode(data, kind):
    try:
        obj = json.loads(data.decode("utf-8"))
        check(type(obj) is dict and canonical(obj) == data, "noncanonical JSON")
        return obj
    except (ValueError, RecursionError, OverflowError):
        raise Invalid(f"bad {kind} JSON") from None


def metadata(root):
    check(not root.is_symlink() and root.is_dir(), "invalid run directory")
    check(not (root/"cards").is_symlink() and (root/"cards").is_dir(), "invalid card directory")
    marker = read(root/"COMPLETE", 65)
    data = read(root/MANIFEST)
    check(marker == (digest(data) + "\n").encode(), "incomplete run or changed manifest")
    manifest = decode(data, "manifest")
    check(set(manifest) == {"format", "schema", "rules", "run_id", "parameters",
                            "journal", "index", "diagnostics"}, "manifest fields")
    check((manifest["format"], manifest["schema"], manifest["rules"]) == (FORMAT, SCHEMA, RULES),
          "unsupported version")
    identifier(manifest["run_id"], "run_id")
    params = manifest["parameters"]
    check(isinstance(params, dict) and canonical(params) == canonical(profile(params.get("queue_limit"))),
          "unsupported parameters")
    return manifest


def show(root, decision_id):
    """Check selected bytes against the index without opening events.jsonl."""
    name = identifier(decision_id)
    root = Path(root)
    manifest = metadata(root)
    selected, prev = None, 0
    totals = Totals()
    with regular(root/INDEX) as handle:
        for line in bounded_lines(handle):
            check(len(line) <= LINE_LIMIT, "index line too large")
            totals.add(line)
            row = decode(line, INDEX)
            check(set(row) == {"seq", "decision_id", "bytes", "sha256"}
                  and natural(row["seq"], prev + 1), "invalid index entry")
            prev = row["seq"]
            if identifier(row["decision_id"]) == name:
                check(selected is None, "duplicate ID in index")
                selected = row
    check(canonical(totals.summary()) == canonical(manifest["index"]), "index mismatch")
    check(selected is not None, "unknown decision_id")
    data = read(root / "cards" / f"{name}.json")
    check(info(data) == {k: selected[k] for k in ("bytes", "sha256")}, "card digest mismatch")
    card = decode(data, name)
    check(card.get("decision_id") == name and card.get("run_id") == manifest["run_id"]
          and card.get("decision_seq") == selected["seq"] and card.get("schema") == SCHEMA
          and card.get("rules") == RULES, "card identity mismatch")
    return data


def verify(root):
    """Stream input and index in lockstep. Check every byte against a fresh replay."""
    root = Path(root)
    manifest = metadata(root)
    check({f.name for f in root.iterdir()} ==
          {JOURNAL, INDEX, "cards", DIAGNOSTICS, MANIFEST, "COMPLETE"}, "unexpected run contents")
    flow = Flow(manifest["parameters"]["queue_limit"])
    inputs, index = Totals(), Totals()
    with regular(root/JOURNAL) as raw, regular(root/INDEX) as listing:
        for number, line in enumerate(bounded_lines(raw), 1):
            inputs.add(line)
            card = process(flow, line, number)
            if card is None:
                continue
            name = identifier(card["decision_id"])
            expected = canonical(card)
            saved = read(root / "cards" / f"{name}.json")
            check(saved == expected, f"seq {number}: card {name} differs from replay")
            line_index = listing.readline(LINE_LIMIT + 1)
            check(line_index == canonical(entry(card, saved)), f"seq {number}: index mismatch")
            index.add(line_index)
        check(not listing.read(1), "extra index entry")
    check(inputs.rows and flow.run_id == manifest["run_id"], "empty or different run")
    check(canonical(inputs.summary()) == canonical(manifest["journal"]), "journal mismatch")
    check(canonical(index.summary()) == canonical(manifest["index"]), "index mismatch")
    # Two distinct decisions cannot match one file: decision_seq is part of each card.
    check(sum(1 for _ in (root/"cards").iterdir()) == flow.decisions, "unexpected card count")
    expected = canonical(flow.diagnostics())
    check(read(root/DIAGNOSTICS, len(expected)) == expected, "diagnostics differ from replay")
    check(canonical(info(expected)) == canonical(manifest["diagnostics"]), "diagnostics digest")
    return flow.diagnostics()
