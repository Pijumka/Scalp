"""Write-once run directory. Reconstruct scientific artifacts independently of disk outputs."""
from hashlib import sha256
import os
from pathlib import Path
import resource
import sys
import time

from lab.depth_replay import depth
import scalp_v011
from scalp_v011 import execution, rules

from .metrics import summarize
from .replay import pairs, replay
from .schema import HERE, ROOT, H, PIN, PROTOCOL, RELEASE, VERSION, fields, ints, pack, parse, require

FILES = {"version.json", "protocol.json", "journal.jsonl", "cards.jsonl", "outside.jsonl",
         "mapping.jsonl", "outcomes.jsonl", "delayed_outcomes.jsonl", "pairs.jsonl",
         "delayed_pairs.jsonl", "fee_pairs.jsonl", "summary.json", "report.txt"}
MEASUREMENTS = {"timing.json", "memory.json"}
MANIFEST = "sha256.json"


def digest(raw):
    return sha256(raw).hexdigest()


def version():
    require(sys.version_info[:2] == (3, 12), "Python 3.12 required")
    modules = {}
    for module in (depth, scalp_v011, execution, rules):
        path = Path(module.__file__).resolve()
        name = path.relative_to(ROOT).as_posix()
        require(name in H["modules"] and digest(path.read_bytes()) == H["modules"][name][1],
                "dependency mismatch " + name)
        modules[name] = H["modules"][name]
    require(modules == H["modules"], "missing local dependency")
    locked = dict(profile=H["profile"], release=RELEASE, version=VERSION, python=H["python"],
                  protocol_version=H["version"],
                  protocol_sha256=PIN, dependencies=modules,
                  sources={p.name: digest(p.read_bytes()) for p in HERE.glob("*.py")
                           if not p.name.startswith("test_")},
                  fixtures={p.name: digest(p.read_bytes()) for p in (HERE/"fixtures").glob("*.jsonl")})
    data = pack(locked)
    require(data == (HERE / "version.json").read_bytes(), f"{RELEASE} release mismatch")
    return data


def jsonl(rows):
    return b"".join(pack(row) for row in rows)


def brief(s):
    h = s["holdout"]
    a = h["all"]
    return (
        f"{H['id']}  {' '.join(s['status'])}\n"
        f"Отложено K/N {a['K']}/{a['N']}  вне пула {s['outside']}  исключено на границе {s['purged_N']}\n"
        f"Средние R на пару  A {a['A']['mean_R']}  B {a['B']['mean_R']}  B−A {s['primary_R']}\n"
        f"Исполнений в K  A {a['A']['fills']['n']}  B {a['B']['fills']['n']}\n"
        f"Предотвращено {a['prevented_R']} R  упущено {a['missed_R']} R\n"
        f"Блоков {h['bootstrap']['n']}  {h['bootstrap']['status']}  {h['bootstrap']['interval_R']}\n"
        "Только синтетическая проверка. Нет вывода о рынке или допуска PAPER.\n"
    ).encode()


def calculate(raw, protocol, save_card=None):
    require(protocol == PROTOCOL, "protocol must match preregistration byte for byte")
    release = version()
    pool, (base, delayed), count = replay(raw, save_card)
    variants = dict(base=pairs(pool, base), delayed=pairs(pool, delayed),
                    fee=pairs(pool, base, H["stresses"]["extra_fee_fraction"]))
    summary = summarize(variants, pool.outside, count)
    summary.update(journal_sha256=digest(raw), protocol_sha256=PIN)
    return {"version.json": release, "protocol.json": protocol, "journal.jsonl": raw,
            "cards.jsonl": jsonl(pool.cards.values()), "mapping.jsonl": jsonl(pool.mapping),
            "outside.jsonl": jsonl(pool.outside), "outcomes.jsonl": jsonl(base.outcomes.values()),
            "delayed_outcomes.jsonl": jsonl(delayed.outcomes.values()),
            "pairs.jsonl": jsonl(variants["base"]), "delayed_pairs.jsonl": jsonl(variants["delayed"]),
            "fee_pairs.jsonl": jsonl(variants["fee"]), "summary.json": pack(summary),
            "report.txt": brief(summary)}


def write(path, data):
    with path.open("xb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


def create(folder, raw, protocol):
    start = time.monotonic_ns()
    folder.mkdir(mode=0o700)
    path = folder / "cards.jsonl"
    with path.open("xb", buffering=0) as f:
        outputs = calculate(raw, protocol, lambda card: f.write(pack(card)))
        os.fsync(f.fileno())
    require(path.read_bytes() == outputs["cards.jsonl"], "card changed after cutoff")
    for name in sorted(FILES - {"cards.jsonl"}):
        write(folder / name, outputs[name])
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    outputs["memory.json"] = pack(dict(peak_rss_bytes=rss if sys.platform == "darwin" else rss*1024))
    outputs["timing.json"] = pack(dict(elapsed_ns=time.monotonic_ns()-start))
    for name in sorted(MEASUREMENTS):
        write(folder / name, outputs[name])
    manifest = pack({k: digest(v) for k, v in outputs.items()})
    write(folder / MANIFEST, manifest)
    write(folder / "COMPLETE", pack(dict(sha256=digest(manifest))))
    return outputs["report.txt"].decode()


def checked(folder):
    expected = FILES | MEASUREMENTS
    require(not folder.is_symlink() and {p.name for p in folder.iterdir()} ==
            expected | {MANIFEST, "COMPLETE"}, "incomplete run or extra files")
    require(all(p.is_file() and not p.is_symlink() for p in folder.iterdir()), "regular files only")
    raw = {name: (folder/name).read_bytes() for name in expected}
    manifest = pack({k: digest(v) for k, v in raw.items()})
    require(manifest == (folder/MANIFEST).read_bytes(), "SHA-256 mismatch")
    require(pack(dict(sha256=digest(manifest))) == (folder/"COMPLETE").read_bytes(),
            "invalid COMPLETE")
    require(raw["version.json"] == version() and raw["protocol.json"] == PROTOCOL, "run version")
    for name, key in (("timing.json", "elapsed_ns"), ("memory.json", "peak_rss_bytes")):
        m = parse(raw[name])
        fields(m, key)
        ints(m, key)
        require(m[key] > 0 and pack(m) == raw[name], "measurement")
    return raw


def verify(folder):
    disk = checked(folder)
    fresh = calculate(disk["journal.jsonl"], disk["protocol.json"])
    for name in sorted(FILES):
        require(disk[name] == fresh[name], "replay mismatch " + name)
    return "OK  " + digest(disk["summary.json"])


def show(folder, cid):
    disk = checked(folder)
    selected = []
    order = None
    for name in ("cards", "outcomes", "pairs"):
        rows = [parse(line) for line in disk[name+".jsonl"].splitlines()]
        ids = [row["id"] for row in rows]
        require(ids == [f"C{i+1}" for i in range(len(rows))] and cid in ids, "invalid ID")
        require(order is None or order == ids, "ID mismatch")
        order = ids
        selected.append(rows[ids.index(cid)])
    card, outcome, pair = selected
    require(pair["key"] == card["key"] and outcome["outcome_id"] == pair["outcome_id"]
            and card["filter"] == pair["filter"], "broken link")
    return "".join(label + "\n" + pack(data).decode() for label, data in
                   zip(("Решение", "Исход", "Пара"), selected))
