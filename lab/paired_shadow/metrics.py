"""Paired estimands. Every denominator is explicit; no portfolio accounting."""
from collections import Counter, defaultdict
from math import fsum, isclose
from random import Random

from .schema import H, require


def ratio(a, b):
    return a / b if b else None


def group(rows, field):
    buckets = defaultdict(list)
    for r in rows:
        key = r[field] if field in r else r["key"][field]
        buckets[str(key)].append(r)
    return dict(sorted(buckets.items()))


def distribution(values):
    total = fsum(values)
    return dict(n=len(values), sum_R=total, mean_R=ratio(total, len(values)),
                zero=sum(x == 0 for x in values))


def branch(known, executions, name):
    key = "r_" + name
    # A skip in B is a zero at A's close. Group by time BEFORE finding peaks.
    steps = defaultdict(list)
    for r in known:
        if r["quality_A"] == "FILLED":
            steps[r["end_ms"]].append(r[key])
    peak = total = dd = 0.0
    for t in sorted(steps):
        total += fsum(steps[t])
        peak = max(peak, total)
        dd = max(dd, peak - total)
    return dict(**distribution([r[key] for r in known]),
                fills=distribution([r[key] for r in executions]),
                max_drawdown_R=dd, close_steps=len(steps))


def rejection(rows):
    known = sum(r["filter"] != "FEATURE_MISSING" for r in rows)
    rejected = sum(r["filter"] == "FILTER_REJECT" for r in rows)
    return dict(rejected=rejected, known=known, rate=ratio(rejected, known))


def stats(rows):
    known = [r for r in rows if r["included"]]
    filled = [r for r in known if r["quality_A"] == "FILLED"]
    taken = [r for r in filled if r["filter"] == "ACCEPT"]
    skips = [r["r_A"] for r in filled if r["filter"] == "FILTER_REJECT"]
    prevented = fsum(-x for x in skips if x < 0)
    missed = fsum(x for x in skips if x > 0)
    diffs = distribution([r["diff_R"] for r in known])
    require(isclose(diffs["sum_R"], prevented - missed, abs_tol=H["tolerance_R"],
                    rel_tol=0), "unreconciled effect")
    n, k = len(rows), len(known)
    reasons = Counter(r["reason"] for r in rows)
    require(sum(reasons.values()) == n, "denominator mismatch")
    return dict(N=n, K=k, coverage=ratio(k, n), reasons=dict(reasons),
                status=["SYNTHETIC_ONLY"] + (["INCOMPLETE"] if k < n else []),
                filter_all=rejection(rows), filter_K=rejection(known),
                A_available=distribution([r["r_A"] for r in rows if r["r_A"] is not None]),
                A=branch(known, filled, "A"), B=branch(known, taken, "B"), diff=diffs,
                prevented_R=prevented, missed_R=missed, skipped_zero=skips.count(0),
                no_fill_K=k-len(filled), slow_N=sum(r["slow"] for r in rows),
                slow_K=sum(r["slow"] for r in known))


def day_bootstrap(rows):
    cfg = H["bootstrap"]
    blocks = []
    skipped = []
    for day, members in group(rows, "day").items():
        values = [r["diff_R"] for r in members if r["included"]]
        if values:
            blocks.append(dict(day=day, K=len(values), sum_R=fsum(values)))
        else:
            skipped.append(day)
    n = len(blocks)
    report = dict(blocks=blocks, n=n, days_without_K=skipped, zero_days=len(skipped),
                  interval_R=None, status="INSUFFICIENT_BLOCKS")
    if n < cfg["minimum_days"]:
        return report
    rng = Random(cfg["seed"])
    means = []
    for _ in range(cfg["draws"]):
        sample = [blocks[rng.randrange(n)] for _ in range(n)]
        means.append(fsum(b["sum_R"] for b in sample) / sum(b["K"] for b in sample))
    means.sort()

    def quantile(p):
        index = (len(means)-1) * p
        i = int(index)
        return means[i] + (index-i) * (means[i+1] - means[i])

    report.update(interval_R=[quantile(p) for p in cfg["quantiles"]],
                  status="DIAGNOSTIC_ONLY")
    return report


def period_stats(rows):
    return dict(all=stats(rows), without_slow=stats([r for r in rows if not r["slow"]]),
                by={field: {k: stats(v) for k, v in group(rows, field).items()}
                    for field in ("day", "symbol", "strategy", "side", "iv", "regime")})


def exclude_each(rows, field):
    result = {}
    for value, omitted in group(rows, field).items():
        ids = {x["id"] for x in omitted}
        rest = [r for r in rows if r["id"] not in ids]
        known = [r["diff_R"] for r in rest if r["included"]]
        result[value] = dict(N=len(rest), K=len(known), mean_diff_R=ratio(fsum(known), len(known)))
    return result


def compare(rows, stressed):
    def keyed(seq):
        return {r["id"]: r for r in seq if r["included"]}

    a, b = keyed(rows), keyed(stressed)
    common = [cid for cid in a if cid in b]
    for cid in common:
        require(a[cid]["key"] == b[cid]["key"], "mismatched stress keys")
    return dict(base_K=len(a), stressed=stats(stressed), common_K=len(common),
                lost=[i for i in a if i not in b], gained=[i for i in b if i not in a],
                base_common=stats([a[i] for i in common]),
                stressed_common=stats([b[i] for i in common]))


def summarize(variants, outside, count):
    rows = variants["base"]
    result = dict(protocol=H["id"], profile=H["profile"], events=count, candidates=len(rows),
                  outside=len(outside), outside_reasons=dict(Counter(
                      code for entry in outside for code in entry["reasons"])),
                  purged=[r["id"] for r in rows if r["period"] == "purged"],
                  purged_N=sum(r["period"] == "purged" for r in rows))
    for name in ("development", "holdout"):
        subset = [r for r in rows if r["period"] == name]
        part = result[name] = period_stats(subset)
        part["stresses"] = {
            k: compare(subset, [r for r in v if r["period"] == name])
            for k, v in variants.items() if k != "base"}
        if name == "holdout":
            part.update(bootstrap=day_bootstrap(subset),
                        leave_one_out={k: exclude_each(subset, k) for k in ("day", "symbol")})
            result["primary_R"] = part["all"]["diff"]["mean_R"]
            result["status"] = part["all"]["status"]
    return result
