"""Independent arithmetic checks and statistical acceptance."""
from collections import defaultdict
from decimal import Decimal
import random

from lab.paired_shadow import bundle, metrics
from lab.paired_shadow.schema import HERE, PROTOCOL, parse
from lab.paired_shadow.synthetic import START, HIGH, LOW, book, ready, rest, scan, small, blocks
from lab.paired_shadow.test_causal import Offline, case, path


def calculate(fixture):
    raw = (HERE / "fixtures" / (fixture + ".jsonl")).read_bytes()
    out = bundle.calculate(raw, PROTOCOL)
    return parse(out["summary.json"]), out


def independent(cards, outcomes):
    # Independent reference for blocks.jsonl only: first crosses; all others fill.
    # No production pairing, grouping or estimator. Cash flows from fills.
    days = defaultdict(list)
    for card, out in zip(cards, outcomes, strict=True):
        assert card["id"] == out["id"]
        if card["utc_ms"] < 1767225600000:
            assert out["terminal_ms"] == 1767225600000
            continue
        if not card["book"] or card["book"]["status"] != "SYNCED":
            continue
        f = card["book"]["features"]
        include = Decimal(f["B"]) > Decimal(f["A"])
        p = out["position"]
        entry, exit_, size = (Decimal(str(p[k])) for k in ("entry", "exit", "qty"))
        a = (exit_ * Decimal(".9995") - entry * Decimal("1.0005")) * size
        days[card["utc_ms"] // 86400000].append((a, a if include else Decimal(0)))
    a = [a for day in days.values() for a, _ in day]
    b = [b for day in days.values() for _, b in day]
    daily = list(days.values())
    rng = random.Random(4101)
    draws = []
    for _ in range(2000):
        effects = [b-a for _ in daily for a, b in rng.choice(daily)]
        draws.append(sum(effects)/len(effects))
    draws.sort()
    # Percentile indices 49.975 and 1949.025 (linear interpolation).
    low = (draws[49]+39*draws[50])/40
    high = (39*draws[1949]+draws[1950])/40
    return a, b, low, high


class Paired(Offline):
    def test_07_controls_denominators_and_decomposition(self):
        rows = path(small())[2]
        win, loss = 2.232326404775, -1.255798124208
        expected = [(win, win), (loss, 0), (win, 0), (loss, loss), (win, None), (None, None)]
        for i, (row, (a, b)) in enumerate(zip(rows, expected, strict=True), 1):
            self.assertEqual(f"C{i}", row["id"])
            self.assertEqual(i <= 4, row["included"])
            self.assertAlmostEqual(a, row["r_A"], delta=1e-9)
            self.assertAlmostEqual(b, row["r_B"], delta=1e-9)
        self.assertEqual(["NO_CAUSAL_QUOTE"], rows[-1]["reasons"])
        self.assertEqual("EXPIRED", rows[-1]["A"])
        s = metrics.stats(rows)
        self.assertEqual((6, 4, 2/3), (s["N"], s["K"], s["coverage"]))
        self.assertEqual(6, sum(s["reasons"].values()))
        self.assertEqual(5, s["A_available"]["n"])
        self.assertAlmostEqual(.488264140283, s["A"]["mean_R"], delta=1e-9)
        self.assertAlmostEqual(.244132070142, s["B"]["mean_R"], delta=1e-9)
        self.assertAlmostEqual(-.244132070142, s["diff"]["mean_R"], delta=1e-9)
        self.assertEqual((4, 2), (s["A"]["fills"]["n"], s["B"]["fills"]["n"]))
        self.assertEqual(s["A"]["fills"]["mean_R"], s["B"]["fills"]["mean_R"])
        self.assertEqual(s["prevented_R"]-s["missed_R"], s["diff"]["sum_R"])
        self.assertEqual(2, s["diff"]["zero"])
        self.assertEqual((2/5, 2/4), (s["filter_all"]["rate"], s["filter_K"]["rate"]))
        self.assertEqual(4, s["B"]["close_steps"])

    def test_07_missing_unknown_rejected_zero_and_empty(self):
        for rows, coverage in [([], None), (case(rest())[2], 0)]:
            s = metrics.stats(rows)
            self.assertEqual(coverage, s["coverage"])
            self.assertIsNone(s["diff"]["mean_R"])
            self.assertIsNone(s["B"]["mean_R"])
        r = case(rest(), b=4, a=6)[2][0]
        self.assertEqual((None, 0, None), (r["r_A"], r["r_B"], r["diff_R"]))
        s = metrics.stats(case(rest(price=(98, 102)))[2])
        self.assertEqual((1, 1, 0), (s["K"], s["no_fill_K"], s["A"]["fills"]["n"]))
        self.assertEqual(0, s["diff"]["mean_R"])
        self.assertIsNone(s["A"]["fills"]["mean_R"])
        self.assertIsNone(metrics.exclude_each([r], "symbol")["BTCUSDT"]["mean_diff_R"])

    def test_07_drawdown_group_by_close_and_slow(self):
        slow = case(rest(), rest(START+10000, LOW))[2]
        part = metrics.period_stats(slow)
        self.assertEqual(1, part["all"]["slow_K"])
        self.assertEqual(0, part["without_slow"]["N"])
        win = case(rest(), rest(START+10000, HIGH))[2]
        self.assertEqual(0, metrics.stats(slow+win)["A"]["max_drawdown_R"])
        self.assertAlmostEqual(1.255798124208, part["all"]["B"]["max_drawdown_R"], delta=1e-9)

    def test_08_boundary_and_open_purge(self):
        t = START-300000
        prefix = book(t, 4, 6)+[scan(t), ready(t), rest(t+3000)]
        self.assertEqual("purged", path(prefix)[2][0]["period"])
        self.assertEqual("development", path(prefix+[rest(t+6000, HIGH)])[2][0]["period"])
        self.assertEqual("holdout", case()[2][0]["period"])
        s, _ = calculate("blocks")
        self.assertEqual(["C1"], s["purged"])
        self.assertEqual(0, s["development"]["all"]["N"])

    def test_08_indivisible_days_19_20_21_and_jackknife(self):
        rows = [r for r in path(blocks())[2] if r["period"] == "holdout"]
        days = sorted(set(r["day"] for r in rows))
        for n in (19, 20, 21):
            subset = [r for r in rows if r["day"] in days[:n]]
            b = metrics.day_bootstrap(subset)
            self.assertEqual(n, b["n"])
            self.assertEqual([2, 3], [x["K"] for x in b["blocks"][:2]])
            self.assertEqual(n == 19, b["status"] == "INSUFFICIENT_BLOCKS")
            self.assertEqual(n == 19, b["interval_R"] is None)
            self.assertEqual(b, metrics.day_bootstrap(subset[::-1]))
        self.assertEqual(1, metrics.day_bootstrap(rows)["zero_days"])
        for attr in ("symbol", "day"):
            for value, stats in metrics.exclude_each(rows, attr).items():
                rem = [r for r in rows if r["included"] and r.get(attr, r["key"].get(attr)) != value]
                self.assertEqual(len(rem), stats["K"])
                self.assertAlmostEqual(sum(x["diff_R"] for x in rem)/len(rem), stats["mean_diff_R"])
        for price, sign in ((HIGH, -1), (LOW, 1)):
            self.assertGreater(sign*metrics.stats(case(rest(), rest(START+6000, price),
                                                       b=4, a=6)[2])["diff"]["mean_R"], 0)
        self.assertEqual(0, metrics.stats(path(small(True))[2])["diff"]["mean_R"])

    def test_08_delayed_first_price_and_frozen_fees(self):
        summary, outputs = calculate("C1-C6")
        orig = [parse(x) for x in outputs["outcomes.jsonl"].splitlines()]
        delay = [parse(x) for x in outputs["delayed_outcomes.jsonl"].splitlines()]
        fee = [parse(x) for x in outputs["fee_pairs.jsonl"].splitlines()]
        for x, y, z in zip(orig, delay, fee, strict=True):
            self.assertEqual(x["ready"]["ns"]+3000000000, y["ready"]["ns"])
            self.assertEqual(x["ready"]["hi"]+3000, y["ready"]["hi"])
            self.assertEqual(x["outcome_id"], z["outcome_id"])
            if "position" in x:
                self.assertEqual(x["price_seq"]+1, y["price_seq"])
                self.assertIn("PRICE_DRIFT", y["reasons"])
                p = x["position"]
                self.assertAlmostEqual(p["r"]-.5*p["fee"], z["r_A"])
            else:
                self.assertEqual(x["terminal_seq"], y["terminal_seq"])
        self.assertEqual(4, summary["holdout"]["stresses"]["fee"]["common_K"])
        _, _, base, delay = case(rest(price=(98, 102)))
        comparison = metrics.compare(base, delay)
        self.assertEqual((1, 0, ["C1"]), (comparison["base_K"], comparison["common_K"],
                                         comparison["lost"]))
        self.assertIsNone(comparison["base_common"]["diff"]["mean_R"])

    def test_09_independent_rebuild_from_cards_and_cashflows(self):
        s, out = calculate("blocks")
        a, b, low, high = independent(*([parse(line) for line in out[name+".jsonl"].splitlines()]
                                        for name in ("cards", "outcomes")))
        primary = s["holdout"]["all"]
        self.assertEqual((52, 55), (len(a), primary["N"]))
        self.assertEqual(len(a), primary["K"])
        for name, reference in [("A", a), ("B", b), ("diff", [y-x for x, y in zip(a, b)])]:
            self.assertAlmostEqual(float(sum(reference)), primary[name]["sum_R"], delta=1e-9)
            self.assertAlmostEqual(float(sum(reference)/len(a)), primary[name]["mean_R"], delta=1e-9)
        for endpoint, result in zip([low, high], s["holdout"]["bootstrap"]["interval_R"], strict=True):
            self.assertAlmostEqual(float(endpoint), result, delta=1e-9)
        for field in ("day", "symbol", "strategy", "side", "iv", "regime"):
            slices = s["holdout"]["by"][field]
            self.assertEqual(55, sum(x["N"] for x in slices.values()))
            self.assertEqual(52, sum(x["K"] for x in slices.values()))


class BlockSigns(Offline):
    def effect(self, exit_price, balanced=False):
        tape = list(blocks())
        for event in tape:
            d = event["data"]
            if d.get("op") == "snapshot" and balanced:
                # Supply equal sizes; all known B decisions skip.
                for side in ("bids", "asks"):
                    for level in d[side]:
                        level[1] = "1"
            if (event["type"] == "REST" and event["utc_ms"] >= START
                    and (event["utc_ms"]-START) % 86400000 == 9000):
                d["q"].update(bid=exit_price[0], ask=exit_price[1])
        rows = [r for r in path(tape)[2] if r["period"] == "holdout"]
        self.assertEqual(21, metrics.day_bootstrap(rows)["n"])
        return metrics.stats(rows)

    def test_08_multiday_positive(self):
        self.assertGreater(self.effect(LOW)["diff"]["mean_R"], 0)

    def test_08_multiday_negative(self):
        self.assertLess(self.effect(HIGH, balanced=True)["diff"]["mean_R"], 0)

    def test_08_multiday_zero(self):
        # The first quote is wide on every symbol. No fills, all known pairs zero.
        tape = list(blocks())
        for event in tape:
            if event["type"] == "REST" and (event["utc_ms"]-START) % 86400000 == 3000:
                event["data"]["q"].update(bid=99, ask=101)
        rows = [r for r in path(tape)[2] if r["period"] == "holdout"]
        self.assertEqual([0, 0], metrics.day_bootstrap(rows)["interval_R"])
        s = metrics.stats(rows)
        self.assertEqual((52, 52, 0), (s["K"], s["no_fill_K"], s["diff"]["mean_R"]))
