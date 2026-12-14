"""Causal cutoff, fixed pool, strict price ordering and independent cash flows."""
from decimal import Decimal as D
import unittest
from unittest.mock import patch

from scalp_v011 import rules
from lab.paired_shadow.replay import replay, pairs, strict
from lab.paired_shadow.schema import offline
from lab.paired_shadow.synthetic import (
    BTC, HIGH, LOW, START, book, encode, event, ready, rest, scan, small,
)


class Offline(unittest.TestCase):
    def setUp(self):
        self.enterContext(offline())


def path(events):
    pool, (base, delayed), _ = replay(encode(events))
    return pool, base.outcomes, pairs(pool, base), pairs(pool, delayed)


def case(*ticks, b=6, a=4):
    return path([*book(b=b, a=a), scan(), ready(), *ticks])


def candle_data(iv, close, extra):
    step = rules.INTERVALS[iv]
    bars = []
    for i in range(101 if extra else 100):
        end = close - (99-i)*step
        p = 90 + i/10
        if i >= 99:
            p = 102 if i == 99 else 50
        volume = 200 if i == 99 else 100
        bars.append([end-step+1, p, p+.12, p-.12, p, volume/p, end, volume,
                     10, .6*volume/p, .6*volume, 0])
    return bars


class Cutoff(Offline):
    def test_02_sign_equal_tiny_and_short(self):
        for b, a, down, expected in [(6, 4, False, "ACCEPT"), (4, 6, True, "ACCEPT"),
                                     (5, 5, True, "FILTER_REJECT"), (6, 4, True, "FILTER_REJECT")]:
            card = path([*book(b=b, a=a), scan(down=down)])[0].cards["C1"]
            self.assertEqual(expected, card["filter"])
        events = book(b=5, a=5)
        events[1]["data"]["bids"][0][1] = "1." + "0"*50 + "1"
        card = path(events + [scan()])[0].cards["C1"]
        self.assertEqual("0.00000000", card["book"]["features"]["imbalance"])
        self.assertEqual(D("1e-51"), D(card["difference"]))
        self.assertEqual("ACCEPT", card["filter"])

    def test_02_silence_generation_depth_gap_and_pair(self):
        for age, expected in [(499, "ALIGNED"), (500, "STALE")]:
            events = book(START+80-age)
            self.assertEqual(expected, path(events+[scan()])[0].cards["C1"]["reason"])
        events = book()
        events[1]["data"]["asks"].pop()
        self.assertEqual("INSUFFICIENT_DEPTH", path(events+[scan()])[0].cards["C1"]["reason"])
        gap = event(START-60, "DEPTH", op="diff", s=BTC, g=1, U=12, u=12, pu=10,
                    E=1, T=1, b=[], a=[])
        events = book()+[gap]
        self.assertEqual("PU_GAP", path(events+[scan()])[0].cards["C1"]["reason"])
        new = book(g=2, b=4, a=6)
        for e in new:
            e["mono_ns"] = gap["mono_ns"]
        card = path(events+new+[gap, scan()])[0].cards["C1"]
        self.assertEqual((2, "OPPOSED", 7), (card["book"]["g"], card["reason"],
                                             card["publication"]["seq"]))
        self.assertEqual("NO_BOOK", path(book()+[scan(symbol="SOLUSDT")])[0].cards["C1"]["reason"])
        lost = event(START, "DEPTH", op="disconnect", c=BTC+"-1")
        self.assertEqual("DISCONNECT", path(book()+[lost, scan()])[0].cards["C1"]["reason"])

    def test_03_closed_bars_through_features_regime_candidates(self):
        cards = []
        for extra in (False, True):
            e = scan()
            for field, iv in (("hour", "1h"), ("f", "5m")):
                bars = candle_data(iv, START-1, extra)
                f = rules.features(bars, iv, START-1)
                e["data"][field] = f if field == "f" else {k: f[k] for k in ("ts", "p", "fast", "slow")}
            cards.append(path(book()+[e])[0].cards)
        self.assertEqual(cards[0], cards[1])
        self.assertEqual("up", cards[0]["C1"]["regime"])
        self.assertEqual("breakout", cards[0]["C1"]["key"]["strategy"])

    def test_03_prefix_late_snapshot_same_ns_and_future_replacement(self):
        start, snap, diff = book()
        snap["mono_ns"] = scan()["mono_ns"]
        snap["utc_ms"] = START
        prefix = [start, diff, scan()]
        card = path(prefix)[0].cards["C1"]
        self.assertEqual("BUFFERING", card["reason"])
        after = path(prefix+[snap, ready(), rest(), rest(START+6000, HIGH)])
        self.assertEqual(card, after[0].cards["C1"])
        self.assertEqual("ACCEPT", path([start, diff, snap, scan()])[0].cards["C1"]["filter"])
        self.assertIsNone(after[2][0]["r_B"])
        prefix = book()+[scan()]
        card = path(prefix)[0].cards
        update = event(START, "DEPTH", op="diff", s=BTC, g=1, U=12, u=12, pu=11,
                       E=1, T=1, b=[], a=[["101", "99"]])
        self.assertEqual("FILTER_REJECT", path(book()+[update, scan()])[0].cards["C1"]["filter"])
        for last in (LOW, HIGH):
            pool, _, rows, _ = path(prefix+[update, ready(), rest(), rest(START+6000, last)])
            self.assertEqual(card, pool.cards)
            self.assertEqual(0, rows[0]["diff_R"])

    def test_04_slot_business_key_and_fixed_pool(self):
        e = scan()
        e["data"]["f"]["fast"] = 99
        pool, _, rows, _ = path(book(b=4, a=6)+[e, e, ready(), ready(i=2), rest()])
        self.assertEqual(["breakout", "pullback"], [r["key"]["strategy"] for r in rows])
        self.assertEqual(["FILTER_REJECT"]*2, [r["filter"] for r in rows])
        self.assertEqual(["DUPLICATE_SLOT"], pool.outside[0]["reasons"])
        e["data"]["occupied"] = ["breakout"]
        self.assertEqual("pullback", path([e])[2][0]["key"]["strategy"])

    def test_04_all_symbols_intervals_and_range(self):
        for s in rules.SYMBOLS:
            for iv in ("5m", "15m"):
                e = scan(symbol=s, iv=iv)
                e["data"]["hour"]["fast"] = 100
                e["data"]["f"].update(fast=102, rsi=20)
                row = path(book(symbol=s)+[e])[2][0]
                self.assertEqual(("reversion", s, iv), tuple(row["key"][k]
                                                           for k in ("strategy", "symbol", "iv")))

    def test_04_before_pool(self):
        for change, code in [({"running": False}, "PAUSED"), ({"start_revision": 2}, "PAUSED"),
                             ({"enabled_ms": START, "start_revision": START}, "BEFORE_ENABLE"),
                             ({"occupied": ["breakout"]}, "SHADOW_OCCUPIED"),
                             ({"health_blocks": True}, "HEALTH_HALT"),
                             ({"trusted": False}, "INVALID_INPUT_TIME"),
                             ({"f": dict(scan()["data"]["f"], vol=0)}, "NO_SETUP")]:
            e = scan()
            e["data"].update(change)
            pool, _, rows, _ = path([e])
            self.assertFalse(rows)
            self.assertEqual([code], pool.outside[0]["reasons"])


class Timing(Offline):
    def test_05_first_request_and_exchange_strict(self):
        for delta, ts, error in [(-1, START+20, "REQUEST_BEFORE_READY"),
                                 (0, START+20, "REQUEST_BEFORE_READY"),
                                 (1, START+10, "PRE_SIGNAL_QUOTE"),
                                 (1, START+11, None)]:
            tick = rest()
            tick["data"]["request_ns"] = ready()["mono_ns"] + delta
            tick["data"]["q"]["ts"] = ts
            out = case(tick)[1]["C1"]
            if error:
                self.assertEqual([[6, error]], out["waits"])
                self.assertNotIn("plan", out)
            else:
                self.assertEqual("OPEN", out["state"])
                self.assertEqual(1, out["position"]["samples"])

    def test_05_bad_clock_before_expiry_no_ready_and_boundary(self):
        bad = rest(START+119999)
        bad["data"]["trusted"] = False
        out = case(bad, rest(START+119999))[1]["C1"]
        self.assertEqual([[6, "CLOCK_UNCERTAIN"]], out["waits"])
        self.assertEqual("EXPIRED", out["state"])
        self.assertEqual("OPEN", case(rest(START+119998))[1]["C1"]["state"])
        events = [*book(), scan(), rest()]
        self.assertEqual([[5, "NOT_READY"]], path(events)[1]["C1"]["waits"])
        r = ready()
        r["data"]["hi"] = START-1
        with self.assertRaisesRegex(ValueError, "line 5: READY hi < utc_ms"):
            path(book()+[scan(), r, rest()])
        with self.assertRaises(ValueError):
            path(book()+[scan(), ready(i=2)])
        with self.assertRaises(ValueError):
            path(book()+[scan(), ready(), ready()])

    def test_05_valid_overlapping_clocks_still_wait(self):
        decision, r = scan(), ready()
        decision["data"]["hi"] = START + 15
        self.assertEqual(r["utc_ms"], r["data"]["hi"])
        self.assertLess(r["data"]["hi"], decision["data"]["hi"])
        out = path(book()+[decision, r, rest()])[1]["C1"]
        self.assertEqual([[6, "NOT_READY"]], out["waits"])
        self.assertNotIn("plan", out)

    def test_05_plan_once_and_all_reasons(self):
        wide = rest(price=(100, 102))
        wide["data"].update(quarantine=True, health_blocks=True)
        wide["data"]["fund"]["next"] = START+3603000+60000
        out = case(wide, rest(START+6000))[1]["C1"]
        self.assertEqual(["SPREAD_LIMIT", "PRICE_DRIFT", "SOURCE_RECOVERING",
                          "HEALTH_HALT", "FUNDING_NEAR"], out["reasons"])
        self.assertEqual(("REJECTED", 6), (out["state"], out["terminal_seq"]))
        bad = rest()
        bad["data"]["q"]["ts"] = START+1
        with patch.object(rules, "plan", side_effect=AssertionError):
            case(bad)
        self.assertEqual("INVALID_PLAN", case(rest(price=(.1, .1)))[1]["C1"]["reasons"][-1])

    def test_05_price_loss_is_not_a_known_rejection(self):
        for issue in ("UNKNOWN", "GAP", None):
            e = rest(price=None if not issue else (90, 110))
            if issue:
                e["data"]["source"] = issue
            r = case(e, rest(START+6000, (90, 110)), b=4, a=6)[2][0]
            self.assertEqual(("REJECTED", None, 0, False),
                             (r["A"], r["r_A"], r["r_B"], r["included"]))
        self.assertIsNone(case(rest(START+9000, (90, 110)))[2][0]["r_A"])


class CashFlows(Offline):
    def test_06_decimal_reference_long_short_gap_prices_fees(self):
        for short in (False, True):
            _, outs, rows, _ = path(small(short))
            side = -1 if short else 1
            targets = (2.232789628249, -1.255829762941) if short else (2.232326404775, -1.255798124208)
            for i, trigger in enumerate((96, 102) if short else (104, 98)):
                p = outs[f"C{i+1}"]["position"]
                raw = D("99.98") if short else D("100.02")
                fee, slip = D("0.0005"), D("0.0002")
                entry = raw*(1+side*slip)
                stop = (entry-side*D("1.6"))*(1-side*slip)
                qty = 1/(side*(entry-stop) + fee*(entry+stop))
                price = D(trigger)*(1-side*slip)
                gross = side*(price-entry)*qty
                net = gross - fee*qty*entry - fee*qty*price
                for field, expected in dict(entry=entry, exit=price, r=net, qty=qty,
                                            entry_fee=fee*qty*entry, exit_fee=fee*qty*price,
                                            fee=fee*qty*(entry+price), gross=gross,
                                            slippage=slip*qty*(raw+trigger)).items():
                    self.assertLess(abs(D(str(p[field])) - expected), D("1e-9"), field)
                self.assertAlmostEqual(targets[i], rows[i]["r_A"], delta=1e-9)
                self.assertEqual(["STOP" if i else "TARGET"], p["hits"])
                self.assertEqual((trigger, 1, 2), (p["trigger"], p["r0"], p["samples"]))
                self.assertGreater(p["overshoot"], 0)
                if short:
                    self.assertEqual("ACCEPT", rows[i]["filter"])
                    self.assertEqual(rows[i]["r_A"], rows[i]["r_B"])

    def test_06_timeout_full_cadence_and_no_synthetic_close(self):
        ticks = [rest(START+t) for t in range(3000, 3603000, 3000)]
        _, out, rows, _ = case(*ticks)
        self.assertEqual("OPEN", out["C1"]["state"])
        self.assertIsNone(rows[0]["r_A"])
        final = rest(START+3603000)
        final["data"]["q"]["ts"] = START+3603000
        _, out, rows, _ = case(*ticks, final)
        self.assertEqual(["TIMEOUT"], out["C1"]["reasons"])
        self.assertEqual(1201, out["C1"]["position"]["samples"])
        self.assertTrue(rows[0]["included"])

    def test_06_funding_near_unknown_and_one_signed_settlement(self):
        missing = rest()
        missing["data"]["fund"] = None
        row = case(missing)[2][0]
        self.assertEqual(("FUNDING_STALE", None), (row["reason"], row["r_A"]))
        near = rest()
        near["data"]["fund"]["next"] = START + 3663000
        self.assertEqual(["FUNDING_NEAR"], case(near)[1]["C1"]["reasons"])
        self.assertEqual(0, case(near)[2][0]["r_A"])
        for short in (False, True):
            first = rest()
            first["data"]["fund"].update(next=START + 3663001, rate=.001)
            events = book()+[scan(down=short), ready(), first, rest(START+3664000)]
            _, outs, rows, _ = path(events)
            p = outs["C1"]["position"]
            self.assertEqual(1, len(p["settlements"]))
            self.assertAlmostEqual((1 if short else -1)*.1*p["qty"], p["funding"], delta=1e-9)
            self.assertAlmostEqual(p["gross"]-p["fee"]+p["funding"], p["known_net"], delta=1e-9)
            self.assertIn("FUNDING_ESTIMATED", p["flags"])
            self.assertIn("FUNDING_UNKNOWN", p["flags"])
            self.assertEqual("CLOSED_UNCERTAIN", p["status"])
            self.assertIsNone(rows[0]["strict_funding_USDT"])
            self.assertIsNone(rows[0]["r_A"])

    def test_06_ambiguous_gap_clock_uncertain_flags_and_unknown_reason(self):
        ambiguous = rest(START+6000, LOW)
        ambiguous["data"]["q"]["ts"] = START+2980
        row = case(rest(), ambiguous, rest(START+9000, HIGH))[2][0]
        self.assertEqual(("AMBIGUOUS_ORDER", None), (row["reason"], row["r_A"]))
        clock = rest(START+6000, HIGH)
        clock["data"]["trusted"] = False
        r = case(rest(), clock)[2][0]
        self.assertEqual(("CLOSED_UNCERTAIN", None), (r["A"], r["r_A"]))
        self.assertEqual("DATA_GAP", case(rest(), rest(START+18001, LOW))[2][0]["reason"])
        out = case(rest(), rest(START+6000, LOW))[1]["C1"]
        for code in ("UNLISTED", "COVERAGE_UNKNOWN", "FUNDING_UNKNOWN", "FUNDING_ESTIMATED"):
            out["position"]["flags"] = [code]
            self.assertEqual((None, code), strict(out))
        out["position"]["flags"] = []
        out["reasons"] = ["UNLISTED"]
        self.assertIsNone(strict(out)[0])
        out["state"] = "REJECTED"
        self.assertIsNone(strict(out)[0])


class MoreBoundaries(Offline):
    def test_02_buffered_diff_age_at_late_publication_and_mapping(self):
        start, snap, diff = book()
        snap.update(mono_ns=scan()["mono_ns"], utc_ms=START)
        pool = path([start, diff, snap, scan()])[0]
        card = pool.cards["C1"]
        self.assertEqual((3, 3, snap["mono_ns"]), tuple(card["publication"][k]
                                                        for k in ("local", "seq", "mono_ns")))
        self.assertEqual(80000000, card["age_ns"])
        self.assertEqual("tick", pool.mapping[-1]["op"])
        start, snap, diff = book(START-420)
        snap.update(mono_ns=scan()["mono_ns"], utc_ms=START)
        self.assertEqual("STALE", path([start, diff, snap, scan()])[0].cards["C1"]["reason"])

    def test_04_bad_context_and_expired_scan(self):
        e = scan()
        e["data"]["hour"]["ts"] += 3600000
        self.assertEqual(["INVALID_INPUT_TIME"], path([e])[0].outside[0]["reasons"])
        e = scan()
        e["utc_ms"] += 119999
        e["data"].update(hi=e["utc_ms"], lo=e["utc_ms"])
        self.assertEqual(["SIGNAL_EXPIRED"], path([e])[0].outside[0]["reasons"])

    def test_05_unconfirmed_invalid_stale_and_first_valid(self):
        for change, code in [
            ({"confirmation_upper": START+1}, "UNCONFIRMED_EXCHANGE_TIME"),
            ({"received_ns": rest()["data"]["request_ns"]}, "INVALID_ORDER"),
            ({"q": {"bid": 101, "ask": 100, "ts": START+2980}}, "INVALID_QUOTE")]:
            tick = rest()
            tick["data"].update(change)
            _, out, rows, _ = case(tick, rest(START+6000), rest(START+9000, HIGH))
            self.assertEqual([[6, code]], out["C1"]["waits"])
            self.assertEqual(7, out["C1"]["price_seq"])
            self.assertIsNone(rows[0]["r_A"])
        stale = rest(START+15000)
        stale["data"]["q"]["ts"] = START+4000
        self.assertEqual([[6, "STALE_QUOTE"]], case(stale)[1]["C1"]["waits"])

    def test_06_known_zero_skip_versus_unknown_skip(self):
        tick = rest(price=(99, 101))
        known = case(tick, b=4, a=6)[2][0]
        self.assertEqual((0, 0, 0), (known["r_A"], known["r_B"], known["diff_R"]))
        tick["data"]["fund"] = None
        unknown = case(tick, b=4, a=6)[2][0]
        self.assertEqual((None, 0, None), (unknown["r_A"], unknown["r_B"], unknown["diff_R"]))
