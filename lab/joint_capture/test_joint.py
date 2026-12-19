"""Black-box and incremental acceptance on entirely artificial messages."""
from decimal import Decimal as D
import json
from pathlib import Path
import sys
import tempfile
import unittest

from lab.paired_shadow import bundle, schema
from lab.paired_shadow.schema import pack, parse
from lab.joint_capture import archive, profile, synthetic as synth
from lab.joint_capture.synthetic import (T, BTC, ETH, ns, ev, state, header, slot, frame, depth,
                                          funding, poll, numbered, control)


def read(folder, name):
    return [parse(x) for x in (folder/(name+".jsonl")).read_bytes().splitlines()]


def item(rows, kind, ref=None):
    return next(e for e in rows if e["type"] == kind and
                (ref is None or ref in (e["data"].get("ref"), e["data"].get("rid"),
                                         e["data"].get("request", {}).get("rid"))))


def retime(row, t):
    row.update(mono_ns=ns(t), utc_ms=T+t, lo=T+t, hi=T+t)


def change(rows, rid, update):
    d = item(rows, "REPLY", rid)["data"]
    payload = json.loads(d["body"])
    update(payload)
    d["body"] = pack(payload).decode().strip()


def end(t=6200):
    return ev(t, "END", reason="WINDOW_END")


def before_signal(rows):
    return rows[:rows.index(item(rows, "SIGNAL"))]


def without(rows, kind):
    return [r for r in rows if r["type"] != kind]


class OfflineCase(unittest.TestCase):
    def setUp(self):
        self.enterContext(schema.offline())
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.count = 0

    def capture(self, rows, run="J1"):
        self.count += 1
        self.folder = self.root/str(self.count)
        self.quality = archive.record(numbered(rows, run), self.folder)
        self.out = read(self.folder, "paired/outcomes")
        self.pairs = read(self.folder, "paired/pairs")
        self.cards = read(self.folder, "paired/cards")
        self.journal = read(self.folder, "export")
        self.links = read(self.folder, "links")
        self.losses = self.quality["losses"]
        return self.quality

    def bad(self, rows, reason):
        with self.assertRaisesRegex(ValueError, "line [0-9]+: .*"+reason):
            self.capture(rows)
        self.assertFalse((self.folder/"COMPLETE").exists())


class Controls(OfflineCase):
    def test_jc01_pins_and_offline(self):
        profile.release()
        self.assertEqual("1.0.1", schema.VERSION)
        self.assertEqual("H01-OBI5-v1", schema.H["id"])
        self.assertFalse(profile.CONTRACT["eligible"])
        with self.assertRaises(PermissionError):
            sys.audit("socket.connect", None)

    def test_jc01_vectors_and_fixtures(self):
        x = 2.46839206302298
        expected = [
            ("ACCEPT", x, x, "FILLED"), ("FILTER_REJECT", x, 0, "FILLED"),
            ("ACCEPT", x, x, "FILLED"), ("FEATURE_MISSING", x, None, "FEATURE_MISSING"),
            ("ACCEPT", x, x, "FILLED"), ("ACCEPT", None, None, "OPEN"),
            ("ACCEPT", 0, 0, "NO_FILL"), ("ACCEPT", None, None, "DATA_GAP")]
        for i, (decision, a, b, reason) in enumerate(expected, 1):
            case = f"J{i}"
            with self.subTest(case=case):
                quality = self.capture(control(case), case)
                raw = (self.folder/"raw.jsonl").read_bytes()
                self.assertEqual(raw, (profile.HERE/"fixtures"/(case+".jsonl")).read_bytes())
                self.assertTrue(archive.verify(self.folder).startswith("OK"))
                self.assertEqual(1, len(self.cards))
                card, out, pair = self.cards[0], self.out[0], self.pairs[0]
                self.assertEqual((decision, reason), (card["filter"], pair["reason"]))
                self.assertAlmostEqual(a, pair["r_A"], delta=1e-9)
                self.assertAlmostEqual(b, pair["r_B"], delta=1e-9)
                h = quality["paired_holdout"]
                self.assertEqual((int(b is not None), 1), (h["K"], h["N"]))
                if i < 6:
                    self.assertEqual(["TARGET"], out["reasons"])
                if i == 4:
                    self.assertEqual("STALE", card["reason"])
                if i == 5:
                    self.assertEqual(499000000, card["age_ns"])
                if i == 6:
                    self.assertEqual("OPEN", out["state"])
                    self.assertIsNone(out["terminal_seq"])
                if i == 7:
                    self.assertEqual((7, ["SPREAD_LIMIT"]), (out["price_seq"], out["reasons"]))
                if i == 8:
                    self.assertIsNone(self.journal[6]["data"]["q"])
                    self.assertEqual("GAP", self.journal[6]["data"]["source"])
                    self.assertEqual(1, quality["polls"][profile.BOOK]["missed"])

    def test_jc01_j1_hash_order_decimal_and_number_types(self):
        rows = list(control("J1"))
        self.capture(rows)
        ref = "b810766f7db7e737fd5c05c39e59673a6ab52cec3c0637eec1b4f8a1449c977e"
        self.assertEqual(ref, archive.digest(self.folder/"paired/journal.jsonl"))
        card, out = self.cards[0], self.out[0]
        self.assertEqual((card["id"], card["key"]["strategy"], card["key"]["side"],
                          card["regime"], card["f"]["p"]), ("C1", "breakout", 1, "up", 102))
        self.assertAlmostEqual(.38857142857144, card["f"]["atr"])
        self.assertEqual((7, 8, [[6, "REQUEST_BEFORE_READY"]]),
                         (out["price_seq"], out["terminal_seq"], out["waits"]))
        atr = (D("2.32")+13*D(".24"))/14
        slip, fee = D(".0002"), D(".0005")
        entry = D("102.02")*(1+slip)
        stop = (entry-atr*D("1.6"))*(1-slip)
        exit_ = D(104)*(1-slip)
        expected = (exit_-entry-fee*(exit_+entry))/(entry-stop+fee*(entry+stop))
        self.assertLess(abs(expected-D("2.46839206302304")), D("1e-9"))
        self.assertLess(abs(expected-D(str(self.pairs[0]["r_A"]))), D("1e-9"))
        change(rows, "book.6080", lambda xs: xs[0].update(bidPrice=104.0))
        self.capture(rows)
        self.assertNotEqual(ref, archive.digest(self.folder/"paired/journal.jsonl"))
        self.assertEqual(out["position"]["r"], self.pairs[0]["r_A"])

    def test_jc02_future_candle_and_no_setup(self):
        rows = list(control("J1"))
        self.capture(rows)
        original = self.cards
        for rid in ("a.bars", "a.hour"):
            change(rows, rid, lambda xs: xs[-1].__setitem__(4, 99999))
        self.capture(rows)
        self.assertEqual(original, self.cards)
        change(rows, "a.bars", lambda xs: xs[-2].__setitem__(10, 70))
        q = self.capture(without(rows, "ACK"))
        self.assertEqual(0, q["paired_holdout"]["N"])
        self.assertEqual(["NO_SETUP"], read(self.folder, "paired/outside")[0]["reasons"])
        self.assertIsNone(q["effect_R"])

    def test_jc02_bad_bars_and_missed_slot(self):
        for rid in ("a.bars", "a.hour"):
            for failure in ("INCOMPLETE_BARS", "BAR_GAP", "INVALID_BAR"):
                rows = without(control("J1"), "ACK")
                if failure == "BAR_GAP":
                    change(rows, rid, lambda xs: xs[50].__setitem__(6, T-2))
                elif failure == "INVALID_BAR":
                    change(rows, rid, lambda xs: xs[50].__setitem__(2, -1))
                else:
                    change(rows, rid, lambda xs: xs.pop(0))
                q = self.capture(rows)
                self.assertIn(failure, self.losses)
                self.assertEqual(1, q["slots"]["missed"])
                self.assertNotIn("SCAN", [e["type"] for e in self.journal])

    def test_jc02_causally_early_request_and_retry(self):
        rows = list(control("J1"))
        for rid in ("a.hour", "a.bars"):
            h = list(control("J1"))
            item(h, "REQUEST", rid)["lo"] = T-1
            self.capture(without(h, "ACK"))
            self.assertIn("REQUEST_BEFORE_CLOSE", self.losses)
        h = rows[:rows.index(item(rows, "REQUEST", "book.80"))]
        change(h, "a.bars", lambda xs: xs.clear())
        retry = list(slot(aid="again"))
        for r in retry:
            retime(r, r["utc_ms"]-T+2200)
        # Keep the original close but start the second request after backoff.
        h[0] = header(first=3080)
        self.capture(h+[ev(95, "SIGNAL", attempt="a"), *depth(2200, g=2),
                        *retry, *poll(3080), *poll(6080, price=(104, 104.02)), end()])
        self.assertEqual(1, self.quality["paired_holdout"]["K"])
        self.assertEqual(2, self.quality["slots"]["attempts"])
        self.assertIn("RETRY", [x["status"] for x in read(self.folder, "slots")])
        self.assertEqual("INCOMPLETE", self.quality["status"])
        self.assertIsNone(self.quality["effect_R"])

    def test_jc02_two_symbols_15m_and_hour_rollover(self):
        self.capture(synth.long_stream(), "long")
        self.assertEqual((36, 36), (len(self.cards), self.quality["slots"]["completed"]))
        self.assertEqual(1203, self.quality["polls"]["bookTicker"]["completed"])
        self.assertEqual(81, self.quality["polls"]["premiumIndex"]["completed"])
        for c in self.cards:
            k = c["key"]
            link = self.links[k["seq"]-1]["sources"]
            h = link["requests"][0]
            self.assertTrue(h["rid"].startswith(k["symbol"]+"."))
            self.assertEqual((k["bar_close_ms"]+1)//3600000*3600000-1, c["hour"]["ts"])
            self.assertIn(".12." if k["bar_close_ms"] >= T+3599999 else ".0.", h["rid"])
        self.assertEqual({BTC, ETH}, {c["key"]["symbol"] for c in self.cards})
        self.assertEqual({"5m", "15m"}, {c["key"]["iv"] for c in self.cards})
        self.assertFalse(self.losses)


class Ordering(OfflineCase):
    def test_jc03_late_snapshot_and_replacement_suffix(self):
        rows = list(control("J1"))
        snap = item(rows, "PUBLISH", "snap.BTCUSDT-1")
        rows.remove(snap)
        retime(snap, 100)
        rows.insert(rows.index(item(rows, "ACK")), snap)
        self.capture(rows)
        self.assertEqual("BUFFERING", self.cards[0]["reason"])
        self.assertGreater(self.pairs[0]["r_A"], 0)
        rows.remove(snap)
        rows.insert(rows.index(item(rows, "DISPATCH")), snap)
        self.capture(rows)
        self.assertEqual("ACCEPT", self.cards[0]["filter"])
        self.assertEqual(180*profile.MS, self.cards[0]["age_ns"])
        original = self.cards
        change(rows, "book.6080", lambda xs: xs[0].update(bidPrice=98, askPrice=98.02))
        self.capture(rows)
        self.assertEqual(original, self.cards)
        self.assertLess(self.pairs[0]["r_A"], 0)
        path = self.root/"prefix"
        with archive.Recorder(path) as recorder:
            for e in numbered(rows):
                recorder.feed(e)
                if e["type"] == "DISPATCH":
                    break
        self.assertEqual(original, read(path, "intents"))
        self.assertFalse((path/"COMPLETE").exists())

    def test_jc03_pu_gap_and_new_generation(self):
        rows = list(control("J2"))
        d = item(rows, "FRAME", None)
        extra = next(x["data"] for x in rows if x["data"].get("mid") == "extra")
        bad = json.loads(extra["body"])
        bad["data"]["pu"] = 1
        extra["body"] = json.dumps(bad)
        self.capture(rows)
        self.assertEqual("PU_GAP", self.cards[0]["reason"])
        self.assertEqual("FEATURE_MISSING", self.pairs[0]["B"])
        fresh = list(depth(100, g=2))
        for i, e in enumerate(fresh):
            retime(e, 99 if i < 2 else 100)
        # Place the restart after the gap. Requests and responses remain strictly ordered.
        for e in rows:
            if e["data"].get("mid") == "extra" or e["data"].get("ref") == "extra":
                retime(e, 99)
        idx = rows.index(item(rows, "DISPATCH"))
        old = dict(d["data"], mid="old")
        rows[idx:idx] = fresh+[ev(100, "FRAME", **old), ev(100, "PUBLISH", ref="old")]
        self.capture(rows)
        self.assertEqual((2, "ACCEPT"), (self.cards[0]["book"]["g"], self.cards[0]["filter"]))
        self.assertEqual(1, self.losses["IGNORED_OLD"])

    def test_jc03_same_time_and_unaligned(self):
        for case, expected in (("J2", "FILTER_REJECT"), ("J3", "ACCEPT")):
            rows = list(control(case))
            self.capture(rows)
            self.assertEqual(expected, self.cards[0]["filter"])
        rows = list(control("J1"))
        item(rows, "PUBLISH", "diff.BTCUSDT-1")["mono_ns"] += 1
        self.bad(rows, "ms-aligned")

    def test_jc04_two_intents_one_ack_in_order(self):
        rows = list(control("J1"))
        change(rows, "a.bars", lambda xs: xs[-3].__setitem__(3, 99))
        self.capture(rows)
        self.assertEqual(["breakout", "pullback"], [c["key"]["strategy"] for c in self.cards])
        ready = [e for e in self.journal if e["type"] == "READY"]
        self.assertEqual(["C1", "C2"], [e["data"]["id"] for e in ready])
        self.assertEqual([ns(110)]*2, [e["mono_ns"] for e in ready])
        self.assertEqual(["TARGET", "TARGET"], [o["position"]["reason"] for o in self.out])

    def test_jc04_baseline_wait_open_and_release_even_if_B_rejects(self):
        for stage in ("WAIT", "OPEN"):
            second = without(slot(300000, aid="b", fetch_hour=False), "ACK")
            third = slot(600000, aid="c", fetch_hour=False)
            first = list(slot(case="J2"))
            rows = [header(end=600200, first=3080), state(), *funding(), *depth(),
                    *first]
            if stage == "OPEN":
                rows.extend(poll(3080))
            rows += [*depth(300000, g=2), *second, *poll(303080, price=(104, 104.02)),
                     *depth(600000, g=3), *third, end(600200)]
            self.capture(rows)
            self.assertEqual("FILTER_REJECT", self.cards[0]["filter"])
            self.assertEqual(["SHADOW_OCCUPIED"], read(self.folder, "paired/outside")[0]["reasons"])
            self.assertEqual(2, len(self.cards))
            self.assertEqual(T+599999, self.cards[1]["key"]["bar_close_ms"])
            self.assertEqual("EXPIRED" if stage == "WAIT" else "CLOSED_OBSERVED",
                             self.out[0]["state"])

    def test_jc04_pause_revision_health_duplicate_and_quarantine(self):
        for update, reason in [(state(96, running=False), "PAUSED"), (state(96, enabled=2), "PAUSED"),
                               (state(96, health=True), "HEALTH_HALT")]:
            rows = without(control("J1"), "ACK")
            rows.insert(rows.index(item(rows, "DISPATCH")), update)
            self.capture(rows)
            self.assertIn(reason, read(self.folder, "paired/outside")[0]["reasons"])
            self.assertEqual([], self.cards)
        rows = list(control("J1"))
        rows.insert(rows.index(item(rows, "ACK")),
                    ev(101, "BEGIN", attempt="duplicate", symbol=BTC, iv="5m", bar=T-1))
        rows.insert(rows.index(item(rows, "REPLY", "book.3080")), state(3100, quarantine=[BTC]))
        self.capture(rows)
        self.assertEqual(1, len(self.cards))
        self.assertEqual(["SOURCE_RECOVERING"], self.out[0]["reasons"])
        self.assertIn("DUPLICATE_SLOT", [x["status"] for x in read(self.folder, "slots")])

    def test_jc05_early_unknown_duplicate_and_untrusted_ack(self):
        for t, target, reason in [(96, "a", "durable"), (111, "x", "unknown attempt"),
                                  (111, "a", "repeated")]:
            rows = list(control("J1"))
            idx = rows.index(item(rows, "DISPATCH" if t == 96 else "REPLY", "book.80" if t != 96 else None))
            rows.insert(idx, ev(t, "ACK", attempt=target))
            self.bad(rows, reason)
        rows = list(control("J1"))
        item(rows, "ACK")["trusted"] = False
        for seq in (rows, without(rows, "ACK")):
            self.capture(seq)
            self.assertFalse(any(x["type"] == "READY" for x in self.journal))
            self.assertEqual("WAIT_QUOTE", self.out[0]["state"])
            self.assertIsNone(self.pairs[0]["r_A"])
            self.assertEqual("INCOMPLETE", self.quality["status"])

    def test_jc05_two_g41a_time_contradictions_and_overlap(self):
        rows = list(control("J1"))
        item(rows, "ACK")["hi"] -= 1
        self.bad(rows, "READY hi < utc_ms")
        rows = list(control("J1"))
        item(rows, "DISPATCH").update(hi=T+49, utc_ms=T+49, lo=T+49)
        self.bad(rows, "SCAN bar_request_lower > hi")
        rows = list(control("J1"))
        item(rows, "DISPATCH")["hi"] = T+111
        self.capture(rows)
        self.assertEqual([6, "NOT_READY"], self.out[0]["waits"][0])
        self.assertEqual("WAIT_QUOTE", self.out[0]["state"])

    def test_jc05_request_ns_strict_and_original_expiry(self):
        for delta in (-1, 0, 1):
            t = 110
            h = header(end=200, first=t)
            h["data"]["first_ns"][profile.BOOK] += delta
            packet = list(poll(t))
            packet[0]["mono_ns"] += delta
            first = list(slot())
            if delta < 0:
                first.insert(-1, packet.pop(0))
            self.capture([h, state(), *funding(), *depth(), *first, *packet, end(200)])
            if delta > 0:
                self.assertEqual("OPEN", self.out[0]["state"])
            else:
                self.assertEqual([[6, "REQUEST_BEFORE_READY"]], self.out[0]["waits"])
        for t, status in ((119998, "OPEN"), (119999, "EXPIRED")):
            self.capture([header(t+1, first=t-70), state(), *funding(), *depth(), *slot(),
                          *funding(44700), *funding(89700),
                          *poll(t-70), end(t+1)])
            self.assertEqual(status, self.out[0]["state"])

    def test_jc05_distinct_90s_start_and_120s_dispatch(self):
        for age in (90000, 90001):
            e = ev(age-1, "BEGIN", attempt="a", symbol=BTC, iv="5m", bar=T-1)
            self.capture([header(91000, first=90000), state(), *depth(), e, end(91000)])
            self.assertEqual("START" if age == 90000 else "OUTSIDE_START_WINDOW",
                             read(self.folder, "slots")[0]["status"])
        rows = [header(120001, first=120000), state(), *depth(), *list(slot())[:-1], end(120001)]
        retime(item(rows, "DISPATCH"), 119999)
        self.capture(rows)
        self.assertEqual(["SIGNAL_EXPIRED"], read(self.folder, "paired/outside")[0]["reasons"])


class Packets(OfflineCase):
    def test_jc06_wrong_route_unknown_id_and_symbol(self):
        for key, value in (("rid", "wrong"), ("iv", "15m"), ("symbols", [ETH]), ("feed", "depth")):
            rows = list(control("J1"))
            item(rows, "REPLY", "a.bars")["data"]["request"][key] = value
            self.bad(rows, "mismatched reply")
        rows = list(control("J1"))
        change(rows, "book.80", lambda xs: xs[0].update(symbol=ETH))
        self.bad(rows, "foreign")
        rows = list(control("J1"))
        item(rows, "PUBLISH", "a.bars")["data"]["ref"] = "future"
        self.bad(rows, "unknown")
        rows = list(control("J1"))
        item(rows, "FRAME")["data"]["symbol"] = ETH
        self.bad(rows, "foreign")

    def test_jc06_candle_receipt_before_signal_publication_after(self):
        rows = without(control("J1"), "ACK")
        pub = item(rows, "PUBLISH", "a.bars")
        rows.remove(pub)
        retime(pub, 96)
        rows.insert(rows.index(item(rows, "DISPATCH")), pub)
        self.capture(rows)
        self.assertIn("INPUT_NOT_PUBLISHED", self.losses)
        self.assertEqual([], self.cards)

    def test_jc06_missing_poll_suppresses_effect_despite_complete_pairs(self):
        rows = list(control("J1"))
        del rows[rows.index(item(rows, "REQUEST", "book.80"))]
        for kind in ("REPLY", "PREPARE", "PUBLISH"):
            rows.remove(item(rows, kind, "book.80"))
        q = self.capture(rows)
        self.assertEqual(1, q["paired_holdout"]["K"])
        self.assertEqual(1, self.losses["POLL_NOT_STARTED"])
        self.assertEqual(2, sum(r["type"] == "REST" for r in self.journal))
        self.assertEqual("INCOMPLETE", q["status"])
        self.assertIsNone(q["effect_R"])

    def test_jc06_packet_symbol_missing_and_funding_missing(self):
        for rid in ("book.3080", "fund.-300"):
            rows = list(control("J1"))
            change(rows, rid, lambda xs: xs.clear())
            self.capture(rows)
            self.assertIn("PACKET_MISSING", self.losses)
            self.assertIsNone(self.pairs[0]["r_A"])
            if rid.startswith("book"):
                self.assertEqual("GAP", self.journal[6]["data"]["source"])
                self.assertIsNone(self.journal[6]["data"]["q"])
            else:
                self.assertIsNone(self.journal[6]["data"]["fund"])
                self.assertEqual(["FUNDING_STALE"], self.out[0]["reasons"])

    def test_jc06_funding_version_freezes_at_preparation(self):
        rows = list(control("J1"))
        pub = item(rows, "PUBLISH", "fund.-300")
        rows.remove(pub)
        retime(pub, 3150)
        rows.insert(rows.index(item(rows, "PUBLISH", "book.3080")), pub)
        self.capture(rows)
        self.assertIsNone(self.journal[6]["data"]["fund"])
        self.assertEqual(["FUNDING_STALE"], self.out[0]["reasons"])
        self.assertEqual(102, self.journal[7]["data"]["fund"]["mark"])
        self.assertIsNotNone(self.links[7]["sources"]["funding"])

    def test_jc06_queue_delay_does_not_confirm_future_price(self):
        rows = list(control("J1"))
        change(rows, "book.3080", lambda xs: xs[0].update(time=T+3170))
        for kind in ("PREPARE", "PUBLISH"):
            retime(item(rows, kind, "book.3080"), 3350)
        self.capture(rows)
        self.assertEqual(T+3151, self.links[6]["sources"]["packet"]["projected_upper"])
        self.assertEqual(T+3150, self.journal[6]["data"]["confirmation_upper"])
        self.assertEqual(T+3170, self.journal[6]["data"]["q"]["ts"])
        self.assertEqual([7, "UNCONFIRMED_EXCHANGE_TIME"], self.out[0]["waits"][-1])
        self.assertIsNone(self.pairs[0]["r_A"])

    def test_jc06_confirmation_deadline_and_receipt_ns(self):
        rows = list(control("J1"))
        before = item(rows, "PREPARE", "book.3080")
        before["lo"] -= 25
        self.bad(rows, "confirmation pending")
        retime(item(rows, "PUBLISH", "book.3080"), 3156)
        self.capture(rows)
        self.assertEqual(6, self.links[6]["sources"]["packet"]["confirmation_wait_ms"])
        self.assertEqual(ns(3150), self.journal[6]["data"]["received_ns"])
        self.assertEqual(ns(3156), self.journal[6]["mono_ns"])
        self.assertEqual(7, self.out[0]["price_seq"])

    def test_jc06_unknown_failure_and_untrusted_clocks(self):
        rows = list(control("J8"))
        item(rows, "REPLY", "book.3080")["data"]["status"] = "UNKNOWN"
        self.capture(rows)
        self.assertEqual("UNKNOWN", self.journal[6]["data"]["source"])
        self.assertIn("COVERAGE_UNKNOWN", self.pairs[0]["issues"])
        rows = list(control("J1"))
        item(rows, "PUBLISH", "book.3080")["trusted"] = False
        self.capture(rows)
        self.assertIn([7, "CLOCK_UNCERTAIN"], self.out[0]["waits"])
        self.assertIsNone(self.pairs[0]["r_A"])


    def test_jc06_nothing_arrived_no_fictitious_request_or_scan(self):
        q = self.capture([header(), state(), end()])
        self.assertEqual(["DEPTH"], [e["type"] for e in self.journal])
        self.assertEqual({"op": "tick"}, self.journal[0]["data"])
        self.assertEqual(0, q["paired_holdout"]["N"])
        self.assertEqual(1, q["slots"]["missed"])
        self.assertEqual(3, q["polls"]["bookTicker"]["missed"])
        self.assertEqual(4, self.losses["POLL_NOT_STARTED"])
        self.assertEqual("INCOMPLETE", q["status"])
        self.assertIsNone(q["effect_R"])
        archive.verify(self.folder)

    def test_jc06_aborted_window_and_pending_request(self):
        rows = list(control("J1"))
        rows = rows[:rows.index(item(rows, "REPLY", "book.3080"))]
        self.capture(rows+[ev(3110, "END", reason="STOPPED")])
        self.assertEqual(1, self.losses["NOT_PUBLISHED"])
        self.assertEqual(1, self.losses["POLL_NOT_STARTED"])
        self.assertEqual(1, self.losses["STOPPED"])
        self.assertEqual(1, sum(e["type"] == "REST" for e in self.journal))
        self.assertIsNone(self.quality["effect_R"])

    def test_jc06_known_funding_stale_at_first_price(self):
        rows = list(control("J1"))
        change(rows, "fund.-300", lambda xs: xs[0].update(time=T-120000))
        self.capture(rows)
        self.assertEqual(["FUNDING_STALE"], self.out[0]["reasons"])
        self.assertIsNone(self.pairs[0]["r_A"])
        self.assertIsNone(self.quality["effect_R"])


    def test_jc06_disconnect_and_trailing_zeros_in_price_text(self):
        rows = list(control("J1"))
        rows.insert(rows.index(item(rows, "BEGIN")), ev(-10, "DISCONNECT", c=BTC+"-1"))
        change(rows, "book.3080", lambda xs: xs[0].update(bidPrice="101.9800", askPrice="102.020"))
        self.capture(rows)
        self.assertIn("DISCONNECT", self.losses)
        self.assertEqual("DISCONNECT", self.cards[0]["reason"])
        self.assertAlmostEqual(2.46839206302298, self.pairs[0]["r_A"], delta=1e-9)
        self.assertIsNone(self.pairs[0]["r_B"])

    def test_jc06_revision_after_ready_is_not_an_evaluable_experiment(self):
        rows = list(control("J1"))
        rows.insert(rows.index(item(rows, "REPLY", "book.80")), state(120, running=False))
        self.capture(rows)
        self.assertIn("REVISION_DURING_WAIT", self.losses)
        self.assertEqual("INCOMPLETE", self.quality["status"])
        self.assertIsNone(self.quality["effect_R"])
