"""Independent expectations for G3. All clock values are inputs."""
from decimal import Decimal, localcontext
import json
from pathlib import Path
import random
import unittest

from lab.trade_flow.flow import Flow, Invalid


SECOND = 10**9
BTC, ETH = "BTCUSDT", "ETHUSDT"
DEMO = Path(__file__).with_name("demo.jsonl").read_bytes()
FIELDS = ("count", "buy_qty", "sell_qty", "delta_qty", "buy_quote", "sell_quote", "delta_quote")


def encode(row):
    return (json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode()


def event(seq, t, kind, payload, s=BTC, g=1):
    return dict(seq=seq, mono_ns=t, utc_ms=1_700_000_000_000+t//10**6, run_id="test",
                symbol=s, generation=g, kind=kind, payload=payload)


def trade(a, q="1", p="100", m=False, symbol=BTC, **extra):
    return dict(e="aggTrade", s=symbol, a=a, p=p, q=q, m=m, E=100, T=99) | extra


def values(card, window):
    return tuple(card["windows"][str(window)][key] for key in FIELDS)


class Tape:
    def __init__(self, limit=16384):
        self.flow = Flow(limit)

    def send(self, t, kind, payload=None, s=BTC, g=1, **overrides):
        row = event(self.flow.seq+1, t, kind, {} if payload is None else payload, s, g)
        return self.flow.step(encode(row | overrides))

    def open(self, t=0, s=BTC, g=1):
        self.send(t, "OPEN", {"connection_id": "A"}, s, g)

    def decision(self, t, s=BTC, g=1):
        return self.send(t, "DECISION", {"decision_id": f"D{self.flow.seq+1}"}, s, g)

    def heartbeats(self, start, end, s=BTC, g=1):
        for i in range(start, end+1):
            self.send(i*SECOND, "HEARTBEAT", s=s, g=g)


def plain(number):
    text = format(number, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text if number else "0"


def reference(rows, t, width):
    """Scan all past rows, no rolling state. Decimal arithmetic independent of G3."""
    chosen = [r for r in rows if t-width*SECOND < r[0] <= t]
    buy = [r for r in chosen if not r[3]]
    sell = [r for r in chosen if r[3]]
    b, a = (sum((r[2] for r in side), Decimal(0)) for side in (buy, sell))
    bp, ap = (sum((r[1]*r[2] for r in side), Decimal(0)) for side in (buy, sell))
    return (len(chosen), *(plain(x) for x in (b, a, b-a, bp, ap, bp-ap)))


class FlowTests(unittest.TestCase):
    def unavailable(self, card, reason):
        self.assertEqual((card["status"], card["reasons"]), ("SKIP", [reason]))
        self.assertIsNone(card["cvd"])
        self.assertIsNone(card["cvd_start"])
        self.assertIsNone(card["trade_seq"])
        self.assertIsNone(card["a"])
        for w in (1, 5, 30):
            self.assertEqual(card["windows"][str(w)]["reason"], reason)
            self.assertEqual(values(card, w), (None,)*7)

    def test_01_exact_demo(self):
        flow = Flow()
        d1, d2, d3 = [card for line in DEMO.splitlines(keepends=True)
                      if (card := flow.step(line))]
        self.assertEqual((d1["decision_id"], d1["decision_seq"], d1["trade_seq"], d1["a"]),
                         ("D1", 32, 31, 103))
        self.assertEqual(values(d1, 1), (1, "0", "0.25", "-0.25", "0", "25.75", "-25.75"))
        self.assertEqual(values(d1, 5), (3, "1.25", "0.75", "0.5", "127.5", "76.25", "51.25"))
        self.assertEqual(values(d1, 30), (4, "3.25", "0.75", "2.5", "327.5", "76.25", "251.25"))
        self.assertEqual((d2["decision_id"], d2["decision_seq"], d2["trade_seq"], d2["a"]),
                         ("D2", 34, 33, 104))
        self.assertEqual(values(d2, 1), (2, "0.5", "0.25", "0.25", "52", "25.75", "26.25"))
        self.assertEqual(values(d2, 5), (4, "1.75", "0.75", "1", "179.5", "76.25", "103.25"))
        self.assertEqual(values(d2, 30), (5, "3.75", "0.75", "3", "379.5", "76.25", "303.25"))
        for d in (d1, d2):
            self.assertEqual(d["status"], "OBSERVATION")
            self.assertTrue(all(w["status"] == "READY" for w in d["windows"].values()))
        self.assertEqual((d1["cvd"], d2["cvd"]), ("2.5", "3"))
        self.assertEqual(d2["last_trade"]["utc_ms"] - d2["last_trade"]["T"], 800)
        self.assertEqual((d3["decision_id"], d3["decision_seq"]), ("D3", 36))
        self.unavailable(d3, "GAP")

    def test_02_large_fractional_products_and_extras(self):
        tape = Tape()
        tape.open()
        large, small = "999999999999.999999999999", "0.000000000001"
        for a, (q, p, m) in enumerate(((large, large, False), (small, small, True))):
            tape.send(SECOND, "TRADE", trade(a, q, p, m, f=300, l=400, Q="999"))
        card = tape.decision(SECOND)
        with localcontext() as ctx:
            ctx.prec = 100
            rows = [(SECOND, Decimal(v), Decimal(v), m) for v, m in ((large, False), (small, True))]
            self.assertEqual(values(card, 1), reference(rows, SECOND, 1))
        self.assertEqual(card["cvd"], "999999999999.999999999998")
        self.assertEqual(values(card, 1)[5], "0.000000000000000000000001")

    def test_02_bad_types_required_fields_and_pair(self):
        base = trade(1)
        cases = [{k: v for k, v in base.items() if k != key} for key in base]
        cases += [base | {k: v} for k, v in (("e", "trade"), ("s", ETH), ("m", 1),
                                             ("m", "false"), ("m", None))]
        cases.extend([[], 42, False])
        for key in ("E", "T", "a"):
            for number in (-1, True, 1.0, "1"):
                cases.append(base | {key: number})
        for key in ("p", "q"):
            for bad in (1, 0.1, True, "", "0", "00.000", "1.", ".3", "+1", "-0.1", " 1",
                        "NaN", "Infinity", "1e2", "1"*13, "1."+"1"*13, "１"):
                cases.append(base | {key: bad})
        for bad in cases:
            with self.subTest(payload=bad):
                tape = Tape()
                tape.open()
                tape.send(0, "TRADE", bad)
                self.unavailable(tape.decision(0), "BAD_PAYLOAD")
                self.assertEqual(tape.flow.pairs[BTC].peak, 0)

    def test_02_duplicate_keys_and_invalid_json(self):
        for old, new in ((b'"q":"1"', b'"q":"1","q":"2"'),
                         (b'"x":{}', b'"x":{"a":1,"a":2}')):
            tape = Tape()
            tape.open()
            line = encode(event(2, 0, "TRADE", trade(1, x={})))
            tape.flow.step(line.replace(old, new))
            self.unavailable(tape.decision(0), "BAD_PAYLOAD")
        valid = encode(event(1, 0, "TRADE", trade(0)))
        for bad in (valid.replace(b'"seq":1', b'"seq":1,"seq":1'),
                    valid.replace(b'"q":"1"', b'"q":NaN'),
                    valid.replace(b'"q":"1"', b'"q":Infinity'), b'{', b'\xff', b'[]'):
            with self.assertRaises(Invalid):
                Flow().step(bad)

    def test_03_nanosecond_boundaries_utc_and_late_trade(self):
        for width in (1, 5, 30):
            tape = Tape()
            tape.open()
            t = 40*SECOND
            left = t-width*SECOND
            tape.heartbeats(1, 40-width-1)
            for i, dt in enumerate((-1, 0, 1)):
                tape.send(left+dt, "TRADE", trade(i, str(2**i)))
            tape.heartbeats(41-width, 39)
            tape.send(t-1, "TRADE", trade(3, "8"))
            tape.send(t, "TRADE", trade(4, "16"))
            before = tape.decision(t)
            tape.send(t, "TRADE", trade(5, "32", T=0, E=1), utc_ms=7)
            after = tape.decision(t)
            tape.send(t+1, "TRADE", trade(6, "64"), utc_ms=10**14)
            later = tape.decision(t+1)
            self.assertEqual(values(before, width)[:2], (3, "28"))
            self.assertEqual(values(after, width)[:2], (4, "60"))
            self.assertEqual(values(later, width)[:2], (4, "120"))
            self.assertEqual((before["cvd"], after["cvd"], later["cvd"]), ("31", "63", "127"))
            self.assertEqual(after["trade_seq"], before["decision_seq"]+1)
            self.assertEqual(before["windows"][str(width)]["left_exclusive_ns"], left)

    def test_03_envelope_order(self):
        first = event(1, 10, "OPEN", {"connection_id": "A"})
        second = event(2, 10, "HEARTBEAT", {})
        for key, bad in (("seq", 1), ("seq", 3), ("mono_ns", 9), ("run_id", "new"),
                         ("generation", 0), ("kind", "other"), ("symbol", None),
                         ("utc_ms", False), ("mono_ns", True), ("generation", True)):
            flow = Flow()
            flow.step(encode(first))
            with self.assertRaises(Invalid):
                flow.step(encode(second | {key: bad}))
        for invalid in (first | {"seq": 0}, first | {"seq": True}, first | {"seq": 2},
                        first | {"bad": 1}, first | {"payload": {}}):
            with self.assertRaises(Invalid):
                Flow().step(encode(invalid))

    def test_04_warmup_and_zeros(self):
        tape = Tape()
        self.unavailable(tape.decision(0), "NOT_OPEN")
        tape.open()
        tape.send(0, "TRADE", trade(0, "2"))
        for i in range(1, 31):
            early = tape.decision(i*SECOND-1)
            tape.send(i*SECOND, "HEARTBEAT")
            at = tape.decision(i*SECOND)
            if i in (1, 5, 30):
                self.assertEqual(early["windows"][str(i)]["status"], "WARMUP")
                self.assertEqual(values(early, i), (None,)*7)
                self.assertEqual(early["cvd"], "2")
                self.assertEqual(early["cvd_start"]["seq"], 2)
                self.assertEqual(values(at, i), (0, "0", "0", "0", "0", "0", "0"))
        self.assertEqual(at["status"], "OBSERVATION")
        self.assertEqual(at["cvd"], "2")

    def test_04_stale_before_trade_and_duplicate_does_not_refresh(self):
        tape = Tape()
        tape.open()
        tape.send(0, "TRADE", trade(5, "3"))
        tape.send(SECOND, "TRADE", trade(5, "3"))
        self.assertEqual(tape.decision(2*SECOND)["cvd"], "3")
        tape.send(2*SECOND+1, "TRADE", trade(6))
        self.unavailable(tape.decision(2*SECOND+1), "STALE")
        tape.send(3*SECOND, "HEARTBEAT")
        self.unavailable(tape.decision(3*SECOND), "STALE")
        self.assertEqual(tape.flow.diagnostics()["symbols"][BTC]["events"]["duplicates"], 1)
        tape = Tape()
        tape.open()
        tape.send(2*SECOND, "TRADE", trade(88))
        self.assertEqual(tape.decision(4*SECOND)["cvd"], "1")
        self.unavailable(tape.decision(4*SECOND+1), "STALE")

    def test_04_id_errors_and_sticky_loss(self):
        for bad, reason in ((trade(7, "2"), "DUPLICATE_CONFLICT"),
                            (trade(7, x=True), "DUPLICATE_CONFLICT"),
                            (trade(6), "ID_BACKWARD"), (trade(9), "ID_GAP")):
            tape = Tape()
            tape.open()
            tape.send(0, "TRADE", trade(7, x=1))
            tape.send(0, "TRADE", bad)
            tape.send(0, "GAP")
            tape.open()
            tape.send(0, "TRADE", trade(8))
            self.unavailable(tape.decision(0), reason)
            self.assertEqual(tape.flow.diagnostics()["symbols"][BTC]["events"]["accepted"], 1)
        for kind, body, reason in (("GAP", {}, "GAP"), ("CLOSE", {}, "CLOSED"),
                                   ("GAP", {"reason": "LOCAL_LOSS"}, "LOCAL_LOSS")):
            tape = Tape()
            tape.open()
            tape.send(1, kind, body)
            self.unavailable(tape.decision(1), reason)

    def test_04_overflow_and_expire_before_capacity(self):
        for t in (30*SECOND-1, 30*SECOND):
            tape = Tape(limit=2)
            tape.open()
            tape.send(0, "TRADE", trade(8))
            tape.send(0, "TRADE", trade(9))
            tape.heartbeats(1, 29)
            tape.send(t, "TRADE", trade(10))
            card = tape.decision(t)
            if t < 30*SECOND:
                self.unavailable(card, "OVERFLOW")
            else:
                self.assertEqual(card["cvd"], "3")
                self.assertEqual(values(card, 30)[0], 1)
            self.assertEqual(tape.flow.diagnostics()["symbols"][BTC]["peak_queue"], 2)

    def test_04_default_queue_bound_at_same_instant(self):
        tape = Tape()
        tape.open()
        for i in range(16_384):
            tape.send(1, "TRADE", trade(i))
        self.assertEqual(tape.decision(1)["cvd"], "16384")
        tape.send(1, "TRADE", trade(16_384))
        self.unavailable(tape.decision(1), "OVERFLOW")
        self.assertEqual(tape.flow.diagnostics()["symbols"][BTC]["peak_queue"], 16_384)

    def test_05_reopen_after_demo_and_old_generation(self):
        tape = Tape()
        for row in DEMO.splitlines():
            tape.flow.step(row)
        def feed(t, kind, payload, g=2):
            row = event(tape.flow.seq+1, t*SECOND, kind, payload, g=g)
            return tape.flow.step(encode(row | {"run_id": "demo-g3"}))
        feed(31, "OPEN", {"connection_id": "B"})
        feed(31, "TRADE", trade(777), 1)
        feed(31, "GAP", {}, 1)
        for i in range(32, 62):
            feed(i, "HEARTBEAT", {})
        card = feed(61, "DECISION", {"decision_id": "D4"})
        self.assertEqual((card["cvd"], card["status"]), ("0", "OBSERVATION"))
        self.assertEqual(card["cvd_start"]["mono_ns"], 31*SECOND)
        self.assertIsNone(card["a"])
        for w in (1, 5, 30):
            self.assertEqual(values(card, w), (0, "0", "0", "0", "0", "0", "0"))
        feed(62, "HEARTBEAT", {}, 1)
        self.unavailable(feed(64, "DECISION", {"decision_id": "D5"}), "STALE")

    def test_05_pair_isolation(self):
        tape = Tape()
        tape.open()
        tape.open(s=ETH)
        tape.send(1, "TRADE", trade(1, "3"))
        tape.send(1, "TRADE", trade(40, "2", m=True, symbol=ETH), s=ETH)
        self.assertEqual(tape.decision(1)["cvd"], "3")
        tape.send(2, "GAP")
        self.unavailable(tape.decision(2), "GAP")
        eth = tape.decision(2, ETH)
        self.assertEqual(eth["cvd"], "-2")
        self.assertEqual(eth["units"]["qty"], "ETH")
        tape.send(2, "GAP", s=ETH)
        self.unavailable(tape.decision(2, ETH), "GAP")
        tape.open(3, g=2)
        tape.send(3, "TRADE", trade(0), g=2)
        self.unavailable(tape.decision(3), "OLD_GENERATION")
        self.assertEqual(tape.decision(3, g=2)["cvd"], "1")
        self.unavailable(tape.decision(3, ETH), "GAP")

    def test_08_seeded_independent_recalculation(self):
        rng = random.Random(31337)
        tape = Tape()
        tape.open()
        tape.heartbeats(1, 30)
        t = 30*SECOND
        rows = []
        checks = 0
        with localcontext() as ctx:
            ctx.prec = 100
            for i in range(1500):
                t += rng.randrange(200_000_000) if i % 7 else 0
                price = f"{rng.randint(1, 9999)}.{rng.randrange(10**12):012d}"
                qty = f"0.{rng.randint(1, 10**12-1):012d}"
                maker = bool(rng.getrandbits(1))
                tape.send(t, "TRADE", trade(400+i, qty, price, maker, T=rng.randrange(1000)))
                rows.append((t, Decimal(price), Decimal(qty), maker))
                if i % 10 == 9:
                    actual = tape.decision(t)
                    self.assertEqual(actual["status"], "OBSERVATION")
                    for width in (1, 5, 30):
                        self.assertEqual(values(actual, width), reference(rows, t, width))
                    self.assertEqual(actual["cvd"], plain(sum(-q if m else q for _, _, q, m in rows)))
                    checks += 1
        self.assertEqual(checks, 150)
