"""Independent expectations for G01–G10. No live data or application imports."""
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

if __package__:
    from .depth import Config, Replay, replay
else:
    from depth import Config, Replay, replay

HERE = Path(__file__).resolve().parent
FIXTURE = (HERE / "example.jsonl").read_bytes()
EVENTS = [json.loads(row) for row in FIXTURE.splitlines()]
BTC, ETH, SOL = "BTCUSDT", "ETHUSDT", "SOLUSDT"


def start(c="A", **kwargs):
    return dict(op="start", c=c, **kwargs)


def snapshot(**kwargs):
    row = dict(op="snapshot", lastUpdateId=10,
               bids=[["99", "3"], ["98", "1"]],
               asks=[["101", "2"], ["102", "2"]])
    return row | kwargs


def diff(first=10, last=10, previous=0, **kwargs):
    return dict(op="diff", U=first, u=last, pu=previous, b=[], a=[]) | kwargs


def events(*rows):
    for seq, row in enumerate(rows, 1):
        data = dict(seq=seq, ms=0)
        if row["op"] in ("start", "snapshot", "diff"):
            data.update(s=BTC, g=1)
        yield data | row


def run(*rows, levels=2, **options):
    return list(replay(events(*rows), Config(levels, **options)))


def final(*rows, **opts):
    return run(*rows, **opts)[-1]["books"][BTC]


def lines(*rows):
    return b"".join(json.dumps(row).encode() + b"\n" for row in events(*rows))


def cli(data=FIXTURE, *args, levels=2):
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "in.jsonl"
        path.write_bytes(data)
        return subprocess.run([sys.executable, str(HERE / "replay.py"),
                               "--input", str(path), "--levels", str(levels), *args],
                              capture_output=True)


class Depth(unittest.TestCase):
    def unavailable(self, book, reason=None, status="INVALID"):
        self.assertEqual((book["status"], book["reason"]), (status, reason))
        for field in ("u", "available_seq", "last_diff_ms", "features"):
            self.assertIsNone(book[field], field)

    def test_g01_reference_all_rows(self):
        self.assertEqual(hashlib.sha256(FIXTURE).hexdigest(),
                         "bacd56f0e10ccf67df64b668988b24e707ef90822d38e60579ea7cb86c663ea4")
        outputs = list(replay(EVENTS, Config(2)))
        self.assertEqual(len(outputs), 12)
        self.assertEqual([json.loads(line) for line in cli().stdout.splitlines()], outputs)
        published = {
            5: (14, 30, "99", "101", "2", "6", "2", "200.00000000", "0.50000000"),
            6: (15, 50, "100", "101", "1", "2", "6", "99.50248756", "-0.50000000"),
            11: (41, 100, "99", "101", "2", "4", "4", "200.00000000", "0.00000000"),
        }
        actions = "STARTED BUFFERED BUFFERED BUFFERED APPLIED APPLIED INVALID " \
                  "STARTED IGNORED_OLD WAIT_BRIDGE APPLIED TICK"
        self.assertEqual([o["action"] for o in outputs], actions.split())
        for seq, (source, output) in enumerate(zip(EVENTS, outputs), 1):
            self.assertEqual((output["seq"], output["ms"], output["op"]),
                             (seq, source["ms"], source["op"]))
            self.assertEqual(set(output["books"]), {BTC})
            book = output["books"][BTC]
            self.assertEqual(book["g"], 1 if seq < 8 else 2)
            if seq in published:
                u, ms, bid, ask, spread, b, a, bps, imbalance = published[seq]
                self.assertEqual((book["status"], book["reason"]), ("SYNCED", None))
                self.assertEqual((book["u"], book["available_seq"], book["last_diff_ms"]),
                                 (u, seq, ms))
                self.assertEqual(book["features"], dict(bid=bid, ask=ask, spread=spread,
                                                       B=b, A=a, spread_bps=bps,
                                                       imbalance=imbalance))
            elif seq in (7, 12):
                self.unavailable(book, "PU_GAP" if seq == 7 else "STALE")
            else:
                self.unavailable(book, status="WAIT_BRIDGE" if seq == 10 else "BUFFERING")

    def test_g02_bridge_endpoints_and_middle(self):
        for first, last in ((8, 10), (10, 11), (8, 12), (10, 10)):
            for buffered in (False, True):
                pair = [diff(first, last, 4), snapshot()]
                if not buffered:
                    pair.reverse()
                book = final(start(), *pair)
                self.assertEqual((book["u"], book["available_seq"]), (last, 3))

    def test_g02_discard_prefix_wait_and_miss(self):
        old = diff(1, 9, b=[["99", "200"]])
        waiting = [start(), old, snapshot(), old]
        for out in run(*waiting)[2:]:
            self.unavailable(out["books"][BTC], status="WAIT_BRIDGE")
        self.assertEqual(final(*waiting, diff())["features"]["B"], "4")
        missed = diff(11, 12, 10)
        self.unavailable(final(*waiting, missed), "BRIDGE_MISSED")
        self.unavailable(final(start(), old, missed, diff(), snapshot()), "BRIDGE_MISSED")

    def test_g03_broken_chain_before_and_after_snapshot(self):
        broken = diff(20, 21, 17)
        outputs = run(start(), diff(), diff(13, 14, 10), broken, snapshot())
        self.assertTrue(all(o["books"][BTC]["features"] is None for o in outputs))
        self.unavailable(outputs[-1]["books"][BTC], "PU_GAP")
        self.unavailable(final(start(), snapshot(), diff(), broken), "PU_GAP")
        self.assertEqual(final(start(), diff(), snapshot(), diff(20, 21, 10))["u"], 21)

    def test_g03_non_advancing_precedes_pu_gap(self):
        for packet in (diff(), diff(7, 9, 3), diff(9, 10, 10)):
            for rows in ((diff(), packet, snapshot()), (snapshot(), diff(), packet)):
                self.unavailable(final(start(), *rows), "NON_ADVANCING")

    def test_g04_two_sides_atomic(self):
        engine = Replay(Config(2))
        rows = list(events(start(), snapshot(), diff(),
                           diff(11, 11, 10, b=[["99", "99"]], a=[["101", "-1"]])))
        for event in rows[:3]:
            published = engine.step(event)
        old_bids = engine.books[BTC].bids
        before = old_bids.copy()
        self.unavailable(engine.step(rows[3])["books"][BTC], "BAD_DATA")
        self.assertEqual(old_bids, before)
        self.assertEqual(published["books"][BTC]["features"]["B"], "4")
        self.unavailable(final(start(), snapshot(asks=[["101", "0"]])), "BAD_DATA")

    def test_g04_cross_checked_at_packet_boundary(self):
        # Bid 101 touches the previous best ask until the ask side is applied.
        valid = diff(b=[["101", "4"]], a=[["101", "0"], ["101.5", "1"]])
        self.assertEqual(final(start(), snapshot(), valid)["features"]["spread"], "0.5")
        for price in ("101", "101.01"):
            crossed = diff(b=[[price, "2"]])
            self.unavailable(final(start(), snapshot(), crossed), "CROSSED")
            self.unavailable(final(start(), crossed, diff(11, 11, 10, b=[[price, "0"]]),
                                   snapshot()), "CROSSED")
        self.unavailable(final(start(), snapshot(bids=[["103", "1"], ["98", "1"]])),
                         "CROSSED")

    def test_g05_replace_delete_sort_normalize(self):
        snap = snapshot(bids=[["9", "2"], ["010", "3.0"], ["8", "1"]],
                        asks=[["101", "1"], ["99.00", "0.01"]])
        change = diff(b=[["10.000", "1.2300"], ["9.0", "0.0"], ["8.5", "0"]])
        f = final(start(), snap, change)["features"]
        self.assertEqual(f, dict(bid="10", ask="99", spread="89", B="2.23", A="1.01",
                                 spread_bps="16330.27522936", imbalance="0.37654321"))
        self.unavailable(final(start(), snapshot(asks=[])), "INSUFFICIENT_DEPTH")
        self.unavailable(final(start(), snapshot(), diff(b=[["99", "0"], ["98", "0"]])),
                         "INSUFFICIENT_DEPTH")

    def test_g05_bad_levels_and_duplicates(self):
        invalid = [None, 42, [42], {"1": "2"}, [["1"]], [["1", "2", "3"]],
                   [["1", "3"], ["01.00", "2"]], [[1, "1"]], [["1", True]],
                   [["0", "1"]], [["-1", "1"]], [["99", "-1"]], [["99", "NaN"]],
                   [["99", "Infinity"]], [["1e2", "1"]], [["99", " 1"]], [["99", "а"]]]
        for rows in invalid:
            with self.subTest(rows=rows):
                self.unavailable(final(start(), diff(a=rows)), "BAD_DATA")
                self.unavailable(final(start(), snapshot(bids=rows)), "BAD_DATA")
        self.unavailable(final(start(), snapshot(bids=[["1", "0"]])), "BAD_DATA")

    def test_g05_ids_required_types_and_ranges(self):
        for item in (diff(0), diff(11, 10), diff(previous=-1), diff(True, 10),
                     diff(1, False), diff(previous=True), diff(E=True), diff(T="1"),
                     diff(unknown=[]), snapshot(lastUpdateId=False), snapshot(lastUpdateId=0),
                     snapshot(lastUpdateId=3.0)):
            self.unavailable(final(start(), item), "BAD_DATA")
        for item, keys in [(diff(), ("U", "u", "pu", "a", "b")),
                           (snapshot(), ("lastUpdateId", "bids", "asks"))]:
            for key in keys:
                self.unavailable(final(start(), {k: v for k, v in item.items() if k != key}),
                                 "BAD_DATA")

    def test_g05_exact_round_half_even_and_no_negative_zero(self):
        # ask+bid = 4e12, B+A = 2e8. Halfway cases at 0.5, 1.5, 2.5 and 3.5 ulps.
        for delta, expected in ((1, "00000000"), (3, "00000002"),
                                (5, "00000002"), (7, "00000004")):
            d = Decimal(delta) / 2
            snap = snapshot(bids=[[str(2 * 10**12 - d), str(10**8 - d)]],
                            asks=[[str(2 * 10**12 + d), str(10**8 + d)]])
            f = final(start(), snap, diff(), levels=1)["features"]
            self.assertEqual(f["spread_bps"], "0." + expected)
            self.assertEqual(f["imbalance"], ("0." if delta == 1 else "-0.") + expected)

    def test_g05_wide_values_against_decimal(self):
        bid = "123456789012345678901234567890.00000000000000000001"
        ask = "123456789012345678901234567890.00000000000000000002"
        b = "7890123456789012345678901234567890.1234567890123456789"
        a = "2034567890123456789012345678901234.9876543210987654321"
        snap = snapshot(bids=[[bid, b], ["3", "0.0000000000000000001"]],
                        asks=[[ask, a], ["123456789012345678901234567891", "2"]])
        f = final(start(), diff(), snap)["features"]
        with localcontext() as ctx:
            ctx.prec = 150
            buy = Decimal(b) + Decimal("0.0000000000000000001")
            sell = Decimal(a) + 2
            imbalance = ((buy - sell) / (buy + sell)).quantize(Decimal("1e-8"),
                                                              rounding=ROUND_HALF_EVEN)
            self.assertEqual(f, dict(bid=bid, ask=ask, spread="0.00000000000000000001",
                                     A=str(sell), B=str(buy).rstrip("0"), imbalance=str(imbalance),
                                     spread_bps="0.00000000"))

    def test_g05_decimal_oracle_all_depths(self):
        # Known best-first price ladders. Supply them in different permutations.
        buys = [("9.99", "1.25"), ("9.7", "0.5"), ("9", "8"), ("8", "17"), ("1", "1.001")]
        sells = [("10.03", "5"), ("11", "2.7"), ("13", "3"), ("15", "21"), ("100", "9")]
        snap = snapshot(bids=[list(buys[i]) for i in (0, 3, 4, 2, 1)],
                        asks=[list(sells[i]) for i in (4, 1, 0, 2, 3)])
        with localcontext() as ctx:
            ctx.prec = 100
            ctx.rounding = ROUND_HALF_EVEN
            for n in range(1, 6):
                b = sum(Decimal(q) for _, q in buys[:n])
                a = sum(Decimal(q) for _, q in sells[:n])
                spread_bps = Decimal("800") / Decimal("20.02")
                output = final(start(), snap, diff(), levels=n)["features"]
                self.assertEqual(output, dict(bid="9.99", ask="10.03", spread="0.04",
                                              B=str(b.normalize()), A=str(a.normalize()),
                                              spread_bps=f"{spread_bps:.8f}",
                                              imbalance=f"{(b-a)/(b+a):.8f}"))

    def test_g06_reveal_known_depth_and_keep_fixed_boundaries(self):
        snap = snapshot(bids=[["99", "2"], ["98", "3"], ["97", "4"]],
                        asks=[["101", "1"], ["102", "3"], ["103", "5"]])
        rows = [start(), snap, diff(b=[["99", "0"]], a=[["101", "0"]])]
        f = final(*rows)["features"]
        self.assertEqual((f["bid"], f["ask"], f["B"], f["A"]), ("98", "102", "7", "8"))
        # Deleting a boundary never moves it inward.
        restore = [start(), snap, diff(b=[["97", "0"]], a=[["103", "0"]]),
                   diff(11, 11, 10, b=[["97", "8"], ["98", "0"]],
                        a=[["103", "7"], ["102", "0"]])]
        f = final(*restore)["features"]
        self.assertEqual((f["B"], f["A"]), ("10", "8"))

    def test_g06_unknown_depth_is_validated_but_never_fills(self):
        for side, shallow, deep in (("b", "99", "97.9"), ("a", "102", "102.01")):
            outside = diff(**{side: [[deep, "100"]]})
            self.unavailable(final(start(), snapshot(), outside,
                                   diff(11, 11, 10, **{side: [[shallow, "0"]]})),
                             "INSUFFICIENT_DEPTH")
            self.unavailable(final(start(), snapshot(), diff(**{side: [[deep, "-1"]]})),
                             "BAD_DATA")
        self.unavailable(final(start(), snapshot(bids=[["99", "1"]])), "INSUFFICIENT_DEPTH")

    def test_g07_shared_connection_and_sticky_first_reason(self):
        opening = []
        for symbol, connection in ((BTC, "A"), (ETH, "A"), (SOL, "B")):
            opening.extend((start(connection, s=symbol), snapshot(s=symbol), diff(s=symbol)))
        outputs = run(*opening, diff(11, 11, 1), dict(op="disconnect", c="A"),
                      diff(s=ETH), snapshot(s=ETH), start(s=ETH))
        reference = outputs[8]["books"]
        gap = outputs[9]["books"]
        self.unavailable(gap[BTC], "PU_GAP")
        self.assertEqual(gap[ETH], reference[ETH])
        for output in outputs[10:]:
            books = output["books"]
            self.unavailable(books[BTC], "PU_GAP")
            self.unavailable(books[ETH], "DISCONNECT")
            self.assertEqual(books[SOL], reference[SOL])

    def test_g07_resync_and_late_data(self):
        prefix = [start(), diff(b=[["99", "777"]]), dict(op="disconnect", c="A"),
                  start("B", g=2), snapshot(), diff(), start(), snapshot(g=2)]
        out = run(*prefix, diff(g=2, ms=50), diff(ms=540), start("B", g=2, ms=541),
                  snapshot(ms=550), diff(g=2, ms=551))
        for i in (4, 5, 6, 9, 11):
            self.assertEqual(out[i]["action"], "IGNORED_OLD")
        self.unavailable(out[7]["books"][BTC], status="WAIT_BRIDGE")
        current = out[8]["books"][BTC]
        self.assertEqual((current["features"]["B"], current["available_seq"]), ("4", 9))
        self.assertEqual(out[9]["books"][BTC], current)
        self.assertEqual(out[10]["books"][BTC], current)
        self.assertEqual(out[10]["action"], "IGNORED_REPEAT")
        self.unavailable(out[11]["books"][BTC], "STALE")
        self.unavailable(out[12]["books"][BTC], "STALE")

    def test_g07_all_symbols_and_rebinding(self):
        pairs = (BTC, ETH, SOL, "BNBUSDT", "XRPUSDT", "ADAUSDT", "LINKUSDT", "DOGEUSDT")
        rows = [start(s=symbol) for symbol in pairs]
        rows.extend((start("B", g=3), diff(g=3), snapshot(g=3),
                     dict(op="disconnect", c="A")))
        books = run(*rows)[-1]["books"]
        self.assertEqual(set(books), set(pairs))
        self.assertEqual(books[BTC]["status"], "SYNCED")
        for symbol in pairs[1:]:
            self.unavailable(books[symbol], "DISCONNECT")

    def test_g08_queue_limit(self):
        queue = [start(), diff(), diff(11, 11, 10), diff(12, 12, 11)]
        self.assertEqual(final(*queue, snapshot())["u"], 12)
        self.unavailable(final(*queue, diff(13, 13, 12), snapshot()), "BUFFER_LIMIT")
        self.unavailable(final(*queue[:3], buffer_limit=1), "BUFFER_LIMIT")

    def test_g08_book_limit_after_complete_update(self):
        five = [[str(i), "1"] for i in range(95, 100)]
        snap = snapshot(bids=five)
        self.assertEqual(final(start(), snap, diff())["u"], 10)
        self.unavailable(final(start(), snapshot(bids=five + [["94", "2"]])), "BOOK_LIMIT")
        self.unavailable(final(start(), snap, diff(b=[["100", "3"]])), "BOOK_LIMIT")
        swap = diff(b=[["100", "3"], ["95", "0"]])
        self.assertEqual(final(start(), snap, swap)["features"]["bid"], "100")
        self.unavailable(final(start(), snapshot(), diff(a=[["100.5", "2"]]), book_limit=2),
                         "BOOK_LIMIT")

    def test_g08_timeout_checks_all_books_before_dispatch(self):
        out = run(start(), start(s=ETH), snapshot(s=ETH, ms=999),
                  start("B", s=SOL, ms=1000))
        self.unavailable(out[2]["books"][BTC], status="BUFFERING")
        self.unavailable(out[2]["books"][ETH], status="WAIT_BRIDGE")
        for symbol in (BTC, ETH):
            self.unavailable(out[3]["books"][symbol], "SYNC_TIMEOUT")
        self.unavailable(final(start(ms=30), diff(ms=34), snapshot(ms=35),
                               sync_timeout_ms=5), "SYNC_TIMEOUT")
        self.unavailable(final(start(), dict(op="tick", ms=1000)), "SYNC_TIMEOUT")

    def test_g08_stale_exact_edge_and_late_snapshot(self):
        out = run(start(), diff(ms=1), snapshot(ms=500), diff(11, 11, 10, ms=501))
        self.assertEqual(out[2]["books"][BTC]["last_diff_ms"], 1)
        self.unavailable(out[3]["books"][BTC], "STALE")
        self.unavailable(final(start(), diff(ms=1), snapshot(ms=501)), "STALE")
        out = run(start(), diff(), diff(11, 11, 10, ms=499), snapshot(ms=510),
                  dict(op="tick", ms=998), start(s=ETH, ms=999))
        self.assertEqual(out[3]["books"][BTC]["last_diff_ms"], 499)
        self.assertEqual(out[4]["books"][BTC], out[3]["books"][BTC])
        self.unavailable(out[5]["books"][BTC], "STALE")

    def test_g08_input_limits_are_inclusive(self):
        single = lines(start())
        ok = cli(single, "--max-line-bytes", str(len(single)))
        fail = cli(single, "--max-line-bytes", str(len(single) - 1))
        self.assertEqual(ok.returncode, 0)
        self.assertNotEqual(fail.returncode, 0)
        self.assertIn(b"line 1", fail.stderr)
        size = "1" * 64
        self.assertEqual(final(start(), snapshot(), diff(b=[["99", size]]))["status"], "SYNCED")
        self.unavailable(final(start(), snapshot(), diff(b=[["99", size + "1"]])), "BAD_DATA")
        self.unavailable(final(start(), snapshot(), max_decimal_chars=2), "BAD_DATA")

    def test_g08_cli_limits_take_effect(self):
        cases = [
            ("--sync-timeout-ms", 9, [start(), snapshot(ms=9)], "SYNC_TIMEOUT"),
            ("--stale-ms", 2, [start(), diff(), snapshot(ms=2)], "STALE"),
            ("--buffer-limit", 1, [start(), diff(), diff(11, 11, 10)], "BUFFER_LIMIT"),
            ("--book-limit", 2, [start(), snapshot(), diff(a=[["101.1", "1"]])], "BOOK_LIMIT"),
            ("--max-decimal-chars", 2, [start(), snapshot()], "BAD_DATA"),
        ]
        for flag, limit, rows, expected in cases:
            with self.subTest(flag=flag):
                result = cli(lines(*rows), flag, str(limit))
                self.assertEqual((result.returncode, result.stderr), (0, b""))
                self.unavailable(json.loads(result.stdout.splitlines()[-1])["books"][BTC],
                                 expected)

    def test_g09_each_prefix_and_changed_future(self):
        whole = cli()
        self.assertEqual(whole.returncode, 0)
        source = FIXTURE.splitlines(keepends=True)
        reference = whole.stdout.splitlines(keepends=True)
        for k in range(1, 13):
            prefix = b"".join(source[:k])
            expected = b"".join(reference[:k])
            cut = cli(prefix)
            self.assertEqual((cut.returncode, cut.stdout), (0, expected))
            replacement = lines(dict(op="tick", seq=k + 1, ms=2000))
            changed = cli(prefix + replacement)
            self.assertEqual(changed.returncode, 0)
            self.assertEqual(changed.stdout.splitlines(keepends=True)[:k], reference[:k])

    def test_g09_ties_clock_order_and_diagnostics(self):
        rows = [start(), diff(E=500, T=450, b=[["99", "17"]]),
                diff(11, 12, 10, E=420, T=410, b=[["99", "1"]]),
                snapshot(seq=8), dict(op="tick", seq=12)]
        out = run(*rows)
        old = out[1]["books"][BTC]
        self.assertEqual(old["diagnostics"], {"seq": 2, "E": 500, "T": 450})
        self.unavailable(old, status="BUFFERING")
        book = out[-1]["books"][BTC]
        self.assertEqual(book["diagnostics"], {"seq": 3, "E": 420, "T": 410})
        self.assertEqual((book["available_seq"], book["u"], book["features"]["B"]),
                         (8, 12, "2"))
        self.assertEqual([o["seq"] for o in out], [1, 2, 3, 8, 12])
        self.assertEqual(book["last_diff_ms"], 0)

    def test_g09_empty_state_and_independent_outputs(self):
        engine = Replay(Config(2))
        source = list(events(start(), diff(), snapshot(), dict(op="tick")))
        engine.step(source[0])
        engine.step(source[1])
        out = engine.step(source[2])
        out["books"][BTC]["features"]["B"] = "999"
        self.assertEqual(engine.step(source[3])["books"][BTC]["features"]["B"], "4")
        self.assertEqual(run(dict(op="tick"))[0]["books"], {})
        self.assertEqual(run(start(), snapshot(), diff()), run(start(), snapshot(), diff()))

    def test_g10_stable_json_bytes_and_digest(self):
        left, right = cli(), cli()
        for result in (left, right):
            self.assertEqual((result.returncode, result.stderr), (0, b""))
            self.assertEqual(result.stdout.count(b"\n"), 12)
            self.assertNotIn(b"\r", result.stdout)
            self.assertTrue(result.stdout.endswith(b"\n"))
            for line in result.stdout.splitlines():
                self.assertEqual(json.dumps(json.loads(line), sort_keys=True,
                                            separators=(",", ":")).encode(), line)
        self.assertEqual(left.stdout, right.stdout)
        self.assertEqual(hashlib.sha256(left.stdout).digest(), hashlib.sha256(right.stdout).digest())

    def test_g10_fatal_records_stop_at_line(self):
        wrong = [b"{", b"\xff\n", b"\n", b'{"a":NaN}', b'{"op":"a","op":"b"}',
                 b"null", b"[]"]
        for row in (start(s="OTHER"), start(c=" "), start(g=True), start(g=0),
                    start(seq=1), start(seq=False), start(ms=0), start(ms=True),
                    start(ms=1.5), diff(g=2), snapshot(s=ETH), diff(s=None), diff(g=None),
                    dict(op="unknown"), dict(op="tick", s=BTC), dict(op="disconnect", c=None)):
            wrong.append(lines(row | {"seq": row.get("seq", 2), "ms": row.get("ms", 2)}))
        for bad in wrong:
            with self.subTest(bad=bad):
                result = cli(lines(start(ms=1)) + bad.rstrip(b"\n") + b"\n" +
                             lines(dict(op="tick", ms=4, seq=4)))
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(b"line 2", result.stderr)
                self.assertNotIn(b"Traceback", result.stderr)
                self.assertEqual(result.stdout.count(b"\n"), 1)
        for row in (diff(), snapshot()):
            result = cli(lines(row))
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(b"line 1", result.stderr)
            self.assertEqual(result.stdout, b"")

    def test_g10_bad_options_and_disconnected_id(self):
        for opt in ("--buffer-limit", "--book-limit", "--sync-timeout-ms", "--stale-ms",
                    "--max-line-bytes", "--max-decimal-chars", "--levels"):
            result = cli(FIXTURE, opt, "0")
            self.assertNotEqual(result.returncode, 0)
            self.assertTrue(result.stderr)
            self.assertEqual(result.stdout, b"")
        invalid = cli(lines(start(), dict(op="disconnect", c="A"), start(g=2)))
        self.assertNotEqual(invalid.returncode, 0)
        self.assertIn(b"line 3", invalid.stderr)

    def test_g10_recoverable_market_errors_and_extra_snapshot(self):
        for first in ((snapshot(),), (snapshot(), diff())):
            result = cli(lines(start(), *first, snapshot(), diff(), start("B", g=2)))
            self.assertEqual((result.returncode, result.stderr), (0, b""))
            books = [json.loads(row)["books"][BTC] for row in result.stdout.splitlines()]
            self.unavailable(books[-3], "EXTRA_SNAPSHOT")
            self.unavailable(books[-2], "EXTRA_SNAPSHOT")
            self.unavailable(books[-1], status="BUFFERING")
        result = cli(lines(start(), diff(u=False), dict(op="tick")))
        self.assertEqual((result.returncode, result.stderr), (0, b""))
        self.unavailable(json.loads(result.stdout.splitlines()[-1])["books"][BTC], "BAD_DATA")


if __name__ == "__main__":
    unittest.main()
