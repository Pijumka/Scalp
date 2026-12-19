"""Independent acceptance from wire bytes, with a network tripwire."""
from base64 import b64decode
from contextlib import redirect_stdout, redirect_stderr
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch


class Tripwire:
    active = True

    def __init__(self):
        self.events = []

    def __call__(self, event, args):
        if self.active and event.startswith("socket."):
            self.events.append(event)
            raise AssertionError("offline test attempted "+event)


guard = Tripwire()
sys.addaudithook(guard)
from lab.joint_pilot import archive, collector, demo, protocol as p, __main__ as cli
guard.active = False


def http(data, feed, slot=0, iv=None):
    return next(d for d in data["deliveries"] if d.get("feed") == feed and
                d["slot"] == slot and d.get("interval") == iv)


def frames(data):
    return [d for d in data["deliveries"] if d["kind"] == "ws"]


def edit(d, func):
    obj = json.loads(d["body"])
    func(obj)
    d["body"] = json.dumps(obj)


def lines(path):
    return [json.loads(row) for row in path.read_bytes().splitlines()]


class Lab(unittest.TestCase):
    def setUp(self):
        guard.active = True
        self.addCleanup(setattr, guard, "active", False)
        self.addCleanup(self.assertEqual, guard.events, [])
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.data = demo.fixture()
        self.index = 0

    def sample(self, **kw):
        self.index += 1
        self.out = self.root/str(self.index)
        return demo.demo(self.out, self.data, **kw)

    def cli(self, *args):
        buf = StringIO()
        with redirect_stdout(buf), redirect_stderr(buf):
            code = cli.main(list(map(str, args)))
        return code, buf.getvalue()

    def raw(self):
        return lines(self.out/"raw.jsonl")

    def rewrite(self, rows):
        (self.out/"raw.jsonl").write_bytes(b"".join(map(p.pack, rows)))

    def reseal(self):
        manifest = p.pack({k: p.g2.sha((self.out/k).read_bytes()) for k in archive.ALL})
        (self.out/"manifest.json").write_bytes(manifest)
        (self.out/"SEALED").write_bytes(p.pack(dict(manifest=p.g2.sha(manifest))))


class Reference(Lab):
    def test_wire_minute(self):
        q = self.sample()
        self.assertEqual(p.pack(q), p.pack(archive.verify(self.out)))
        self.assertEqual(sha256((p.ROOT/"fixtures/minute.json").read_bytes()).hexdigest(),
                         "e518246f29ea0eb75c651e57c303626e01aa1919672e71c95395490aae2e595f")
        self.assertEqual((q["quality"], q["window_ns"], q["T_ms"]),
                         ("COMPLETE", 60_000_000_000, 1767225900000))
        self.assertFalse(q["eligible"])
        self.assertIsNone(q["effect_R"])
        cut = q["observe"]
        self.assertEqual((cut["u"], cut["age_ns"], cut["book_slot"], cut["premium_slot"]),
                         (1086, 129876544, 7, 0))
        self.assertEqual((cut["features"]["B"], cut["features"]["A"]), ("7", "10"))
        self.assertEqual((q["final"]["u"], q["final"]["features"]["B"]), (1240, "9"))
        raw = self.raw()
        rx = [r for r in raw if r["type"] in ("FRAME", "REPLY")]
        self.assertEqual(len(rx), 265)
        for r, d in zip(rx, self.data["deliveries"], strict=True):
            self.assertEqual(b64decode(r["data"]["body"]), d["body"].encode())
            self.assertEqual(r["mono_ns"], self.data["start_mono_ns"]+d["rx_ns"])
            self.assertEqual(r["hi"]-r["lo"], 4)
        links = lines(self.out/"links.jsonl")
        self.assertEqual(links[1]["action"], "BUFFERED")
        self.assertEqual(q["first_sync_ns"], 205000124)
        self.assertEqual([x["available_ns"] for x in links],
                         [d["available_ns"] for d in self.data["deliveries"]])
        row = next(x for x in links if x.get("u") == 1087)
        self.assertLess(row["receive"], cut["raw_seq"])
        self.assertGreater(row["publish"], cut["raw_seq"])
        self.assertEqual(row["rx_ns"], cut["at_ns"]-1)
        self.assertEqual(q["payload_bytes"]["diff"], sum(len(d["body"]) for d in frames(self.data)))
        self.assertEqual(q["counts"]["ticks"], 239)
        self.assertEqual(q["delivery_ns"]["max"], 5000123)
        requests = [r for r in raw if r["type"] == "REQUEST"]
        self.assertEqual(len(requests), 25)
        self.assertEqual(next(r["data"]["path"] for r in requests if r["data"]["name"] == "depth"),
                         "/fapi/v1/depth?symbol=BTCUSDT&limit=1000")

    def test_shift_across_hour(self):
        shift = 3300000
        self.data["start_utc_ms"] += shift
        self.data["start_mono_ns"] += 73
        for d in self.data["deliveries"]:
            obj = json.loads(d["body"])
            if d.get("feed") == "klines":
                delta = shift if d["interval"] == "5m" else 3600000
                d["endTime"] += delta
                for bar in obj:
                    bar[0] += delta
                    bar[6] += delta
            else:
                inner = obj.get("data", obj)
                for k in ("E", "T", "time", "nextFundingTime"):
                    if k in inner:
                        inner[k] += shift
                if "bidQty" in obj:
                    obj["bidQty"] = "8.1234567890123456789"
            d["body"] = json.dumps(obj)
        q = self.sample()
        self.assertEqual(q["quality"], "COMPLETE")
        self.assertEqual(q["T_ms"], 1767229200000)
        self.assertEqual(q["observe"]["close_5m"], q["observe"]["close_1h"])
        self.assertEqual(q["observe"]["rest"]["bookTicker"]["bidQty"], "8.1234567890123456789")
        archive.verify(self.out)

    def test_forecast_boundary(self):
        now = 1767225900000*p.MS - 22*p.SEC
        for ns, wait in ((now, 2*p.SEC), (now+1, 302*p.SEC-1)):
            self.assertEqual(p.plan(dict(utc_ns=ns, mono_ns=5))["forecast_ns"], 5+wait)

    def test_raw_only_immutable(self):
        self.sample()
        before = {f.name: f.stat().st_mtime_ns for f in self.out.iterdir()}
        with patch.object(demo, "fixture", side_effect=AssertionError):
            again = self.root/"again"
            archive.replay(self.out/"raw.jsonl", again)
            archive.verify(again)
            archive.verify(self.out)
            for k in archive.FIXED:
                self.assertEqual((again/k).read_bytes(), (self.out/k).read_bytes())
        self.assertEqual(before, {f.name: f.stat().st_mtime_ns for f in self.out.iterdir()})
        self.assertEqual(self.out.stat().st_mode & 0o777, 0o700)
        self.assertTrue(all(f.stat().st_mode & 0o777 == 0o600 for f in self.out.iterdir()))


class Timing(Lab):
    def test_receive_boundary(self):
        ws = frames(self.data)
        ws[84]["rx_ns"] = p.CUT-510000000
        for ns in (499999999, 500000000, 500000001):
            ws[85]["rx_ns"] = p.CUT-ns
            q = self.sample()
            self.assertEqual(q["observe"]["age_ns"], ns)
            self.assertEqual(q["losses"].get("DEPTH_RECEIPT_STALE", 0), int(ns >= 500000000))
            self.assertEqual(q["quality"] == "COMPLETE", ns < 500000000)

    def test_equal_or_late_dispatch(self):
        ws = frames(self.data)
        ws[86]["available_ns"] = p.CUT
        after = self.sample()["observe"]
        self.assertEqual(after["u"], 1086)
        original = collector.Pilot.call

        def delayed(pilot, at, func, *args):
            if args == ("OBSERVE",):
                # Insert dispatch after an already enqueued publication at the same instant.
                return original(pilot, at, original, pilot, at+lag, func, *args)
            return original(pilot, at, func, *args)

        with patch.object(collector.Pilot, "call", delayed):
            lag = 0
            self.assertEqual(self.sample()["observe"]["u"], 1087)
            lag = 60*p.MS
            ws[86]["available_ns"] += p.MS
            obs = self.sample()["observe"]
            self.assertEqual((obs["u"], obs["late_ns"]), (1086, lag))
            archive.verify(self.out)

    def test_future_and_sixth_level(self):
        first = self.sample()
        edit(frames(self.data)[200], lambda o: o["data"]["b"][1].__setitem__(1, "7"))
        changed = self.sample()
        self.assertEqual(first["observe"], changed["observe"])
        self.assertEqual(first["final"]["features"], changed["final"]["features"])
        self.assertNotEqual(first["final"]["book_sha256"], changed["final"]["book_sha256"])

    def test_bridge_gap_and_silence(self):
        for i, patch_data, why in ((0, {"U": 1001}, "BRIDGE_MISSED"),
                                   (1, {"pu": 999}, "PU_GAP"), (80, {"pu": 1}, "PU_GAP")):
            self.data = demo.fixture()
            edit(frames(self.data)[i], lambda o: o["data"].update(patch_data))
            q = self.sample()
            self.assertIn(why, q["losses"])
            self.assertIsNone(q["final"]["book_sha256"])
        self.data = demo.fixture()
        self.data["deliveries"] = [d for d in self.data["deliveries"]
                                   if d["kind"] != "ws" or d["rx_ns"] < p.SEC]
        q = self.sample()
        self.assertIn("STALE", q["losses"])
        self.assertGreater(q["longest_silence_ns"], 59*p.SEC)
        self.assertIsNone(q["observe"]["u"])
        self.assertEqual(archive.verify(self.out)["quality"], "INCOMPLETE")

    def test_buffer_exhaustion_and_partial_cut(self):
        http(self.data, "depth")["available_ns"] = 7*p.SEC
        for i, d in enumerate(frames(self.data)[:70]):
            d["rx_ns"] = d["available_ns"] = (120+i*90)*p.MS
        self.assertIn("BUFFER_LIMIT", self.sample()["losses"])
        self.data = demo.fixture()
        http(self.data, "klines", iv="1h")["available_ns"] = p.CUT+1
        q = self.sample()
        self.assertIsNone(q["observe"]["close_1h"])
        self.assertEqual(q["losses"]["SLICE_MISSING"], 1)
        self.assertIsNotNone(q["final"]["close_1h"])

    def test_both_rest_bounds(self):
        book = http(self.data, "bookTicker", 7)
        premium = http(self.data, "premiumIndex")
        for d in (book, premium):
            edit(d, lambda x: x.update(time=self.data["start_utc_ms"]+d["rx_ns"]//p.MS+2))
        self.assertEqual(self.sample()["quality"], "COMPLETE")
        for d in (book, premium):
            edit(d, lambda x: x.update(time=x["time"]+1))
        q = self.sample()
        self.assertIn("UNCONFIRMED_EXCHANGE_TIME", q["losses"])
        self.assertIn("FUNDING_AFTER_RECEIPT", q["losses"])
        self.assertIsNone(q["observe"]["book_slot"])
        self.assertIsNone(q["observe"]["premium_slot"])

    def test_stricter_projection(self):
        book = http(self.data, "bookTicker", 7)
        edit(book, lambda x: x.update(time=self.data["start_utc_ms"]+book["rx_ns"]//p.MS+4))

        class Clock(demo.VirtualClock):
            def sample(self):
                s = super().sample()
                if self.now()-self.zero == book["rx_ns"]:
                    return p.stamp(s["mono_ns"], s["utc_ns"], 0, 10000, 0)
                return s
        q = self.sample(clock=Clock(self.data))
        self.assertIn("UNCONFIRMED_EXCHANGE_TIME", q["losses"])
        row = next(x for x in lines(self.out/"links.jsonl") if x.get("rid") == "bookTicker.7")
        self.assertLess(row["upper"], row["receipt_hi"])

    def test_missed_busy_deadlines_and_timeout(self):
        self.data["deliveries"].remove(http(self.data, "premiumIndex", 1))
        book = http(self.data, "bookTicker")
        book["rx_ns"] = book["available_ns"] = 6*p.SEC
        http(self.data, "bookTicker", 3)["send_ns"] = 12*p.SEC
        late = http(self.data, "bookTicker", 3)
        late["available_ns"] = late["rx_ns"] = 13*p.SEC
        q = self.sample()
        self.assertEqual(q["losses"]["GET_TIMEOUT"], 1)
        self.assertEqual(q["losses"]["MISSED"], 3)
        self.assertEqual(q["counts"]["diff"], 240)
        code, result = self.cli("show", "--run", self.out)
        self.assertEqual(code, 1)
        self.assertIn("INCOMPLETE", result)
        self.assertEqual(self.cli("verify", "--run", self.out)[0], 1)

    def test_clock_at_edges_and_jump(self):
        for bad in (-1, 50001):
            self.data["max_error_us"] = bad
            q = self.sample()
            self.assertEqual(q["capture"], "CLOCK_UNCERTAIN")
            self.assertIsNone(q["dial_ns"])
        self.data["max_error_us"] = 50000
        self.assertEqual(self.sample()["quality"], "COMPLETE")

        class Clock(demo.VirtualClock):
            def sample(self):
                s = super().sample()
                if self.now()-self.zero == when:
                    return p.stamp(s["mono_ns"], s["utc_ns"]+jump, state, 0, 0)
                return s
        for when, state, jump in [(p.CUT, 1, 0), (p.WINDOW, 1, 0), (p.CUT, 0, p.SEC)]:
            q = self.sample(clock=Clock(self.data))
            self.assertIn("CLOCK_JUMP" if jump else "CLOCK_UNCERTAIN", q["losses"])
            self.assertIsNone(q["age_E_ns"])

    def test_untrusted_candle_start_and_age(self):
        target = http(self.data, "klines", iv="5m")["send_ns"]
        rx = frames(self.data)[0]["rx_ns"]

        class Clock(demo.VirtualClock):
            def sample(self):
                s = super().sample()
                if self.now()-self.zero in (target, rx):
                    return p.stamp(s["mono_ns"], s["utc_ns"], 1, 0, 0)
                return s
        q = self.sample(clock=Clock(self.data))
        self.assertIn("CLOCK_UNCERTAIN", q["losses"])
        link = next(x for x in lines(self.out/"links.jsonl") if x["name"] == "diff")
        self.assertIsNone(link["age_E_ns"])
        self.assertEqual(link["age_reason"], "CLOCK_UNCERTAIN")
        self.assertEqual(q["counts"]["klines_5m"], 0)
        self.assertNotIn("klines_5m.0", [r["data"]["rid"] for r in self.raw() if r["type"] == "REQUEST"])
        self.assertIsNone(q["observe"]["close_5m"])

    def test_bad_json_and_metadata(self):
        for text in ['{"k":true,"k":2}', '{"time":NaN}', '{"qty":1e9999}', '{"n":Infinity}',
                     '[]', '{}']:
            http(self.data, "bookTicker")["body"] = text
            self.assertIn("INVALID_BOOKTICKER", self.sample()["losses"])
        for invalid in [dict(symbol="ETHUSDT"), dict(st=2), dict(time=True),
                        dict(bidQty=12.3), dict(askPrice="0")]:
            self.data = demo.fixture()
            edit(http(self.data, "bookTicker"), lambda x: x.update(invalid))
            self.assertIn("INVALID_BOOKTICKER", self.sample()["losses"])
        with self.assertRaises(ValueError):
            p.decode("diff", b"\xff", None)

    def test_bad_candles(self):
        for corrupt in [lambda x: x.pop(), lambda x: x.append(x[-1]), lambda x: x.reverse(),
                        lambda x: x.__setitem__(41, x[42]), lambda x: x[-1].__setitem__(6, 1),
                        lambda x: x[0].__setitem__(8, True), lambda x: x[0].__setitem__(2, "50"),
                        lambda x: x[1].__setitem__(9, "1000"), lambda x: x[1].__setitem__(5, "-1")]:
            self.data = demo.fixture()
            edit(http(self.data, "klines", iv="5m"), corrupt)
            q = self.sample()
            self.assertIn("INVALID_KLINES_5M", q["losses"])
            self.assertIsNone(q["observe"]["close_5m"])
        self.data = demo.fixture()
        self.data["deliveries"].remove(http(self.data, "klines", iv="1h"))
        self.assertEqual(self.sample()["quality"], "INCOMPLETE")
