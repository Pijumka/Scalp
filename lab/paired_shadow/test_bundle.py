"""Offline release/format checks, falsification attempts and CLI replay."""
from contextlib import redirect_stdout, redirect_stderr
from io import StringIO
from pathlib import Path
import sys
import tempfile
from unittest.mock import patch

from lab.paired_shadow import bundle
from lab.paired_shadow.__main__ import main
from lab.paired_shadow.replay import replay
from lab.paired_shadow.schema import HERE, H, PIN, PROTOCOL, pack, parse
from lab.paired_shadow.synthetic import book, encode, fixtures, ready, rest, scan
from lab.paired_shadow.test_causal import Offline


def reseal(folder):
    manifest = pack({k: bundle.digest((folder/k).read_bytes())
                     for k in bundle.FILES | bundle.MEASUREMENTS})
    (folder/bundle.MANIFEST).write_bytes(manifest)
    (folder/"COMPLETE").write_bytes(pack(dict(sha256=bundle.digest(manifest))))


class Release(Offline):
    def setUp(self):
        super().setUp()
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.folder = self.root / "run"
        self.raw = (HERE / "fixtures/C1-C6.jsonl").read_bytes()
        self.stdout = self.enterContext(redirect_stdout(StringIO()))
        self.stderr = self.enterContext(redirect_stderr(StringIO()))

    def test_01_registered_imports_profile_and_socket_guard(self):
        locked = parse(bundle.version())
        self.assertEqual(("G4.1a", "1.0.1", "1.0.0"),
                         (locked["release"], locked["version"], locked["protocol_version"]))
        self.assertEqual(PIN, locked["protocol_sha256"])
        self.assertEqual(H["modules"], locked["dependencies"])
        self.assertEqual(("H01-OBI5-v1", False, False), (H["id"], H["network"], H["eligible"]))
        with self.assertRaises(PermissionError):
            sys.audit("socket.__new__", None)
        with patch.object(bundle, "create", side_effect=lambda *a: sys.audit("socket.connect", None)):
            self.assertNotEqual(0, main(["demo", "--out", str(self.folder)]))
        self.assertIn("offline G4.1", self.stderr.getvalue())
        with self.assertRaises(ValueError):
            bundle.create(self.folder, self.raw, PROTOCOL.replace(b'"threshold": 0', b'"threshold": 1'))
        self.assertFalse((self.folder/"COMPLETE").exists())

    def test_01_invalid_json_types_and_order(self):
        journal = encode([*book(), scan(), ready(), rest()])
        for old, new in [(b'"seq":1', b'"seq":0'), (b'"seq":2', b'"seq":1'),
                         (b'"seq":3', b'"seq":4'), (b'"boot_id":"lab"', b'"boot_id":"other"'),
                         (b'"mono_ns":86399910000000', b'"mono_ns":1'),
                         (b'"run_id":"synthetic"', b'"run_id":"other"'),
                         (b'"p":100', b'"p":1,"p":100'), (b'"p":100', b'"p":true'),
                         (b'"bid":99.98', b'"bid":1e9999'), (b'"atr":1', b'"atr":NaN'),
                         (b'"buy":0.6', b'"buy":Infinity'), (b'"seq":2', b'"seq":2.0'),
                         (b'"ask":100.02', b'"ask":100.02,"r":3'), (b'"u":11', b'"u":true'),
                         (b'"1.2"', b'1.2'), (b'"trusted":true', b'"trusted":1'),
                         (b'"request_boot":"lab"', b'"request_boot":"other"')]:
            with self.subTest(old=old, new=new):
                self.assertIn(old, journal)
                with self.assertRaises(ValueError):
                    replay(journal.replace(old, new, 1))
        for bad in (b"", b"\xff", b"\n"+journal, journal[:-3]):
            with self.assertRaises(ValueError):
                replay(bad)

    def test_09_repeat_reopen_show_no_execution_and_verify(self):
        other = self.root / "second"
        self.assertEqual(0, main(["demo", "--out", str(self.folder)]))
        self.assertEqual(0, main(["replay", "--input", str(self.folder/"journal.jsonl"),
                                  "--protocol", str(HERE/"protocol.json"), "--out", str(other)]))
        for name in bundle.FILES:
            self.assertEqual((self.folder/name).read_bytes(), (other/name).read_bytes(), name)
        self.assertEqual(0, main(["verify", "--run", str(other)]))
        self.assertNotEqual(0, main(["demo", "--out", str(self.folder)]))
        with patch.object(bundle, "calculate", side_effect=AssertionError):
            self.assertEqual(0, main(["show", "--run", str(self.folder), "--id", "C3"]))
            self.assertIn('"reason":"BALANCED"', self.stdout.getvalue())
            self.assertIn('"reason":"TARGET"', self.stdout.getvalue())
            self.assertNotEqual(0, main(["show", "--run", str(other), "--id", "C88"]))
            self.assertEqual(bundle.show(other, "C3"), bundle.show(self.folder, "C3"))

    def test_09_manifest_replacement_does_not_authorize_mutations(self):
        bundle.create(self.folder, self.raw, PROTOCOL)
        for name, old, new in [
            ("cards.jsonl", b"BALANCED", b"ALIGNED"), ("outcomes.jsonl", b"C3", b"C9"),
            ("pairs.jsonl", b'"id":"C1"', b'"id":"C2"'),
            ("summary.json", b'"K":4', b'"K":7'), ("version.json", b"1.0.1", b"1.0.0"),
            ("journal.jsonl", b'"T":1767225599918', b'"T":1'),
            ("fee_pairs.jsonl", b'"included":true', b'"included":false'),
            ("delayed_outcomes.jsonl", b'"id":"C1"', b'"id":"C3"')]:
            with self.subTest(name=name):
                f = self.folder/name
                orig = f.read_bytes()
                self.assertIn(old, orig)
                f.write_bytes(orig.replace(old, new, 1))
                reseal(self.folder)
                self.assertNotEqual(0, main(["verify", "--run", str(self.folder)]))
                f.write_bytes(orig)
        reseal(self.folder)
        self.assertEqual(0, main(["verify", "--run", str(self.folder)]))

    def test_09_truncate_extra_rows_extra_files_missing_file(self):
        bundle.create(self.folder, self.raw, PROTOCOL)
        for name in ("cards.jsonl", "journal.jsonl", "pairs.jsonl"):
            f = self.folder/name
            original = f.read_bytes()
            for change in (original[:-20], original[:original[:-1].rfind(b"\n")+1],
                           original+original.splitlines()[0]+b"\n"):
                f.write_bytes(change)
                reseal(self.folder)
                self.assertNotEqual(0, main(["verify", "--run", str(self.folder)]))
            f.write_bytes(original)
        reseal(self.folder)
        extra = self.folder/"unexpected"
        extra.touch()
        self.assertNotEqual(0, main(["verify", "--run", str(self.folder)]))
        extra.unlink()
        (self.folder/"COMPLETE").unlink()
        self.assertNotEqual(0, main(["verify", "--run", str(self.folder)]))

    def test_09_failing_write_and_cutoff_saved_before_failure(self):
        original = bundle.write

        def fail(name, raw):
            if name.name == "summary.json":
                raise OSError("simulated disk full")
            original(name, raw)

        with patch.object(bundle, "write", side_effect=fail):
            self.assertNotEqual(0, main(["demo", "--out", str(self.folder)]))
        self.assertFalse((self.folder/"COMPLETE").exists())
        self.assertNotEqual(0, main(["verify", "--run", str(self.folder)]))
        broken = self.root / "broken"
        with self.assertRaises(ValueError):
            bundle.create(broken, encode(book()+[scan()])+b"{", PROTOCOL)
        self.assertEqual("C1", parse((broken/"cards.jsonl").read_bytes())["id"])
        self.assertFalse((broken/"COMPLETE").exists())

    def test_10_fixture_provenance(self):
        for name, expected in fixtures().items():
            self.assertEqual(expected, (HERE/"fixtures"/(name+".jsonl")).read_bytes())

    def replay_copy(self, raw):
        source = self.root / "copy.jsonl"
        source.write_bytes(raw)
        return main(["replay", "--input", str(source), "--protocol", str(HERE/"protocol.json"),
                     "--out", str(self.folder)])

    def assert_complete(self, raw):
        self.assertEqual(0, self.replay_copy(raw), self.stderr.getvalue())
        self.assertTrue((self.folder/"COMPLETE").is_file())
        self.assertEqual(0, main(["verify", "--run", str(self.folder)]))
        return parse((self.folder/"summary.json").read_bytes())

    def assert_bad_clock(self, raw, expected):
        with redirect_stderr(StringIO()) as errors:
            self.assertNotEqual(0, self.replay_copy(raw))
        self.assertIn(expected, errors.getvalue())
        self.assertFalse((self.folder/"COMPLETE").exists())
        self.assertNotEqual(0, main(["verify", "--run", str(self.folder)]))

        # A rehashed journal inside a complete current-version run must also fail
        # through schema validation, not just because an artifact is missing.
        self.folder = self.root / (self.folder.name + "-sealed")
        self.assert_complete(self.raw)
        (self.folder/"journal.jsonl").write_bytes(raw)
        reseal(self.folder)
        with redirect_stderr(StringIO()) as errors:
            self.assertNotEqual(0, main(["verify", "--run", str(self.folder)]))
        self.assertIn(expected, errors.getvalue())

    def test_11_ready_before_own_utc(self):
        rows = list(map(parse, self.raw.splitlines()))
        rows[11]["data"]["hi"] = 1767225900000
        rows[12]["data"]["q"]["ts"] = 1767225900005
        self.assert_bad_clock(bundle.jsonl(rows), "line 12: READY hi < utc_ms")

    def test_11_trusted_scan_future_request(self):
        rows = list(map(parse, self.raw.splitlines()))
        rows[10]["data"]["bar_request_lower"] = 1767225960000
        self.assert_bad_clock(bundle.jsonl(rows), "line 11: SCAN bar_request_lower > hi")

    def test_11_control_pre_signal_then_drift(self):
        rows = list(map(parse, self.raw.splitlines()))
        rows[12]["data"]["q"]["ts"] = 1767225900005
        s = self.assert_complete(bundle.jsonl(rows))
        c2 = parse((self.folder/"outcomes.jsonl").read_bytes().splitlines()[1])
        self.assertEqual([[13, "PRE_SIGNAL_QUOTE"]], c2["waits"])
        self.assertEqual((14, ["PRICE_DRIFT"]), (c2["price_seq"], c2["reasons"]))
        self.assertEqual(4, s["holdout"]["all"]["K"])
        self.assertAlmostEqual(-.558081601194, s["primary_R"], delta=1e-12)

    def test_11_utc_bounds_minus_equal_plus_one_ms(self):
        for kind in ("READY", "SCAN"):
            for delta in (-1, 0, 1):
                with self.subTest(kind=kind, delta=delta):
                    self.folder = self.root / f"{kind}-{delta}"
                    rows = list(map(parse, self.raw.splitlines()))
                    if kind == "READY":
                        r = rows[11]
                        r["data"]["hi"] = r["utc_ms"] + delta
                        bad = delta < 0
                        message = "line 12: READY hi < utc_ms"
                    else:
                        # Keep request > closed bar even on the -1 ms side.
                        d = rows[10]["data"]
                        d["hi"] += 5
                        d["bar_request_lower"] = d["hi"] + delta
                        bad = delta > 0
                        message = "line 11: SCAN bar_request_lower > hi"
                    if bad:
                        self.assert_bad_clock(bundle.jsonl(rows), message)
                    else:
                        s = self.assert_complete(bundle.jsonl(rows))
                        self.assertEqual(4, s["holdout"]["all"]["K"])
                        self.assertAlmostEqual(-.244132070142, s["primary_R"], delta=1e-12)

    def test_11_untrusted_scan_stays_outside_pool(self):
        rows = list(map(parse, self.raw.splitlines()[:11]))
        rows[10]["data"].update(trusted=False, bar_request_lower=1767225960000)
        s = self.assert_complete(bundle.jsonl(rows))
        self.assertEqual(1, s["candidates"])
        self.assertEqual({"INVALID_INPUT_TIME": 1}, s["outside_reasons"])

    def test_11_unchanged_original_summaries_and_stresses(self):
        expected = {
            "C1-C6": (4, 6, -.2441320701416041,
                      "13638ee2c6a22a94bd0cb491b4673ccf239112d97d88f8186a10a740586c797b"),
            "short": (2, 2, 0,
                      "4e6b28e12b4d1a4ac87dc4a7aba8eac31e3e03ea338ec3c60f740898d4f4a429"),
            "blocks": (52, 55, .07785570308901768,
                       "85ed651a08f6cdba7edc6e1fc8b8b06493ad87936481d7ddabb20646343a49d3"),
        }
        for name, (k, n, effect, digest) in expected.items():
            with self.subTest(name=name):
                self.folder = self.root / name
                s = self.assert_complete((HERE/"fixtures"/(name+".jsonl")).read_bytes())
                a = s["holdout"]["all"]
                self.assertEqual((k, n), (a["K"], a["N"]))
                self.assertAlmostEqual(effect, s["primary_R"], delta=1e-12)
                self.assertEqual(digest, bundle.digest((self.folder/"summary.json").read_bytes()))
