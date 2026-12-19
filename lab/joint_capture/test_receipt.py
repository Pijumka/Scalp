"""G4.2a. A packet cannot become younger or acquire more certainty in a queue."""
from lab.joint_capture import archive, synthetic
from lab.joint_capture.synthetic import T, control
from lab.joint_capture.test_joint import OfflineCase, change, item, read, retime


def delayed_book(ts, uncertainty=0):
    rows = list(control("J2"))
    change(rows, "book.3080", lambda xs: xs[0].update(time=T+ts))
    for stage in ("PREPARE", "PUBLISH"):
        row = item(rows, stage, "book.3080")
        retime(row, 3350)
        row["hi"] += uncertainty
        row["lo"] -= uncertainty
    return rows


def delayed_diff(case, buffered=False):
    rows = list(control(case))
    pub = item(rows, "PUBLISH", "diff.BTCUSDT-1")
    rows.remove(pub)
    retime(pub, -80)
    rows.insert(rows.index(item(rows, "BEGIN")), pub)
    if buffered:
        snap = item(rows, "PUBLISH", "snap.BTCUSDT-1")
        rows.remove(snap)
        retime(snap, -70)
        rows.insert(rows.index(item(rows, "BEGIN")), snap)
    return rows


class Receipts(OfflineCase):
    def incomplete(self, reason):
        self.assertIn(reason, self.losses)
        self.assertEqual("INCOMPLETE", self.quality["raw_coverage"])
        self.assertEqual("INCOMPLETE", self.quality["status"])
        self.assertIsNone(self.quality["effect_R"])
        self.assertTrue(archive.verify(self.folder).startswith("OK"))
        self.assertIn("INCOMPLETE", archive.show(self.folder, "C1"))

    def test_receipt_limits_uncertain_projection(self):
        self.capture(delayed_book(3170, 30), "J2")
        self.incomplete("UNCONFIRMED_EXCHANGE_TIME")
        packet = self.links[7]["sources"]["packet"]
        self.assertEqual((T+3150, T+3181), (packet["receipt_upper"], packet["projected_upper"]))
        self.assertIn([8, "UNCONFIRMED_EXCHANGE_TIME"], self.out[0]["waits"])
        self.assertNotEqual(8, self.out[0].get("price_seq"))
        self.assertIsNone(self.pairs[0]["r_A"])

    def test_receipt_exact_and_one_ms_over(self):
        self.capture(delayed_book(3150), "J2")
        self.assertFalse(self.losses)
        self.assertEqual(8, self.out[0]["price_seq"])
        self.assertEqual(1, self.quality["paired_holdout"]["K"])
        self.capture(delayed_book(3151), "J2")
        self.incomplete("UNCONFIRMED_EXCHANGE_TIME")
        self.assertEqual(0, self.quality["paired_holdout"]["K"])

    def test_projection_can_be_stricter(self):
        rows = delayed_book(3152)
        item(rows, "REPLY", "book.3080")["hi"] += 50
        self.capture(rows, "J2")
        self.incomplete("UNCONFIRMED_EXCHANGE_TIME")
        self.assertEqual(T+3151, self.journal[7]["data"]["confirmation_upper"])

    def test_future_exit_cannot_hit_target(self):
        rows = list(control("J2"))
        change(rows, "book.6080", lambda xs: xs[0].update(time=T+6151))
        for kind in ("PREPARE", "PUBLISH"):
            retime(item(rows, kind, "book.6080"), 6190)
        self.capture(rows, "J2")
        self.incomplete("UNCONFIRMED_EXCHANGE_TIME")
        self.assertEqual("OPEN", self.out[0]["state"])
        self.assertIsNone(self.pairs[0]["r_A"])

    def test_untrusted_book_receipt_or_preparation(self):
        for kind in ("REPLY", "PREPARE"):
            with self.subTest(stage=kind):
                rows = list(control("J2"))
                item(rows, kind, "book.3080")["trusted"] = False
                self.capture(rows, "J2")
                self.incomplete("CLOCK_UNCERTAIN")
                self.assertEqual("UNKNOWN", self.journal[7]["data"]["source"])
                self.assertIsNone(self.journal[7]["data"]["q"])
                self.assertNotEqual(8, self.out[0].get("price_seq"))

    def test_future_funding_cannot_age_into_validity(self):
        rows = list(control("J2"))
        change(rows, "fund.-300", lambda xs: xs[0].update(time=T+3000))
        self.capture(rows, "J2")
        self.incomplete("FUNDING_AFTER_RECEIPT")
        self.assertEqual(["FUNDING_STALE"], self.out[0]["reasons"])
        self.assertTrue(all(e["data"]["fund"] is None for e in self.journal if e["type"] == "REST"))
        self.assertEqual(4, self.links[7]["sources"]["funding"]["receive"])
        self.assertIsNone(self.pairs[0]["r_A"])

    def test_untrusted_funding_receipt(self):
        rows = list(control("J2"))
        item(rows, "REPLY", "fund.-300")["trusted"] = False
        self.capture(rows, "J2")
        self.incomplete("CLOCK_UNCERTAIN")
        self.assertIsNone(self.journal[7]["data"]["fund"])

    def test_funding_is_per_symbol(self):
        rows = list(synthetic.long_stream())
        change(rows, "fund.-300", lambda xs: xs[0].update(time=T-199))
        self.capture(rows, "long")
        self.incomplete("FUNDING_AFTER_RECEIPT")
        first = [e["data"] for e in self.journal if e["type"] == "REST"][:2]
        self.assertIsNone(first[0]["fund"])
        self.assertEqual(T-200, first[1]["fund"]["ts"])
        self.assertEqual(1, self.losses["FUNDING_AFTER_RECEIPT"])

    def test_profile_and_end_clock_are_checked_separately(self):
        for kind in ("PROFILE", "END"):
            with self.subTest(kind=kind):
                rows = list(control("J2"))
                item(rows, kind)["trusted"] = False
                self.capture(rows, "J2")
                self.incomplete("CLOCK_UNCERTAIN")
                self.assertEqual([kind], [e["event"] for e in read(self.folder, "losses")])

    def test_depth_receipt_499_and_500_ms(self):
        self.capture(delayed_diff("J5"), "J5")
        self.assertFalse(self.losses)
        self.assertEqual(0, self.quality["effect_R"])
        self.capture(delayed_diff("J4"), "J4")
        self.incomplete("DEPTH_RECEIPT_STALE")
        loss, = read(self.folder, "losses")
        self.assertEqual((500000000, 7, ["C1"]), (loss["age_ns"], loss["frame_raw"], loss["ids"]))
        self.assertEqual(180000000, self.cards[0]["age_ns"])  # Unchanged publication contract.

    def test_buffered_depth_keeps_frame_receipt(self):
        self.capture(delayed_diff("J4", True), "J4")
        self.incomplete("DEPTH_RECEIPT_STALE")
        self.assertTrue(any(x.get("g1", {}).get("action") == "BUFFERED" for x in self.links))
        self.assertEqual(500000000, read(self.folder, "losses")[0]["age_ns"])
