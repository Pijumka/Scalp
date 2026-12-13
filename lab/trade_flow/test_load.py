"""Synthetic G3-09 benchmark. Metrics never enter cards or persisted metadata."""
import json
from pathlib import Path
import resource
import sys
import tempfile
import time
import unittest

from lab.trade_flow.archive import record, show, verify
from lab.trade_flow.test_flow import SECOND, encode, event, trade, values


def measure():
    with tempfile.TemporaryDirectory() as tmp:
        run = Path(tmp)/"run"
        source = Path(tmp)/"input.jsonl"
        with source.open("wb") as stream:
            stream.write(encode(event(1, 0, "OPEN", {"connection_id": "A"})))
            seq = 1
            for n in range(1, 100_001):
                t = n * (SECOND // 100)
                seq += 1
                sale = n % 2 == 0
                packet = trade(n, q="1" if sale else "2", m=sale)
                stream.write(encode(event(seq, t, "TRADE", packet)))
                if n % 10_000 == 0:
                    seq += 1
                    stream.write(encode(event(seq, t, "DECISION", {"decision_id": f"D{n}"})))
        start = time.perf_counter()
        with source.open("rb") as stream:
            diagnostics = record(stream, run)
        middle = time.perf_counter()
        verified = verify(run)
        end = time.perf_counter()
        for n in range(10_000, 100_001, 10_000):
            card = json.loads(show(run, f"D{n}"))
            if card["cvd"] != str(n//2) or values(card, 30) != (
                    3000, "3000", "1500", "1500", "300000", "150000", "150000"):
                raise AssertionError(f"window or CVD mismatch at {n}")
        symbol = diagnostics["symbols"]["BTCUSDT"]
        files = [p for p in run.rglob("*") if p.is_file()]
        return dict(rows=seq, accepted=symbol["events"]["accepted"],
                    peak=symbol["peak_queue"], queued=symbol["queued"],
                    expired=symbol["events"]["expired_30s"], cvd=symbol["cvd"],
                    verify=diagnostics == verified, decisions=verified["decisions"],
                    record_s=round(middle-start, 6), verify_s=round(end-middle, 6),
                    peak_rss_KiB=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    journal_bytes=source.stat().st_size,
                    run_bytes=sum(f.stat().st_size for f in files),
                    allocated_bytes=sum(f.stat().st_blocks * 512 for f in files))


class Load(unittest.TestCase):
    def test_09_one_hundred_thousand(self):
        result = measure()
        print(json.dumps(result, sort_keys=True), file=sys.stderr)
        self.assertEqual((result["rows"], result["accepted"], result["decisions"]),
                         (100011, 100000, 10))
        self.assertEqual((result["peak"], result["queued"], result["expired"]),
                         (3000, 3000, 97000))
        self.assertEqual(result["cvd"], "50000")
        self.assertTrue(result["verify"])
        self.assertGreater(result["run_bytes"], result["journal_bytes"])


if __name__ == "__main__":
    unittest.main()
