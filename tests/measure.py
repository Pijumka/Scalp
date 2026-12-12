"""Offline benchmark. Run with python3 -m tests.measure. No external market traffic."""
import json
import os
from pathlib import Path
import random
import resource
import sqlite3
import statistics
import tempfile
import time

from scalp_v011.execution import confirmation_wait_ms, quote_error
from scalp_v011.review import replay, status
from scalp_v011.rules import SYMBOLS
from scalp_v011.runner import Session
from scalp_v011.storage import encode, initialize
from .helpers import FakeClock, signal, tick


def sensitivity(margin, gap, trials=1000, defer=False):
    """Fixed 3 s polls, quote age = 30 ms transport + uniform time since last change."""
    rng = random.Random(101)
    ready = dict(ns=1000,hi=1000+margin,boot='t')
    delays = []
    first = 0
    for _ in range(trials):
        phase = rng.randrange(3000)
        for k in range(40):
            start = 1000+phase+3000*k
            received = start+60
            ts = received-30-rng.randrange(gap)
            end = received
            if defer:
                end += confirmation_wait_ms(dict(ms=received,lo=received-margin,
                                                  hi=received+margin,trusted=True), [ts])
            if end+margin >= 119999:
                break
            e = dict(trusted=True,request_boot='t',boot='t',request_ns=start,
                     received_ns=received,ns=end,ms=end,lo=end-margin,hi=end+margin,
                     confirmation_upper=received+margin)
            err = quote_error(dict(ts=ts,bid=99,ask=100),e,ready=ready,bar=-1)
            if not err:
                first += k==0
                delays.append(end-1000)
                break
    return dict(margin_ms=margin,change_range_ms=gap,defer=defer,n=trials,first=first,
                filled=len(delays),median_ms=statistics.median(delays) if delays else None)


def measure(n, iterations=1200):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)/'test.sqlite'
        initialize(path)
        session = Session(path,FakeClock())
        session.send('start')
        symbols = SYMBOLS[:n]
        for symbol in symbols:
            signal(session,symbol)
        tick(session,2000,symbols=symbols)
        latencies = []
        start = time.perf_counter()
        cpu = time.process_time()
        for i in range(iterations):
            before = time.perf_counter()
            tick(session,5000+i*3000,price=100+(i%5)*.01,symbols=symbols)
            latencies.append(1000*(time.perf_counter()-before))
        elapsed = time.perf_counter()-start
        cpu_s = time.process_time()-cpu
        db = session.store.db
        count,compressed = db.execute('SELECT count(*),sum(length(payload)) FROM events').fetchone()
        active_size = len(encode(status(path)).encode())
        wal = Path(str(path)+'-wal').stat().st_size
        session.close()
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        size = path.stat().st_size
        digest = replay(path)
        return dict(n=n,iterations=iterations,elapsed_s=round(elapsed,3),cpu_s=round(cpu_s,3),
                    p50_ms=round(statistics.median(latencies),3),
                    p95_ms=round(sorted(latencies)[int(iterations*.95)],3),
                    p99_ms=round(sorted(latencies)[int(iterations*.99)],3),
                    max_ms=round(max(latencies),3),rss_kib=rss,wal_bytes=wal,
                    db_bytes=size,events=count,compressed_payload_bytes=compressed,
                    status_bytes=active_size,replayed_seq=digest['seq'])


if __name__ == '__main__':
    os.sched_setaffinity(0,{min(os.sched_getaffinity(0))})
    print('sqlite', sqlite3.sqlite_version)
    for margin,gap in [(10,100),(100,100),(150,100),(150,3000),(450,20000)]:
        for defer in (False,True):
            print(json.dumps(sensitivity(margin,gap,defer=defer)))
    for n in (0,1,8):
        print(json.dumps(measure(n)),flush=True)
