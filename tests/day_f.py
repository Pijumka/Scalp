"""One virtual day with varied books for capacity estimates. Not a real-time soak."""
from contextlib import closing
import json
from pathlib import Path
import random
import resource
import tempfile
import time

from deploy.snapshot import backup,restore
from scalp_v011.engine import day
from scalp_v011.review import facts,replay
from scalp_v011.rules import SYMBOLS
from scalp_v011.runner import Session
from scalp_v011.storage import initialize
from .disk_f import io
from .helpers import FakeClock,T
from .lab_f import scan,check,limits,metrics


def run(root):
    path=root/'day.sqlite'
    initialize(path)
    initial=path.stat().st_size
    start=time.monotonic()
    rng=random.Random(101)
    cpu=time.process_time()
    before=io()
    latency=[]
    closes=[]
    wal=Path(str(path)+'-wal')
    peak=0
    with closing(Session(path,FakeClock())) as session:
        session.send('start')
        for i in range(28800):
            n=(8,24)[(i//300)%2]
            delta=i*3000
            if not i%100:
                scan(session,n if not i%300 else 0,delta)
            session.clock.ms=t=T+delta+2000
            if not i%15:
                funds={k:dict(ts=t-200,mark=round(100+rng.random(),6),rate=rng.uniform(-.0001,.0001),
                              next=T+delta//28800000*28800000+57600000) for k in SYMBOLS}
            ns=session.clock.stamp()['ns']
            quotes={}
            for sym in SYMBOLS:
                px=101.0 if i%300==299 else round(100+rng.uniform(-.06,.06),6)
                quotes[sym]=dict(ts=t-rng.randint(10,250),bid=px-.005,ask=px+.005)
            ts=time.monotonic()
            session.book(dict(request_ns=ns-260000000,request_boot=session.boot,received_ns=ns-10000,
                              quotes=quotes),funds)
            latency.append((time.monotonic()-ts)*1000)
            if i%300==299:
                closes.append(latency[-1])
            peak=max(peak,wal.stat().st_size)
        check(session.store.db,1536)
        assert day(T)!=day(t)==json.loads(session.store.state()['account'])['day']
    result=dict(books=len(latency),total_closed=1536,ms=metrics(latency),close_ms=metrics(closes),
                growth=path.stat().st_size-initial,peak_wal=peak,elapsed=time.monotonic()-start,
                io={k:v-before[k] for k,v in io().items()},cpu=time.process_time()-cpu)
    print(json.dumps(result),flush=True)
    arc=root/'day.sqlite.gz'
    snap=root/'copy.sqlite'
    start=time.monotonic()
    doc=backup(path,arc)
    restored=time.monotonic()
    restore(arc,snap)
    recovered=time.monotonic()
    replayed=replay(snap)
    from scalp_v011.storage import connect
    with closing(connect(path)) as db:
        assert replayed['digest']==facts(db)
    print(json.dumps(dict(gzip=arc.stat().st_size,seq=doc['metadata']['accepted'],
                          backup_s=restored-start,restore_s=recovered-restored,
                          replay_check_s=time.monotonic()-recovered,
                          rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)),flush=True)


if __name__=='__main__':
    limits()
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp))
