"""Offline F stress driver. Never accepts an existing database or calls Binance."""
import argparse
from contextlib import closing
import json
import math
import os
from pathlib import Path
import resource
import tempfile
import threading
import time

from scalp_v011.api import API
from scalp_v011.health import Health
from scalp_v011.review import replay
from scalp_v011.rules import SYMBOLS
from scalp_v011.runner import Session
from scalp_v011.storage import initialize, verify
from .helpers import FakeClock, T, tick


def limits():
    os.sched_setaffinity(0,{min(os.sched_getaffinity(0))})
    soft, hard = resource.getrlimit(resource.RLIMIT_AS)
    resource.setrlimit(resource.RLIMIT_AS,(min(v for v in (961*2**20,soft,hard) if v>0),hard))


def metrics(values):
    data = sorted(values)
    out = dict(n=len(data),maximum=round(max(data),3))
    for k in (50,95,99):
        if len(data)* (100-k) >= 100:
            out['p'+str(k)] = round(data[math.ceil(k*len(data)/100)-1],3)
    return out


def scan(s, count, slot, context=1):
    """For 80 only, force opposite 1h contexts in nearby slots to stress capacity."""
    s.clock.ms = t = T+slot+1000
    ns = s.clock.stamp()['ns']
    for symbol in SYMBOLS:
        for iv in ('5m','15m'):
            if iv=='15m' and ((count==8 and not s.monitor) or slot%900000):
                continue
            both = count==80 or (count==24 and iv=='5m')
            f = dict(ts=T+slot-1,p=100.,atr=.2,vol=2,buy=.56,
                     high=99.9,low=99.,prev_h=99.8,prev_l=99.7,
                     fast=99.9 if both else 99.,slow=100.,rsi=50.)
            if context==-1:
                f.update(fast=100.1,high=101.,low=100.1,prev_h=100.2,prev_l=100.1,buy=.44)
            elif context==0:
                f.update(fast=100.4,rsi=20.)
            if not count or (count==8 and iv=='15m'):
                f.update(buy=.5)
            s.scan(symbol=symbol,iv=iv,bar=T+slot-1,features=f,
                   hour=dict(ts=(T+slot)//3600000*3600000-1,p=100,fast=100+context,slow=100),
                   input_ns=ns-1,signal_ns=ns,bar_request_lower=t-500,
                   start_revision=s.store.state()['enabled_ms'])
            if s.monitor:
                s.monitor.observe('scan',dict(symbol=symbol,iv=iv,bar=T+slot-1),s.clock.stamp())


def quote(s, delta, close=False):
    price=101. if close else 100+(delta//3000%5)*.01
    funding=delta//28800000*28800000+57600000
    if s.monitor:
        s.clock.ms=T+delta
        s.monitor.observe('book',{k:dict(ts=T+delta-40,bid=price-.005,ask=price+.005)
                                 for k in SYMBOLS},s.clock.stamp())
        s.monitor.observe('funding',{k:dict(ts=T+delta-200,mark=100.,next=T+funding)
                                    for k in SYMBOLS},s.clock.stamp())
    tick(s,delta,price,symbols=SYMBOLS,next_fund=funding)


def prime(s,n):
    for i,context in enumerate((1,-1,0) if n==80 else (1,)):
        scan(s,n,i*900000,context)
        for k in range(1,301 if n==80 and i<2 else 2):
            quote(s,i*900000+k*3000)
    assert s.store.db.execute("SELECT count(*) FROM active WHERE stage='OPEN'").fetchone()[0]==n
    return i*900000+3000


def check(db,n):
    verify(db)
    for table,expected in [('active',0),('signals',n),('fills',2*n),('closed',n),('outcomes',n)]:
        assert db.execute('SELECT count(*) FROM '+table).fetchone()[0]==expected,table
    assert db.execute("SELECT count(*) FROM outcomes WHERE quality='clean'").fetchone()[0]==n
    assert db.execute("SELECT count(*) FROM decisions WHERE cohort='PAPER' AND stage='REJECTED'").fetchone()[0]==n
    assert db.execute('SELECT max(seq) FROM events').fetchone()[0]==db.execute('SELECT applied FROM runtime').fetchone()[0]
    assert json.loads(db.execute('SELECT account FROM runtime').fetchone()[0])['balance']==100


def readers(api,stop,times,period):
    while not stop.is_set():
        for key in ('status','shadow/open','shadow/closed'):
            started=time.monotonic()
            value=api.get(key,{})
            times.append((time.monotonic()-started)*1000)
            if key=='status':
                assert value['paper']=='FROZEN_VALIDATION'
        stop.wait(period)


def trial(path,n,pace=0,steps=300):
    initialize(path)
    health=Health(path)
    with closing(Session(path,FakeClock())) as s, closing(API(path,health)) as api:
        s.send('start')
        delta=prime(s,n)
        db=s.store.db
        responses=[]
        stop=threading.Event()
        clients=[threading.Thread(target=readers,args=(api,stop,responses,.25),daemon=True)
                 for _ in range(1 if n==8 else 3)]
        for c in clients:
            c.start()
        phases=[(1,steps)] if not pace else [(5,pace*5//3),(10,pace*10//3),(1,pace//3)]
        reports=[]
        accepted=[]
        def record(point):
            if point=='durable':
                accepted.append((time.monotonic()-before)*1000)
        s.store.fault=record
        try:
            for speed,m in phases:
                lags,latencies=[],[]
                start, cpu=time.monotonic(), time.process_time()
                for i in range(m):
                    if pace:
                        due=start+i*3/speed
                        time.sleep(max(0,due-time.monotonic()))
                        lags.append(1000*(time.monotonic()-due))
                    delta+=3000
                    before=time.monotonic()
                    quote(s,delta)
                    latencies.append(1000*(time.monotonic()-before))
                    health.progress(s.store.state(),s.clock.stamp(),0)
                if pace:
                    time.sleep(max(0,start+pace-time.monotonic()))
                reports.append(dict(speed=speed if pace else 'burst',commit_ms=metrics(latencies),
                                    lag_ms=metrics(lags) if lags else None,
                                    elapsed=round(time.monotonic()-start,3),cpu_s=round(time.process_time()-cpu,3)))
            before=time.monotonic()
            quote(s,delta+3000,True)
            close_ms=(time.monotonic()-before)*1000
            s.store.fault=lambda _:None
            assert db.execute('SELECT count(DISTINCT seq) FROM closed').fetchone()[0]==1
            check(db,n)
            assert all(c.is_alive() for c in clients)
        finally:
            stop.set()
            for c in clients:
                c.join()
        out=dict(n=n,profiles=reports,close_ms=round(close_ms,3),append_ms=metrics(accepted),
                 read_ms=metrics(responses),peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                 wal=Path(str(path)+'-wal').stat().st_size)
    out.update(seq=replay(path)['seq'],bytes=path.stat().st_size)
    print(json.dumps(out),flush=True)


def soak(root,hours,smoke=False):
    """Wall-paced L6 rehearsal. Keep evidence and restore into a separate file."""
    from deploy.snapshot import backup, restore
    from concurrent.futures import ThreadPoolExecutor
    from scalp_v011.engine import apply, day
    from scalp_v011.storage import Store

    def exercise_backup(name):
        doc=backup(path,name)
        dest=name.with_suffix('.restored.sqlite')
        restore(name,dest)
        with closing(Store(dest,apply)) as mirror:
            assert mirror.state()['applied']==doc['metadata']['accepted']
        assert replay(dest)['seq']==doc['metadata']['accepted']

    root.mkdir(mode=0o700)
    path=root/'series.sqlite'
    initialize(path)
    h=Health(path)
    h.start_thread()
    start=time.monotonic()
    stop=threading.Event()
    reads=[]
    total=0
    jobs=[]
    with closing(Session(path,FakeClock(),monitor=h)) as s, closing(API(path,h)) as api, \
            ThreadPoolExecutor(max_workers=1) as pool:
        s.send('start')
        h.note('risk','OK')
        h.progress(s.store.state(),s.clock.stamp(),0)
        panel=threading.Thread(target=readers,args=(api,stop,reads,30),daemon=True)
        panel.start()
        try:
            blocks,rounds=(2,4) if smoke else (hours*4,300)
            for block in range(blocks):
                n=(8,24)[block%2]
                slot=block*900000
                samples=[]
                if smoke and block:
                    # The 24 s smoke test skips the flat time between 15m
                    # boundaries. Observe recovery before the next synthetic scan.
                    for offset in (-9000,-6000,-3000):
                        quote(s,slot+offset)
                scan(s,n,slot)
                for k in range(1,rounds+1):
                    delta=slot+k*3000
                    due=start+(block*rounds+k)*3
                    if k in (101,201):
                        scan(s,0,delta-3000)
                    while time.monotonic()<due:
                        h.progress(s.store.state(),s.clock.stamp(),0)
                        stamp=h.snapshot()
                        print(json.dumps(dict(elapsed=round(time.monotonic()-start,3),
                            cpu_s=time.process_time(),resources=stamp['resources'],
                            available_kib=int(next(l.split()[1] for l in
                                Path('/proc/meminfo').read_text().splitlines() if l.startswith('MemAvailable:'))),
                            io=Path('/proc/self/io').read_text().splitlines())),flush=True)
                        time.sleep(max(0,min(1,due-time.monotonic())))
                    before=time.monotonic()
                    quote(s,delta,k==rounds)
                    samples.append(1000*(time.monotonic()-before))
                    if k==1:
                        assert s.store.db.execute("SELECT count(*) FROM active WHERE stage='OPEN'").fetchone()[0]==n
                    if k%20==0 or k==rounds:
                        print(json.dumps(dict(seconds=delta//1000,shadows=n,resources=h.snapshot()['resources'],
                                              lag_ms=round(1000*(before-due),3),ms=metrics(samples[-20:]))),flush=True)
                total+=n
                assert panel.is_alive()
                if smoke or block%96==95:
                    jobs.append(pool.submit(exercise_backup,root/f'block{block}.sqlite.gz'))
                for job in jobs:
                    if job.done():
                        job.result()
            check(s.store.db,total)
            if not smoke:
                assert json.loads(s.store.state()['account'])['day']==day(T+hours*3600000-5)
            for job in jobs:
                job.result()
        finally:
            stop.set()
            h.shutdown.set()
            panel.join()
    print('elapsed',time.monotonic()-start,'reads',metrics(reads),'replay',replay(path))


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--hours',type=int,choices=(24,48,72))
    parser.add_argument('--smoke',action='store_true',help='24 s rehearsal only')
    parser.add_argument('--new-dir',type=Path)
    parser.add_argument('--pace',type=int,default=0,choices=range(0,181,3),help='seconds per phase')
    parser.add_argument('--steps',type=int,default=300)
    parser.add_argument('--sizes',nargs='+',type=int,choices=(8,24,80),default=[8,24,80])
    parser.add_argument('--repeat',type=int,default=3)
    args=parser.parse_args()
    if not __debug__:
        parser.error('assertions required')
    limits()
    if args.hours and args.smoke:
        parser.error('choose smoke or a long run')
    if args.hours or args.smoke:
        if not args.new_dir:
            parser.error('supply --new-dir')
        return soak(args.new_dir,args.hours,args.smoke)
    with tempfile.TemporaryDirectory() as d:
        for i in range(args.repeat):
            for n in args.sizes:
                trial(Path(d)/f'{n}-{i}.sqlite',n,args.pace,args.steps)


if __name__=='__main__':
    main()
