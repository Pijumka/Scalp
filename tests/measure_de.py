"""Offline one-core D/E profiles. Database fixtures and event measurements are separate."""
from contextlib import closing
import gzip
import json
import os
from pathlib import Path
import random
import resource
import statistics
import tempfile
import time

from scalp_v011.api import API
from scalp_v011.health import Health
from scalp_v011.review import replay
from scalp_v011.rules import SYMBOLS
from scalp_v011.runner import Session
from scalp_v011.storage import connect, encode, initialize
from .de_data import populate
from .helpers import T, FakeClock


def size(x):
    data = x if isinstance(x,bytes) else json.dumps(
        x,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
    return len(data),len(gzip.compress(data,compresslevel=3,mtime=0)) if len(data)>512 else len(data)


def large(path):
    initialize(path)
    start=time.monotonic()
    with closing(connect(path,writable=True)) as db:
        populate(db,(dict(r=([1.23,-1,0,.4,-.7][i%5] if i%100 else None),
                          flags=['DATA_GAP'] if not i%13 else [],mae=.7,mfe=1.3,
                          episode=i//8,ts=T+(i//8)*900000,opened=T+(i//8)*900000-120000)
                     for i in range(100000)),split=True,extra_signals=2)
        print('population_s',round(time.monotonic()-start,2))
        print('rows',[(k,db.execute('SELECT count(*) FROM '+k).fetchone()[0])
                      for k in ('signals','closed','decisions')])
    print('large_db_bytes',path.stat().st_size)
    with closing(API(path,Health(path))) as api:
        def measure(key,params):
            ms=[]
            for _ in range(50):
                start=time.monotonic()
                value=api.get(key,params)
                ms.append((time.monotonic()-start)*1000)
            print(key,params,'p50_p95_ms',round(statistics.median(ms),3),round(sorted(ms)[47],3),
                  'raw_gzip',size(value))
            return value
        measure('status',{})
        for name in ['shadow/closed','signals']:
            result=measure(name,{})
            measure(name,dict(cursor=result['cursor']))
        for key in ['statistics','reasons']:
            start=time.monotonic()
            cpu=time.process_time()
            api.get(key,{})
            status_ms=[]
            while True:
                result=api.get(key,{})
                if not result.get('computing'):
                    break
                if time.monotonic()-start>120:
                    raise RuntimeError('timeout')
                t=time.monotonic()
                api.get('status',{})
                status_ms.append((time.monotonic()-t)*1000)
                time.sleep(.02)
            print(key,'cold_ms',round((time.monotonic()-start)*1000,1),
                  'cpu_s',round(time.process_time()-cpu,3),'status_max_ms',round(max(status_ms),2),
                  'peak_rss_kib',resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
            if key=='statistics':
                assert result['total']==100000 and result['unknown']['n']==1000
                print('full_chart',len(result['curve']))
            else:
                assert result['signals']==300000
            measure(key,{})


def growth(path,count):
    initialize(path)
    initial=path.stat().st_size
    rng=random.Random(101)
    symbols=SYMBOLS[:count]
    clock=FakeClock()
    with closing(Session(path,clock)) as s, closing(API(path,Health(path))) as api:
        s.send('start')
        start=time.monotonic()
        cpu=time.process_time()
        times=[]
        for i in range(1200):
            if i%300==0:
                boundary=T+i*3000
                clock.ms=boundary+100
                for sym in symbols:
                    ns=clock.stamp()['ns']
                    s.scan(symbol=sym,iv='5m',bar=boundary-1,bar_request_lower=boundary+10,
                           start_revision=T-1995,signal_ns=ns,input_ns=ns-1,
                           features=dict(ts=boundary-1,p=100.,atr=.2,vol=2,buy=.56,high=99.9,
                                         low=99.,prev_h=99.8,prev_l=99.7,fast=99.,slow=100.,rsi=50.),
                           hour=dict(ts=T-1,p=100,fast=101,slow=100))
            clock.ms=t=T+i*3000+800
            if i%15==0:
                funds={k:dict(ts=t-200,mark=round(100+rng.random(),6),rate=rng.uniform(-.0001,.0001),
                              next=T+28800000) for k in symbols}
            ns=clock.stamp()['ns']
            quotes={}
            for sym in symbols:
                px=101.0 if i%300==299 else round(100+rng.uniform(-.06,.06),6)
                quotes[sym]=dict(ts=t-rng.randint(10,250),bid=px-.005,ask=px+.005)
            ts=time.perf_counter()
            s.book(dict(request_ns=ns-260000000,request_boot=s.boot,received_ns=ns-10000,
                        quotes=quotes),funds)
            times.append((time.perf_counter()-ts)*1000)
            if i==0:
                first=api.get('shadow/open',{})
                print('open',count,size(first),'status',size(api.get('status',{})))
            if i==1:
                print('delta',count,size(api.get('shadow/open',dict(since_rev=first['rev']))))
        print('iterations',count,'elapsed_s',round(time.monotonic()-start,3),
              'cpu_s',round(time.process_time()-cpu,3),'p95_ms',round(sorted(times)[1139],3),
              'p99_ms',round(sorted(times)[1187],3))
        print('fills',s.store.db.execute('SELECT count(*) FROM closed').fetchone()[0],
              'events_and_payload',tuple(s.store.db.execute('SELECT count(*),sum(length(payload)) FROM events').fetchone()),
              'peak_rss_kib',resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
              'wal_bytes',Path(str(path)+'-wal').stat().st_size)
        print('detail',size(api.get('signals/1',{})))
    delta=path.stat().st_size-initial
    print('growth_bytes_1h',delta,'30d_90d_MiB',[round(delta*24*d/2**20,2) for d in (30,90)])
    print('replay',replay(path)['seq'])


if __name__=='__main__':
    os.sched_setaffinity(0,{min(os.sched_getaffinity(0))})
    with tempfile.TemporaryDirectory() as tmp:
        for n in (1,8):
            growth(Path(tmp)/f'flow{n}.sqlite',n)
        large(Path(tmp)/'large.sqlite')
        print('assets',[(p.name,size(p.read_bytes())) for p in Path('scalp_v011/static').iterdir()])
