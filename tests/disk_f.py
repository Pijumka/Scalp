"""Compare bound SQL write payloads on one hour of identical synthetic books."""
from contextlib import closing
import json
from pathlib import Path
import random
import sqlite3
import tempfile
from unittest.mock import patch

import scalp_ai_v01 as base
from deploy.snapshot import backup,restore
from scalp_v011.review import replay
from scalp_v011.rules import SYMBOLS
from scalp_v011.runner import Session
from scalp_v011.storage import initialize
from .helpers import FakeClock,T
from .lab_f import limits


class Meter(sqlite3.Connection):
    total=0

    def execute(self,sql,parameters=()):
        if sql.strip().split()[0].upper() in ('INSERT','DELETE','UPDATE','REPLACE'):
            self.total+=sum(len(v if isinstance(v,bytes) else str(v).encode()) for v in parameters)
        return super().execute(sql,parameters)


def io():
    return {k:int(v) for k,v in (line.split(':') for line in Path('/proc/self/io').read_text().splitlines())
            if k in ('wchar','write_bytes','cancelled_write_bytes')}


def profile(root,old,dense=False):
    rng=random.Random(101)
    path=root/'flow.sqlite'
    if old:
        lab=base.Lab(path)
        db=lab.db
        lab.s.update(running=True,curve=[[T-i*60000,100.] for i in range(10080,0,-1)])
        lab.save()
        db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    else:
        initialize(path)
        s=Session(path,FakeClock())
        s.send('start')
        db=s.store.db
    initial=path.stat().st_size
    db.total=0
    before=io()
    for i in range(1200):
        boundary=T+i*3000
        t=boundary+800
        if i%15==0:
            funds={k:dict(ts=t-200,mark=round(100+rng.random(),6),rate=rng.uniform(-.0001,.0001),
                          next=T+28800000) for k in SYMBOLS}
        quotes={}
        for sym in SYMBOLS:
            px=101.0 if i%300==299 else round(100+rng.uniform(-.06,.06),6)
            quotes[sym]=dict(ts=t-rng.randint(10,250),bid=px-.005,ask=px+.005)
        if old:
            lab.funds=funds
            lab.monitor(quotes,t)
        if not i%(100 if dense else 300):
            for sym in SYMBOLS:
                for iv in (['5m','15m'] if dense and i%300==0 else ['5m']):
                    f=dict(ts=boundary-1,p=100.,atr=.2,vol=2,buy=.56,high=99.9,low=99.,
                           prev_h=99.8,prev_l=99.7,fast=99.9 if dense else 99.,slow=100.,rsi=50.)
                    if old:
                        lab.consider(sym,iv,f,'up',t)
                    else:
                        s.clock.ms=boundary+100
                        ns=s.clock.stamp()['ns']
                        s.scan(symbol=sym,iv=iv,bar=boundary-1,bar_request_lower=boundary+10,
                               start_revision=T-1995,signal_ns=ns,input_ns=ns-1,features=f,
                               hour=dict(ts=T-1,p=100,fast=101,slow=100))
        if not old:
            s.clock.ms=t
            ns=s.clock.stamp()['ns']
            s.book(dict(request_ns=ns-260000000,request_boot=s.boot,received_ns=ns-10000,
                        quotes=quotes),funds)
    result=dict(old=old,dense=dense,bound_bytes=db.total,wal=Path(str(path)+'-wal').stat().st_size)
    if old:
        assert not lab.s['positions'] and not lab.rows('paper')
        result.update(closed=len(lab.rows('shadow')))
        db.close()
    else:
        result.update(closed=db.execute('SELECT count(*) FROM closed').fetchone()[0],
                      signals=db.execute('SELECT count(*) FROM signals').fetchone()[0])
        s.close()
    result.update(io={k:v-before[k] for k,v in io().items()},growth=path.stat().st_size-initial)
    assert result['closed']==(128 if dense else 32)
    if not old:
        arc=root/'series.gz'
        copy=root/'copy.sqlite'
        doc=backup(path,arc)
        restore(arc,copy)
        assert replay(path)==replay(copy)
        result.update(snapshot_bytes=doc['bytes'],gz_bytes=arc.stat().st_size,
                      seq=doc['metadata']['accepted'])
    print(json.dumps(result),flush=True)


if __name__=='__main__':
    limits()
    real=sqlite3.connect
    with patch('sqlite3.connect',side_effect=lambda *a,**kw:real(*a,**kw,factory=Meter)):
        for mode,dense in [(True,False),(False,False),(False,True)]:
            with tempfile.TemporaryDirectory() as tmp:
                profile(Path(tmp),mode,dense)
