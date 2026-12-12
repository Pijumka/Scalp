"""Offline rehearsals on two independent synthetic v0.1 databases with live WAL."""
from contextlib import closing
import json
from pathlib import Path
import tempfile
import time

import scalp_ai_v01 as base
from deploy.snapshot import backup, restore
from scalp_v011.legacy import migrate
from scalp_v011.review import replay, status
from scalp_v011.runner import Session
from scalp_v011.storage import connect, file_sha
from .helpers import FakeClock,signal,tick
from .lab_f import limits


def trial(root,n):
    legacy=root/'original.sqlite'
    old=root/'final.gz'
    snap=root/'snapshot.sqlite'
    new=root/'series.sqlite'
    arc=root/'series.gz'
    restored=root/'restored.sqlite'
    rollback=root/'rollback.sqlite'
    out=dict(n=n)
    lab=base.Lab(legacy)
    for i in range(n):
        grp=f'legacy-{i%9}'
        pnl=[-1.,2.,.25][i%3]
        row=dict(grp=grp,pnl=pnl,r=pnl,gap=i%13==0,extra={'old':i})
        lab.db.execute("INSERT INTO trades(cohort,grp,data) VALUES('shadow',?,?)",
                       (grp,json.dumps(row)))
    lab.db.execute("INSERT INTO trades(cohort,grp,data) VALUES('paper','old',?)",
                   (json.dumps(dict(grp='old',pnl=-2.,r=-4.,gap=False)),))
    lab.s.update(balance=98.,equity=98.,day_halt=True,day='2026-01-01')
    lab.save()
    assert Path(str(legacy)+'-wal').exists()
    early=backup(legacy,root/'before.gz')
    lab.db.close()
    original=file_sha(legacy)
    t=time.monotonic()
    final=backup(legacy,old)
    assert final['metadata']==early['metadata']
    restore(old,snap)
    migrate(snap,new)
    before=status(new)
    assert not before['research_enabled'] and not before['closed'] and before['paper']=='FROZEN_VALIDATION'
    out.update(legacy_digest=final['metadata']['legacy']['digest'],legacy_bytes=legacy.stat().st_size,
               old_gz=old.stat().st_size,migrate_s=round(time.monotonic()-t,4))
    with closing(Session(new,FakeClock())) as s:
        s.send('start')
        signal(s)
        tick(s,3000)
        tick(s,6000,99.5)
        s.send('pause')
    with closing(Session(new,FakeClock())) as s:
        assert not s.store.state()['running']
        assert json.loads(s.store.state()['account'])['balance']==98
    out['new_bytes']=new.stat().st_size
    prefix=replay(new)
    archive=backup(new,arc)
    assert final['metadata']['legacy']==archive['metadata']['legacy']
    t=time.monotonic()
    restore(arc,restored)
    assert file_sha(restored)==archive['db_sha256']
    assert replay(restored)==prefix and not status(restored)['research_enabled']
    out.update(recovery_s=round(time.monotonic()-t,4),seq=prefix['seq'],new_gz=arc.stat().st_size)
    parked=root/'paused.sqlite'
    restore(arc,parked,park=True)
    assert not status(parked)['research_enabled'] and replay(parked)['seq']==prefix['seq']+3
    t=time.monotonic()
    restore(old,rollback,rollback=True)
    assert file_sha(rollback)==final['db_sha256']
    with closing(connect(rollback,immutable=True)) as db:
        state=json.loads(db.execute('SELECT data FROM state WHERE id=1').fetchone()[0])
        assert not state['running'] and not state['shadow'] and not state['positions']
        assert db.execute('SELECT count(*) FROM trades').fetchone()[0]==n+1
    out.update(rollback_s=round(time.monotonic()-t,4))
    assert file_sha(legacy)==original and prefix==replay(new)
    print(json.dumps(out),flush=True)


if __name__=='__main__':
    limits()
    for n in (120,20000):
        with tempfile.TemporaryDirectory() as d:
            trial(Path(d),n)
