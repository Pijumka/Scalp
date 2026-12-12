"""Check idle writes and pin a read transaction in a fresh test database."""
from contextlib import closing
from pathlib import Path
import tempfile
import time

from scalp_v011.runner import Session
from scalp_v011.storage import connect, initialize
from .helpers import FakeClock, tick
from .lab_f import limits,prime,quote


def run(path):
    initialize(path)
    with closing(Session(path,FakeClock())) as s:
        s.send('start')
        db=s.store.db
        trace=[]
        db.set_trace_callback(lambda sql:trace.append(sql) if sql=='COMMIT' else None)
        for k in range(1200):
            tick(s,3000*k)
        assert not trace
        print('idle commits',len(trace))
        db.set_trace_callback(None)
    path=path.with_name('pin.sqlite')
    initialize(path)
    wal=Path(str(path)+'-wal')
    with closing(Session(path,FakeClock())) as s:
        s.send('start')
        db=s.store.db
        delta=prime(s,8)
        seen=[]
        def commit(location):
            if location in ('durable','after_commit'):
                seen.append(location)
        s.store.fault=commit
        with closing(connect(path)) as read:
            read.execute('BEGIN')
            read.execute('SELECT * FROM runtime').fetchone()
            for _ in range(900):
                delta+=3000
                quote(s,delta)
            assert seen==['durable','after_commit']*900
            print('pinned WAL',wal.stat().st_size,tuple(db.execute('PRAGMA wal_checkpoint(PASSIVE)').fetchone()))
        start=time.monotonic()
        result=tuple(db.execute('PRAGMA wal_checkpoint(PASSIVE)').fetchone())
        delta+=3000
        quote(s,delta)
        print('release PASSIVE',result,'after reuse bytes',wal.stat().st_size,
              'ms',round((time.monotonic()-start)*1000,3))
        assert wal.stat().st_size<=8*2**20
        print('manual TRUNCATE',tuple(db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()),wal.stat().st_size)


if __name__=='__main__':
    limits()
    with tempfile.TemporaryDirectory() as d:
        run(Path(d)/'idle.sqlite')
