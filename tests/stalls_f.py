"""L5 application suspension after durable append. No host clock changes."""
import json
from pathlib import Path
import tempfile
import time

from scalp_v011.health import Health
from scalp_v011.review import replay
from scalp_v011.runner import Session
from scalp_v011.storage import initialize
from .helpers import FakeClock,signal,tick


def trial(path,seconds):
    initialize(path)
    h=Health(path)
    s=Session(path,FakeClock(),monitor=h)
    s.send('start')
    h.progress(s.store.state(),s.clock.stamp(),0)
    signal(s)
    tick(s,3000)
    h.start_thread()
    samples=[]
    def stall(point):
        if point=='durable':
            t=time.monotonic()
            while time.monotonic()-t<seconds:
                time.sleep(.1)
                state=h.snapshot()['components']['execution']['state']
                if not samples or state!=samples[-1][0]:
                    samples.append((state,round(time.monotonic()-t,2)))
    try:
        s.store.fault=stall
        tick(s,6000,99.5)
        s.store.fault=lambda _:None
        h.progress(s.store.state(),s.clock.stamp(),0)
        h.poll()
        tick(s,9000,101)
        row,=s.store.db.execute('SELECT reason,r,ts FROM closed')
        assert row[0]=='STOP' and abs(row[1]+1.3826387171648367)<1e-10
        if seconds>=10:
            assert any(s=='BLOCKED' and t<=5.2 for s,t in samples)
    finally:
        s.close()
        h.shutdown.set()
    print(json.dumps(dict(stall=seconds,states=samples,close=list(row),seq=replay(path)['seq'])),flush=True)


if __name__=='__main__':
    with tempfile.TemporaryDirectory() as tmp:
        for n in (2,10,60):
            trial(Path(tmp)/f'{n}.sqlite',n)
