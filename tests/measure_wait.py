"""Offline scheduler comparison with one pending snapshot and a simulated service task."""
import tempfile
import threading
import time
from pathlib import Path
from unittest.mock import patch

from scalp_v011.market import PublicREST
from scalp_v011.runner import Session, run
from scalp_v011.storage import initialize
from .helpers import FakeClock, signal, tick, T, BTC


class TimedClock:
    def __init__(self):
        self.base = time.monotonic_ns()

    def stamp(self):
        ns = time.monotonic_ns()
        ms = T+6000+(ns-self.base)//1000000
        return dict(ns=ns,lo=ms-450,hi=ms+450,ms=ms,trusted=True)

    def calibrate(self,_):
        pass


def profile(blocking):
    with tempfile.TemporaryDirectory() as tmp:
        path=Path(tmp)/'scheduler.sqlite'
        initialize(path)
        initial=Session(path,FakeClock())
        initial.send('start')
        signal(initial)
        tick(initial,3000)
        initial.close()
        clock=TimedClock()
        stop=threading.Event()
        measurements={}
        progressed=[]
        prepare=Session.prepare_book
        commit=Session.commit_book

        def book(boot):
            stamp=clock.stamp()
            return dict(quotes={BTC:dict(ts=stamp['ms']-30,bid=99.5,ask=99.51)},
                        request_boot=boot,request_ns=stamp['ns']-100000000,
                        received_ns=stamp['ns'])

        def delayed(session,*args):
            payload=prepare(session,*args)
            measurements['start']=time.perf_counter()
            measurements['wait']=payload['confirmation_wait_ms']
            if blocking:
                time.sleep(payload['confirmation_wait_ms']/1000)
                payload['confirmation_wait_ms']=0
            return payload

        def accepted(session,payload):
            commit(session,payload)
            measurements['end']=time.perf_counter()
            measurements['result']=session.store.db.execute('SELECT reason FROM closed').fetchone()[0]
            stop.set()

        from scalp_v011.health import Health
        progress=Health.progress

        def heartbeat(monitor,*args):
            progress(monitor,*args)
            if 'start' in measurements:
                progressed.append(time.perf_counter())

        with patch('scalp_v011.runner.Clock',return_value=clock), \
                patch.object(PublicREST,'book',side_effect=book), \
                patch.object(PublicREST,'funding',return_value={}), \
                patch.object(PublicREST,'calibration',return_value=[]), \
                patch.object(PublicREST,'candles',side_effect=RuntimeError('offline')), \
                patch.object(Session,'prepare_book',delayed),patch.object(Session,'commit_book',accepted), \
                patch.object(Health,'progress',heartbeat):
            watchdog=threading.Timer(3,stop.set)
            watchdog.start()
            try:
                run(path,stop)
            finally:
                watchdog.cancel()
        first=measurements['start']
        end=measurements['end']
        samples=[first]+[p for p in progressed if first<p<end]+[end]
        return dict(blocking=blocking, target_ms=measurements['wait'],
                    elapsed_ms=round((end-first)*1000,2),heartbeats=len(samples)-2,
                    longest_gap_ms=round(max(b-a for a,b in zip(samples,samples[1:]))*1000,2),
                    outcome=measurements['result'])


if __name__=='__main__':
    for blocking in (True,False):
        print(profile(blocking))
