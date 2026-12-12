from pathlib import Path
import tempfile
import unittest

from scalp_v011.runner import Session
from scalp_v011.storage import initialize

T = 1800000000000
BTC = 'BTCUSDT'


class FakeClock:
    def __init__(self):
        self.ms = T-2000

    def stamp(self):
        return dict(ns=(self.ms-T+100000)*1000000,ms=self.ms,lo=self.ms-5,
                    hi=self.ms+5,trusted=True)


def signal(session, symbol=BTC, side=1, **values):
    t = session.clock.ms = T+1000
    f = dict(ts=T-1,p=100.,atr=.2,vol=2,buy=.56 if side == 1 else .44,
             high=99.9 if side == 1 else 101.,low=100.1 if side == -1 else 99.,
             prev_h=99.8 if side == 1 else 100.2,prev_l=99.7 if side == 1 else 100.1,
             fast=99. if side == 1 else 101.,slow=100.,rsi=50.)
    f.update(values)
    ns = session.clock.stamp()['ns']
    session.scan(symbol=symbol,iv='5m',bar=T-1,features=f,
                 hour=dict(ts=T-1,p=100,fast=100+side,slow=100),
                 input_ns=ns-1,signal_ns=ns,bar_request_lower=t-500,
                 start_revision=session.store.state()['enabled_ms'])


def tick(session,delta,price=100.,*,symbols=(BTC,),lag=40,request_age=100,
         spread=.01,with_funds=True,next_fund=7*3600000):
    session.clock.ms = t = T+delta
    ns = session.clock.stamp()['ns']
    book = {s:dict(ts=t-lag,bid=price-spread/2,ask=price+spread/2) for s in symbols}
    funds = {s:dict(ts=t-200,next=T+next_fund,rate=.0001,mark=100.) for s in symbols}
    session.book(dict(quotes=book,request_boot=session.boot,received_ns=ns-10000,
                      request_ns=ns-request_age*1000000), funds if with_funds else {})


class Research(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)/'series.sqlite'
        initialize(self.path)
        self.clock = FakeClock()
        self.s = Session(self.path,self.clock)
        self.addCleanup(self.s.store.close)
        self.s.send('start')
        self.db = self.s.store.db

    def rows(self, table):
        return self.db.execute('SELECT * FROM '+table+' ORDER BY rowid').fetchall()

    def reasons(self):
        return [r['reasons'] for r in self.rows('decisions') if r['cohort']=='SHADOW']
