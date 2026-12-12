from unittest.mock import patch

import scalp_ai_v01 as base
from scalp_v011 import rules
from scalp_v011.market import PublicREST
from scalp_v011.runner import fetch_slot
from scalp_v011.review import replay
from scalp_v011.storage import decode_event
from .helpers import BTC, T, Research, signal, tick


def bars(interval):
    step = rules.INTERVALS[interval]
    data = []
    for i in range(-119,1):
        p = 100+i*.02
        if interval == '5m' and i != -1:
            p = 99
        if i == 0:
            p = 300  # future bar cannot enter the feature vector
        amount = 200 if i == -1 else 100
        ts = T+i*step
        data.append([ts,p,p+.1,p-.1,p,1,ts+step-1,amount,0,0,amount*.6])
    return data


class Adapter(Research):
    def test_features_closed_and_gap(self):
        for iv in ('5m','15m','1h'):
            raw = bars(iv)
            self.assertEqual(rules.features(raw,iv,T-1),base.features(raw,iv,T+1000))
            del raw[90]
            with self.assertRaises(ValueError):
                rules.features(raw,iv,T-1)

    def test_rest_to_ledger_offline(self):
        market = PublicREST()
        self.clock.ms = T+1500
        now = self.clock.stamp()['ns']

        def fake_get(path,**params):
            if path == 'klines':
                return bars(params['interval']),now-100
            if path == 'premiumIndex':
                return [dict(symbol=BTC,markPrice='100',lastFundingRate='.0001',
                             time=T+1000,nextFundingTime=T+28800000)],now
            if path == 'ticker/bookTicker':
                return [dict(symbol=BTC,bidPrice='99.975',askPrice='99.985',
                             time=T+2850)],now+1400000000
            self.fail(path)

        with patch.object(market,'get',fake_get):
            item,_ = fetch_slot(market,T+500,BTC,'5m',T-1,T-1995,None)
            self.s.scan(**item,signal_ns=now)
            self.clock.ms = T+3000
            with patch('scalp_v011.market.time.monotonic_ns',return_value=now+1200000000):
                self.s.book(market.book(self.s.boot),market.funding())
        self.assertGreaterEqual(len(self.rows('fills')),1)
        tick(self.s,6000,99.2)
        self.assertEqual(self.rows('closed')[0]['reason'],'STOP')
        self.assertTrue(replay(self.path)['seq'])

    def test_wait_for_same_observation(self):
        signal(self.s)
        stamp = self.clock.stamp

        def wide():
            t = stamp()
            t.update(lo=t['ms']-150,hi=t['ms']+150)
            return t

        def sleep(seconds):
            self.clock.ms += round(seconds*1000)

        self.clock.stamp = wide
        with patch('scalp_v011.runner.time.sleep',sleep):
            tick(self.s,3000,lag=30)
        event = decode_event(self.rows('events')[-1])
        self.assertEqual(event['confirmation_wait_ms'],121)
        self.assertEqual(event['quotes'][BTC]['ts'],T+2970)
        self.assertEqual(self.rows('fills')[0]['ts'],T+3121)
        self.assertEqual(event['lo'],T+2971)
        self.assertTrue(replay(self.path)['seq'])

    def test_bad_clock_stops_entry(self):
        signal(self.s)
        stamp = self.clock.stamp
        self.clock.stamp = lambda: dict(stamp(),trusted=False)
        tick(self.s,3000)
        self.assertEqual(self.reasons()[-1],'["CLOCK_UNCERTAIN"]')
        self.assertFalse(self.rows('fills'))

    def test_no_setup_and_missing_inputs_are_distinct(self):
        signal(self.s,buy=.49)
        self.s.scan(symbol='ETHUSDT',iv='5m',bar=T-1,error='INPUT_MISSING')
        self.assertEqual([x['status'] for x in self.rows('slots')],['NO_SETUP','INPUT_MISSING'])

    def test_paused_future_slot_and_invalid_context(self):
        self.s.send('pause')
        signal(self.s)
        self.assertFalse(self.rows('active'))
        self.assertIn('PAUSED',self.reasons()[0])
        event = decode_event(self.rows('events')[-1])
        for k in ('ns','lo','hi','ms','kind','uid','boot','trusted'):
            event.pop(k)
        event['symbol'] = 'ETHUSDT'
        event['hour']['ts'] += 3600000
        self.s.scan(**event)
        self.assertEqual(self.rows('slots')[-1]['status'],'INVALID_INPUT_TIME')

    def test_runner_workers_offline(self):
        import threading
        import time
        from contextlib import closing
        from scalp_v011.runner import run
        from scalp_v011.storage import connect
        from scalp_v011.market import Probe

        self.s.close()
        stop = threading.Event()
        visited = []

        def calibration():
            n = time.monotonic_ns()
            utc = time.time_ns()//1000000
            return [Probe(n,n+1000,T+1500,utc)]*3

        def candles(symbol,iv):
            visited.append((symbol,iv))
            if symbol == 'DOGEUSDT' and iv == '15m':
                stop.set()
            return bars(iv),time.monotonic_ns()

        with patch.object(PublicREST,'calibration',side_effect=calibration), \
                patch.object(PublicREST,'candles',side_effect=candles), \
                patch.object(PublicREST,'funding',return_value={}), \
                patch.object(PublicREST,'get',return_value=([], time.monotonic_ns())):
            watchdog = threading.Timer(5,stop.set)
            watchdog.start()
            try:
                run(self.path,stop)
            finally:
                watchdog.cancel()
        with closing(connect(self.path)) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM slots').fetchone()[0],16)
            self.assertEqual(len(visited),24)
            self.assertFalse(db.execute('SELECT * FROM active').fetchone())
            self.assertTrue(db.execute('SELECT * FROM signals').fetchone())
            self.assertTrue(replay(self.path)['seq'])
