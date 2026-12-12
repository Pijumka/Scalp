import json
import random
import sqlite3

from scalp_v011.execution import quote_error
from scalp_v011.market import Clock, Probe
from scalp_v011.review import replay, status
from scalp_v011.storage import decode_event
from .helpers import BTC, T, Research, signal, tick


class Engine(Research):
    def test_strict_order_and_duplicates(self):
        signal(self.s)
        signal(self.s)
        tick(self.s,1500,lag=9500)
        tick(self.s,2000,request_age=1000)
        tick(self.s,2300,lag=1295)
        tick(self.s,2700,lag=-1)
        self.assertEqual(self.rows('fills'),[])
        tick(self.s,3000)
        self.assertEqual(len(self.rows('signals')),1)
        self.assertEqual(len(self.rows('fills')),1)
        self.assertEqual(self.reasons()[1:5],['["PRE_SIGNAL_QUOTE"]','["REQUEST_BEFORE_READY"]',
                                             '["PRE_SIGNAL_QUOTE"]','["UNCONFIRMED_EXCHANGE_TIME"]'])
        tick(self.s,3100,99.,lag=100)
        self.assertFalse(self.rows('closed'))
        tick(self.s,6000,99.5)
        tick(self.s,9000,100.8)
        row, = self.rows('closed')
        self.assertEqual(row['reason'],'STOP')
        self.assertAlmostEqual(row['r'],-1.3826387171648367)
        self.assertEqual(replay(self.path)['seq'], self.s.store.state()['applied'])

    def test_10000_temporal_permutations(self):
        rng = random.Random(101)
        accepted = 0
        for _ in range(10000):
            start = rng.randint(1,105)
            recv = rng.randint(50,102)
            ts = rng.randint(80,105)
            e = dict(trusted=True,request_boot='a',boot='a',request_ns=start,
                     received_ns=recv,ns=100,ms=100,lo=98,hi=102)
            q = dict(ts=ts,bid=99,ask=100)
            ready = dict(ns=40,hi=89,boot='a')
            ok = quote_error(q,e,ready=ready,bar=79) is None
            self.assertEqual(ok,40 < start < recv <= 100 and 89 < ts <= 98)
            accepted += ok
        self.assertGreater(accepted, 0)

    def test_expiry_without_quote(self):
        signal(self.s)
        tick(self.s,3000,symbols=())
        tick(self.s,120000)
        self.assertFalse(self.rows('active'))
        self.assertFalse(self.rows('fills'))
        self.assertIn('NO_CAUSAL_QUOTE',self.reasons()[-1])

    def test_first_valid_price_is_final(self):
        signal(self.s)
        tick(self.s,3000,spread=.08)
        tick(self.s,6000)
        self.assertFalse(self.rows('fills'))
        self.assertIn('SPREAD_LIMIT',self.reasons()[-1])

    def test_every_candidate_and_pause(self):
        signal(self.s,fast=99.9)
        self.assertEqual(len(self.rows('signals')),2)
        self.assertEqual(len(self.rows('decisions')),4)
        self.s.send('pause')
        tick(self.s,3000)
        self.assertFalse(self.rows('active'))
        self.assertEqual(self.reasons().count('["PAUSED"]'),2)
        self.assertEqual([x['reasons'] for x in self.rows('decisions') if x['cohort']=='PAPER'],
                         ['["FROZEN_VALIDATION"]']*2)

    def test_existing_position_is_not_duplicated(self):
        signal(self.s)
        tick(self.s,3000)
        self.clock.ms = T+301000
        event = decode_event(self.rows('events')[2])
        for k in ('ns','lo','hi','ms','kind','uid','boot','trusted'):
            event.pop(k)
        event.update(bar=T+299999,bar_request_lower=T+300005,
                     signal_ns=self.clock.stamp()['ns'],input_ns=self.clock.stamp()['ns'])
        event['features']['ts'] = event['bar']
        self.s.scan(**event)
        self.assertEqual(len(self.rows('signals')),2)
        self.assertIn('SHADOW_OCCUPIED',self.reasons()[-1])
        self.assertEqual(len(self.rows('active')),1)

    def test_no_paper_in_database(self):
        signal(self.s)
        tick(self.s,3000)
        tick(self.s,6000,100.8)
        for sql in [
                "INSERT INTO active VALUES(1,'PAPER','BTCUSDT','x','OPEN','{}')",
                "INSERT INTO fills VALUES(1,'PAPER','ENTRY',1,1,1,1)",
                "INSERT INTO decisions VALUES(1,1,'PAPER','OPEN','[]','{}')",
                "INSERT INTO closed(signal,cohort,symbol,grp,seq,ts,reason,clean,data) "
                "VALUES(1,'PAPER','x','g',1,2,'X',1,'{}')",
                "UPDATE closed SET cohort='PAPER'"]:
            with self.assertRaises(sqlite3.IntegrityError):
                self.db.execute(sql)
        self.assertEqual(json.loads(self.s.store.state()['account'])['balance'],100)
        self.assertEqual(status(self.path)['paper'],'FROZEN_VALIDATION')

    def test_pause_keeps_short_exit(self):
        signal(self.s,side=-1)
        tick(self.s,3000)
        self.s.send('pause')
        tick(self.s,6000,100.2)
        tick(self.s,9000,99.1)
        row, = self.rows('closed')
        self.assertEqual(row['reason'],'TARGET')
        p = json.loads(row['data'])
        self.assertEqual(p['samples'],3)
        self.assertGreater(p['mae'],0)
        self.assertEqual(p['mfe'],row['r'])
        self.assertTrue(row['clean'])

    def test_deadline_and_gap(self):
        signal(self.s)
        tick(self.s,3000)
        tick(self.s,3603006,lag=11000)
        self.assertEqual(len(self.rows('active')),1)
        tick(self.s,3606000)
        row, = self.rows('closed')
        self.assertEqual(row['reason'],'TIMEOUT')
        self.assertFalse(row['clean'])
        self.assertIn('EXIT_OVERDUE',json.loads(row['data'])['flags'])

    def test_funding_and_frozen_outcomes(self):
        signal(self.s)
        signal(self.s,symbol='ETHUSDT')
        tick(self.s,3000,with_funds=False)
        tick(self.s,6000,symbols=('ETHUSDT',),next_fund=3666000)
        self.assertIn('["FUNDING_STALE"]',self.reasons())
        self.assertIn('["FUNDING_NEAR"]',self.reasons())
        self.assertFalse(self.rows('fills'))

    def test_probe(self):
        c = Clock()
        samples = [Probe(i*100000000,i*100000000+20000000,T+100*i+10,T+100*i+20)
                   for i in range(3)]
        c.calibrate(samples)
        self.assertTrue(c.valid)
        self.assertFalse(c.probe.bounds(400000000,T+1500)['trusted'])
        self.assertFalse(c.probe.bounds(181000000000,T+181000)['trusted'])
        c.calibrate(samples[:2]+[Probe(200000000,220000000,T+300,T+220)])
        self.assertFalse(c.valid)

    def test_trace_and_cursor(self):
        from scalp_v011.review import explain
        signal(self.s)
        tick(self.s,3000)
        tick(self.s,6000,100.8)
        page = status(self.path)
        self.assertEqual(len(page['closed']),1)
        self.assertEqual(status(self.path,after=page['cursor'])['closed'],[])
        trace = explain(self.path,page['closed'][0]['signal'])
        self.assertEqual([x['stage'] for x in trace['fills']],['ENTRY','EXIT'])
        self.assertEqual(trace['position']['reason'],'TARGET')
        self.assertEqual(trace['scan']['features']['ts'],T-1)
        self.assertEqual(trace['coverage'],'REST_SAMPLED')
        with self.assertRaises(ValueError):
            status(self.path,limit=51)

    def test_clock_loss_exit_uncertain(self):
        signal(self.s)
        tick(self.s,3000)
        stamp = self.clock.stamp
        self.clock.stamp = lambda: dict(stamp(),trusted=False)
        tick(self.s,6000,99.5)
        row, = self.rows('closed')
        self.assertEqual(row['reason'],'STOP')
        self.assertIsNone(row['r'])
        self.assertIn('CLOCK_UNCERTAIN',json.loads(row['data'])['flags'])
