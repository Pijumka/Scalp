from contextlib import closing
from pathlib import Path
import json
import sqlite3
import time
from unittest.mock import patch

from scalp_v011.api import API
from scalp_v011.health import Health
from scalp_v011.review import replay
from scalp_v011.storage import decode_event, encode
from .helpers import Research,T,BTC,signal,tick
from .de_data import populate


class RecoveryDE(Research):
    def test_transient_error_at_each_stage(self):
        for point in ['before_append','before_durable','durable','begin','exit_fill',
                      'closed','removed','before_commit','after_commit']:
            with self.subTest(point=point):
                self._run_fault(point)

    def _run_fault(self,point):
        from scalp_v011.runner import Session
        from scalp_v011.storage import initialize
        from .helpers import FakeClock
        path = self.path.with_name(point+'.sqlite')
        initialize(path)
        with closing(Session(path,FakeClock())) as s:
            s.send('start')
            signal(s)
            tick(s,3000)
            hits = []
            def fail(location):
                if not hits and point==location:
                    hits.append(point)
                    ex = sqlite3.OperationalError('simulated transient failure')
                    ex.sqlite_errorcode = sqlite3.SQLITE_IOERR
                    raise ex
            s.store.fault = fail
            tick(s,6000,99.5)
            tick(s,9000,100.8)
            self.assertEqual(hits,[point])
            self.assertFalse(s.store.failed)
            rows = s.store.db.execute('SELECT * FROM closed').fetchall()
            self.assertEqual(len(rows),1)
            self.assertEqual(rows[0]['reason'],'STOP')
            self.assertEqual(rows[0]['ts'],T+6000)
            self.assertAlmostEqual(rows[0]['r'],-1.3826387171648367)
        self.assertTrue(replay(path)['digest'])

    def test_real_busy_recovers_original_input(self):
        import threading
        signal(self.s)
        tick(self.s,3000)
        health = Health(self.path)
        self.s.store.monitor = health
        with closing(sqlite3.connect(self.path,check_same_thread=False)) as blocker:
            blocker.execute('BEGIN IMMEDIATE')
            release = threading.Timer(.36,blocker.rollback)
            release.start()
            tick(self.s,6000,99.5)
            release.join()
        row, = self.rows('closed')
        self.assertEqual(row['ts'],T+6000)
        changes = [x[2] for x in health.changes if x[1]=='storage']
        self.assertEqual(changes[-2:],['RECOVERING','OK'])

    def test_prepared_confirmation_cannot_reprice(self):
        signal(self.s)
        self.clock.ms = T+3000
        ns = self.clock.stamp()['ns']
        result = dict(quotes={BTC:dict(ts=T+3000,bid=99.995,ask=100.005)},
                      request_ns=ns-100000000,received_ns=ns-10,request_boot=self.s.boot)
        funds = {BTC:dict(rate=.0001,next=T+28800000,ts=T,mark=100)}
        with patch('scalp_v011.runner.time.sleep',side_effect=AssertionError):
            pending = self.s.prepare_book(result,funds)
            self.assertGreater(pending['confirmation_wait_ms'],0)
            self.assertFalse(self.rows('fills'))
            self.clock.ms += 10
            self.s.commit_book(pending)
        self.assertEqual(self.rows('fills')[0]['ts'],T+3010)
        self.assertEqual(decode_event(self.rows('events')[-1])['quotes'][BTC]['ts'],T+3000)


class Reads(Research):
    def setUp(self):
        super().setUp()
        self.health = Health(self.path)
        self.api = API(self.path,self.health)
        self.addCleanup(self.api.close)

    def test_page_snapshot_and_filters(self):
        populate(self.db,[dict(r=i/1000,ts=T+i//3) for i in range(1000)],split=True)
        page = self.api.get('shadow/closed',{})
        ids = [r['id'] for r in page['items']]
        populate(self.db,[dict(r=1,ts=T+5)],start=1001)
        with self.assertRaises(ValueError):
            self.api.get('shadow/closed',dict(cursor=page['cursor'],side='-1'))
        while page['cursor']:
            page = self.api.get('shadow/closed',dict(cursor=page['cursor']))
            ids += [r['id'] for r in page['items']]
        self.assertEqual(ids,list(range(1000,0,-1)))
        for row in self.api.get('shadow/closed',dict(symbol='BTCUSDT'))['items']:
            self.assertEqual(row['symbol'],'BTCUSDT')
        self.assertEqual(len(self.api.get('signals',dict(limit='10'))['items']),10)
        self.assertFalse(self.api.get('legacy',{})['items'])

    def test_open_delta_and_reset(self):
        signal(self.s)
        tick(self.s,3000)
        page = self.api.get('shadow/open',{})
        self.assertTrue(page['reset'])
        self.assertEqual(len(page['changed']),1)
        self.assertFalse(self.api.get('shadow/open',dict(since_rev=page['rev']))['changed'])
        tick(self.s,6000,99.5)
        self.assertEqual(self.api.get('shadow/open',dict(since_rev=page['rev']))['removed_ids'],[1])
        self.assertTrue(self.api.get('shadow/open',dict(since_rev=700))['reset'])

    def test_aggregate_cache_invalidation(self):
        def stats():
            for _ in range(100):
                v=self.api.get('statistics',{'chart':'0'})
                if not v.get('computing'):
                    return v
                time.sleep(.005)
            self.fail('slow statistics')
        self.assertEqual(stats()['total'],0)
        signal(self.s)
        tick(self.s,3000)
        tick(self.s,6000,100.8)
        self.assertEqual(stats()['total'],1)
        self.assertFalse(stats()['curve'])
        self.assertNotIn('closed',self.api.get('status',{}))

    def test_monitor_per_symbol_and_storage(self):
        h = self.health
        stamp = self.clock.stamp()
        h.progress(self.s.store.state(),stamp,0)
        h.observe('book',{'ETHUSDT':dict(ts=stamp['ms'],bid=99,ask=101)},stamp)
        h.poll()
        snap = h.snapshot()
        self.assertIsNone(snap['quotes'][BTC])
        self.assertEqual(snap['components']['quotes']['state'],'DEGRADED')
        h.note('storage','RECOVERING','LOCKED')
        self.assertIn('storage',h.blocked())
        h.note('storage','OK')
        self.assertNotIn('storage',h.blocked())
        h.last_progress -= 40
        h.poll()
        self.assertFalse(h.snapshot()['alive'])

    def test_durable_data_not_mixed_with_legacy(self):
        from scalp_v011.legacy import migrate
        from .test_legacy import Legacy
        fixture = Legacy()
        self.addCleanup(fixture.doCleanups)
        source,target = fixture.snapshot()
        migrate(source,target)
        with closing(API(target,Health(target))) as api:
            self.assertEqual(len(api.get('legacy',dict(cohort='paper'))['items']),1)
            self.assertEqual(len(api.get('legacy',dict(cohort='shadow'))['items']),20)
            self.assertEqual(api.get('shadow/closed',{})['items'],[])
            self.assertEqual(api.get('status',{})['closed_rev'],0)

    def test_isolated_symbol_recovery(self):
        h = self.health
        stamp = self.clock.stamp()
        h.observe('book',{},stamp)
        for i in range(3):
            h.observe('book',{BTC:dict(ts=stamp['ms']+i,bid=99,ask=100)},stamp)
            self.assertEqual(BTC in h.quarantined(),i<2)
        self.assertIn('ETHUSDT',h.quarantined())

    def test_invalid_panel_config_does_not_abort_monitoring(self):
        import threading
        from scalp_v011.runner import run
        self.s.close()
        stop = threading.Event()
        stop.set()
        with patch('builtins.print') as log:
            run(self.path,stop,web=dict(password=None,port=0))
        log.assert_called_once()
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute('SELECT kind FROM events ORDER BY seq DESC LIMIT 1').fetchone()[0],
                             'finish')
