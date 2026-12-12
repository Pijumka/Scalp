from contextlib import closing
import json
import os
import socket
import sqlite3
import time
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from deploy.snapshot import backup, restore
from scalp_v011.analytics import summarize
from scalp_v011.engine import apply
from scalp_v011.execution import update_funding
from scalp_v011.health import Health
from scalp_v011.market import PublicREST
from scalp_v011.review import facts, replay
from scalp_v011.risk import Account, RiskManager
from scalp_v011.runner import Session
from scalp_v011.storage import Store, decode_event, file_sha, initialize
from .de_data import populate
from .helpers import BTC,T,FakeClock,Research,signal,tick
from .lab_f import scan, quote, check
from .test_risk import candidate


class Order(Research):
    def test_quarantine_rejects_first_valid_snapshot_once(self):
        signal(self.s)
        h=Health(self.path)
        self.s.monitor=h
        h.observe('book',{},self.clock.stamp())
        tick(self.s,3000,spread=.08)
        h.recovering['book'].clear()
        tick(self.s,6000)
        self.assertEqual(json.loads(self.reasons()[-1]),['SPREAD_LIMIT','SOURCE_RECOVERING'])
        self.assertFalse(self.rows('fills'))

    def test_no_unknown_open_excursion_in_card(self):
        from scalp_v011.review import explain
        signal(self.s)
        tick(self.s,3000)
        self.assertIsNotNone(explain(self.path,1)['position']['r'])
        self.s.close()
        with closing(Session(self.path,self.clock)):
            row=explain(self.path,1)['position']
            for key in ('r','pnl','mfe','mae','mae_usdt'):
                self.assertIsNone(row[key])

    def test_receive_gap_is_not_masked_by_processing_delay(self):
        signal(self.s)
        tick(self.s,3000)
        tick(self.s,9000,lag=50)
        self.clock.ms=T+15000
        ns=self.clock.stamp()['ns']
        self.s.book(dict(request_boot=self.s.boot,request_ns=ns-30000000,received_ns=ns,
                        quotes={BTC:dict(ts=T+14950,bid=101,ask=101.01)}),{})
        self.assertIn('SLOW_SAMPLE',json.loads(self.rows('closed')[0]['data'])['flags'])

    def test_hole_and_corrupt_tail_block_reopening(self):
        signal(self.s)
        tick(self.s,3000)
        self.db.execute('DROP TRIGGER freeze_events_UPDATE')
        self.db.execute("UPDATE events SET digest=X'00' WHERE seq=4")
        self.s.store.close()
        with self.assertRaisesRegex(ValueError,'checksum'):
            Store(self.path,apply)
        with closing(sqlite3.connect(self.path)) as db:
            db.execute('DROP TRIGGER freeze_events_DELETE')
            db.execute('DELETE FROM events WHERE seq=2')
            db.commit()
        with self.assertRaisesRegex(ValueError,'checkpoint'):
            Store(self.path,apply)

    def delayed(self,delta,px):
        self.clock.ms=T+delta
        ns=self.clock.stamp()['ns']
        self.s.book(dict(request_boot=self.s.boot,request_ns=ns-700000000,
                         received_ns=ns-500000000,
                         quotes={BTC:dict(ts=T+delta-200,bid=px-.005,ask=px+.005)}),
                    {BTC:dict(ts=T+delta-800,rate=0,mark=100,next=T+28800000)})

    def test_queue_cannot_confirm_future_entry_or_exit(self):
        signal(self.s)
        self.delayed(3000,100)
        self.assertIn('UNCONFIRMED_EXCHANGE_TIME',self.reasons()[-1])
        self.assertFalse(self.rows('fills'))
        tick(self.s,6000)
        self.delayed(9000,101)
        self.assertFalse(self.rows('closed'))
        tick(self.s,12000,99)
        self.assertEqual(self.rows('closed')[0]['reason'],'STOP')
        replay(self.path)

    def test_untrusted_start_never_poisons_recovery(self):
        self.s.send('pause')
        before=facts(self.db)
        with patch.object(self.clock,'stamp',return_value=dict(self.clock.stamp(),trusted=False)):
            self.assertIsNone(self.s.send('start'))
        self.assertEqual(facts(self.db),before)
        replay(self.path)

    def test_even_clean_shutdown_does_not_invent_coverage(self):
        signal(self.s)
        tick(self.s,3000)
        self.s.close()
        with closing(Session(self.path,self.clock)) as s:
            tick(s,6000,101)
            result=s.store.db.execute('SELECT quality,r,mfe,mae FROM outcomes').fetchone()
            self.assertEqual(tuple(result),('unknown',None,None,None))
        replay(self.path)

    def test_journal_codec_and_replace(self):
        row=self.rows('events')[0]
        self.assertEqual(len(row['digest']),32)
        with self.assertRaises(ValueError):
            decode_event(dict(row,payload=row['payload']+b'extra'))
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute('INSERT OR REPLACE INTO events SELECT * FROM events WHERE seq=1')
        replay(self.path)

    def test_missing_midnight_not_erased_by_later_flat_account(self):
        a=Account('2026-01-01',day_halt=True,halt=True)
        a=RiskManager.update(a,'2026-01-02',[candidate()])
        self.assertTrue(a.unknown)
        a=RiskManager.update(a,'2026-01-02')
        self.assertTrue(a.unknown and a.day_halt and a.halt)
        a=RiskManager.update(a,'2026-01-02',boundary=(99.,500))
        self.assertFalse(a.unknown or a.day_halt)
        self.assertTrue(a.halt)
        self.assertEqual(a.day_start,99.)
        for k in (dict(funding=float('nan')),dict(stop=110),dict(side=0)):
            self.assertIn('INVALID_PLAN',RiskManager.check(a,[],dict(candidate(),**k))['reasons'])

    def test_paper_frozen_large_winning_history(self):
        for start,count in [(1,60),(61,60),(121,9880)]:
            populate(self.db,[dict(r=1)]*count,start=start)
            result=summarize(self.db,{})
            self.assertEqual(result['clean']['wins'],start+count-1)
            self.assertFalse(result['eligible'])
            self.assertEqual(result['promotion'],'FROZEN_VALIDATION')
        self.assertFalse(self.rows('fills'))
        self.assertEqual(self.db.execute("SELECT count(*) FROM decisions WHERE cohort='PAPER' "
                                         "AND stage!='REJECTED'").fetchone()[0],0)

    def test_gap_boundaries_and_funding(self):
        from scalp_v011.execution import sample
        for gap,flags in [(6000,[]),(6001,['SLOW_SAMPLE']),(15000,['SLOW_SAMPLE']),
                          (15001,['DATA_GAP'])]:
            p=dict(qty=1,entry=100,side=1,r0=1,funding=0,opened=T,flags=[])
            for i in [0,gap]:
                sample(p,dict(bid=100,ask=100,ts=T+i),dict(ms=T+i,ns=i,boot='t'),i)
            self.assertEqual(p['flags'],flags)
        for side in (-1,1):
            p=dict(fund=dict(next=T,rate=.001,mark=100),side=side,qty=2,settlements=[],
                   flags=[],funding=0.)
            for _ in range(2):
                update_funding(p,None,dict(lo=T,hi=T+10))
            self.assertEqual(p['settlements'],[[T,-side*.2]])
            self.assertIn('FUNDING_UNKNOWN',p['flags'])

    def test_transient_fault_in_mass_close(self):
        scan(self.s,24,0)
        quote(self.s,3000)
        calls=[]
        def fail(k):
            if k=='closed':
                calls.append(k)
                if len(calls)==23:
                    err=sqlite3.OperationalError()
                    err.sqlite_errorcode=sqlite3.SQLITE_IOERR
                    raise err
        self.s.store.fault=fail
        quote(self.s,6000,True)
        self.assertEqual(len(calls),47)
        check(self.s.store.db,24)
        self.assertEqual(replay(self.path),replay(self.path))

    def test_both_adapters_canonical_replay(self):
        signal(self.s)
        tick(self.s,3000)
        tick(self.s,6000,99.5)
        events=[decode_event(r) for r in self.rows('events')]
        for i in range(3):
            for rest in (False,True):
                path=self.path.with_name(f'{rest}-{i}.sqlite')
                initialize(path)
                with closing(Store(path,apply)) as mirror:
                    for e in events:
                        if rest and e['kind']=='book':
                            q=e['quotes'][BTC]
                            rows=[dict(symbol=BTC,bidPrice=str(q['bid']),askPrice=str(q['ask']),time=q['ts'])]
                            with patch.object(PublicREST,'get',return_value=(rows,e['received_ns'])), \
                                 patch('scalp_v011.market.time.monotonic_ns',return_value=e['request_ns']):
                                e=dict(e,**PublicREST().book(e['boot']))
                        mirror.accept(e)
                    self.assertEqual(facts(mirror.db),facts(self.db))
                    self.assertEqual([decode_event(r) for r in mirror.db.execute(
                        'SELECT * FROM events ORDER BY seq')],events)


class Monitor(Research):
    def test_rate_limit_and_expired_funding_are_not_ready(self):
        h=Health(self.path)
        stamp=self.clock.stamp()
        h.observe('book',{BTC:dict(bid=100,ask=101,ts=stamp['ms'])},stamp)
        h.observe('funding',{BTC:dict(mark=100,next=stamp['hi']+1000,ts=stamp['ms'])},stamp)
        h.progress(self.s.store.state(),stamp,time.monotonic()+120)
        h.poll()
        self.assertFalse(h.snapshot()['ready_for_shadow'])
        self.assertEqual(h.parts['quotes']['state'],'BLOCKED')
        h.progress(self.s.store.state(),stamp,0)
        h.poll()
        self.assertTrue(h.snapshot()['ready_for_shadow'])
        h.progress(self.s.store.state(),dict(stamp,hi=stamp['hi']+2000),0)
        h.poll()
        self.assertEqual(h.parts['funding']['state'],'BLOCKED')
        self.assertFalse(h.snapshot()['ready_for_shadow'])

    def test_low_disk_skips_expensive_reports(self):
        from scalp_v011.api import API
        h=Health(self.path)
        h.note('disk','DEGRADED')
        with closing(API(self.path,h)) as api:
            self.assertTrue(api.get('statistics',{})['unavailable'])
            self.assertFalse(api.reports.jobs)
            self.assertEqual(api.get('status',{})['paper'],'FROZEN_VALIDATION')

    def test_watchdog_withholds_on_stall_and_history_survives(self):
        addr=str(self.path.with_suffix('.sock'))
        with socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM) as receiver, \
                patch.dict(os.environ,NOTIFY_SOCKET=addr):
            receiver.bind(addr)
            receiver.settimeout(3)
            h=Health(self.path)
            h.start_thread()
            try:
                self.assertEqual(receiver.recv(64),b'WATCHDOG=1')
                h.last_progress-=10
                with self.assertRaises(socket.timeout):
                    receiver.recv(64)
                self.assertEqual(h.parts['execution']['state'],'BLOCKED')
            finally:
                h.shutdown.set()
        for _ in range(3):
            h.note('storage','BLOCKED','TEST_FULL')
        h.note('storage','OK')
        with h.log.open('ab') as log:
            log.write(b'[123,')
        snap=Health(self.path).snapshot()
        self.assertEqual(snap['components']['incidents']['state'],'DEGRADED')
        self.assertEqual([x[2] for x in snap['incidents'] if x[1]=='storage'],['BLOCKED','OK'])
        self.assertIn('execution',[x[1] for x in snap['incidents']])

    def test_incident_io_failure_is_visible(self):
        h=Health(self.path)
        with patch('scalp_v011.health.os.write',side_effect=OSError):
            h.note('clock','BLOCKED')
        self.assertIn('incidents',h.blocked())

    def test_rate_limit_shared(self):
        for status in (418,429):
            market=PublicREST()
            ex=HTTPError('local',status,'backoff',{'Retry-After':'185'},None)
            before=time.monotonic()
            with patch('scalp_v011.market.request.urlopen',side_effect=ex) as http:
                with self.assertRaises(HTTPError):
                    market.funding()
                self.assertGreaterEqual(market.until,before+185)
                self.assertFalse(market.book('t')['quotes'])
                self.assertEqual(http.call_count,1)


class Snapshots(Research):
    def test_limit_reclaims_excess_wal_after_reader_releases(self):
        from scalp_v011.storage import connect
        from pathlib import Path
        wal=Path(str(self.path)+'-wal')
        signal(self.s)
        tick(self.s,3000)
        with closing(connect(self.path)) as read:
            read.execute('BEGIN')
            read.execute('SELECT applied FROM runtime').fetchone()
            for _ in range(14):
                self.s.send('pause',padding=os.urandom(600000).hex())
            self.assertGreater(wal.stat().st_size,8*2**20)
        busy,total,done=self.db.execute('PRAGMA wal_checkpoint(PASSIVE)').fetchone()
        self.assertEqual((busy,total),(0,done))
        tick(self.s,6000,99.5)
        self.assertLessEqual(wal.stat().st_size,8*2**20)
        self.assertEqual(self.rows('closed')[0]['reason'],'STOP')

    def test_live_wal_pending_stop_then_restore(self):
        signal(self.s)
        tick(self.s,3000)
        def fail(k):
            if k=='durable':
                raise RuntimeError('interrupt')
        self.s.store.fault=fail
        with self.assertRaises(RuntimeError):
            tick(self.s,6000,99.5)
        arc=self.path.with_suffix('.gz')
        doc=backup(self.path,arc)
        self.assertEqual(doc['metadata']['accepted'],doc['metadata']['applied']+1)
        paused=self.path.with_suffix('.paused')
        copy=restore(arc,paused,park=True)
        self.assertEqual(copy['paused_copy']['sha256'],file_sha(paused))
        self.assertEqual(replay(paused)['seq'],doc['metadata']['accepted']+3)
        from scalp_v011.review import status
        self.assertFalse(status(paused)['research_enabled'])
        self.assertEqual(status(paused)['closed'][0]['reason'],'STOP')
        dst=self.path.with_suffix('.restored')
        restore(arc,dst)
        self.assertEqual(file_sha(dst),doc['db_sha256'])
        with closing(Store(dst,apply)) as copy:
            self.assertEqual(copy.db.execute('SELECT reason FROM closed').fetchone()[0],'STOP')
        self.s.store.close()
        with closing(Store(self.path,apply)):
            pass
        self.assertEqual(replay(dst),replay(self.path))
        with self.assertRaises(FileExistsError):
            restore(arc,dst)
        with self.assertRaises(ValueError):
            restore(arc,dst.with_suffix('.old'),rollback=True)

    def test_no_space_and_corrupt_copy(self):
        archive=self.path.with_suffix('.gz')
        dest=self.path.with_suffix('.restore')
        with patch('deploy.snapshot.shutil.disk_usage') as usage:
            usage.return_value.free=10
            with self.assertRaises(OSError):
                backup(self.path,archive)
        self.assertFalse(archive.exists())
        backup(self.path,archive)
        with self.assertRaises(FileExistsError):
            backup(self.path,archive)
        with archive.open('ab') as f:
            f.write(b'bad')
        with self.assertRaises(ValueError):
            restore(archive,dest)
        self.assertFalse(dest.exists())

    def test_interrupted_import_unpublished(self):
        def interrupted(db):
            db.execute("INSERT INTO legacy VALUES(1,'shadow','a',x'00')")
            raise InterruptedError
        target=self.path.with_suffix('.new')
        with self.assertRaises(InterruptedError):
            initialize(target,importer=interrupted)
        self.assertFalse(target.exists())
