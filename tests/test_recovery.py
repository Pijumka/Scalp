from contextlib import closing
import json
import multiprocessing
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest

from scalp_v011.engine import apply
from scalp_v011.review import facts, replay
from scalp_v011.runner import Session
from scalp_v011.storage import Store, decode_event, initialize
from .helpers import BTC, FakeClock, Research, signal, tick


def crash(path, point, symbols, occurrence):
    clock = FakeClock()
    session = Session(path, clock)
    session.send('start')
    for symbol in symbols:
        signal(session, symbol)
    tick(session,3000,symbols=symbols)
    calls = 0

    def terminate(where):
        nonlocal calls
        if where == point:
            calls += 1
            if calls == occurrence:
                os._exit(73)

    session.store.fault = terminate
    tick(session,6000,99.5,symbols=symbols)
    os._exit(74)


class Recovery(unittest.TestCase):
    def test_real_process_exit(self):
        repetitions = int(os.environ.get('SCALP_REPEAT_CRASH','1'))
        ctx = multiprocessing.get_context('fork')
        for symbols in [(BTC,), (BTC,'ETHUSDT')]:
            for point in ['before_append','before_durable','durable','begin','exit_fill',
                          'closed','removed','before_commit','after_commit']:
                for i in range(repetitions):
                    with self.subTest(point=point,symbols=symbols,i=i), tempfile.TemporaryDirectory() as d:
                        path = Path(d)/'crash.sqlite'
                        initialize(path)
                        count = len(symbols) if point in ('exit_fill','closed','removed') else 1
                        proc = ctx.Process(target=crash,args=(path,point,symbols,count))
                        proc.start()
                        proc.join(10)
                        self.assertEqual(proc.exitcode,73)
                        clock = FakeClock()
                        with closing(Session(path,clock)) as restored:
                            tick(restored,9000,100.8,symbols=symbols)
                            db = restored.store.db
                            rows = db.execute('SELECT * FROM closed').fetchall()
                            self.assertEqual(len(rows),len(symbols))
                            self.assertEqual(db.execute('SELECT count(*) FROM fills').fetchone()[0],
                                             len(symbols)*2)
                            for row in rows:
                                if point in ('before_append','before_durable'):
                                    self.assertIsNone(row['r'])
                                    self.assertFalse(row['clean'])
                                    self.assertIn('COVERAGE_UNKNOWN',json.loads(row['data'])['flags'])
                                else:
                                    self.assertEqual(row['reason'],'STOP')
                                    self.assertAlmostEqual(row['r'],-1.3826387171648367)
                                    self.assertTrue(row['clean'])
                        self.assertEqual(replay(path),replay(path))


class DurableInbox(Research):
    def test_real_sql_error_rollback_and_duplicate(self):
        signal(self.s)
        tick(self.s,3000)
        self.db.execute("""CREATE TEMP TRIGGER fail BEFORE INSERT ON closed
                           BEGIN SELECT RAISE(ABORT,'test failure'); END""")
        before = facts(self.db)
        with self.assertRaises(sqlite3.IntegrityError):
            tick(self.s,6000,99.5)
        self.assertEqual(facts(self.db),before)
        with self.assertRaises(RuntimeError):
            tick(self.s,9000,100.8)
        self.s.store.close()
        with closing(Store(self.path,apply)) as db:
            row = db.db.execute('SELECT * FROM events ORDER BY seq DESC').fetchone()
            payload = decode_event(row)
            self.assertEqual(db.accept(payload),row['seq'])
            self.assertEqual(db.db.execute('SELECT reason FROM closed').fetchone()[0],'STOP')
            with self.assertRaises(ValueError):
                db.accept(dict(payload,ms=0))
        replay(self.path)

    def test_single_writer_and_lock(self):
        with self.assertRaises(BlockingIOError):
            Store(self.path,apply)
        with closing(sqlite3.connect(self.path)) as second:
            second.execute('BEGIN IMMEDIATE')
            with self.assertRaises(sqlite3.OperationalError):
                signal(self.s)
            self.assertTrue(self.s.store.failed)
            second.rollback()

    def test_restart_expiry_and_version(self):
        signal(self.s)
        self.s.store.close()
        with closing(Session(self.path,self.clock)) as restored:
            tick(restored,3000)
            self.assertEqual(restored.store.db.execute('SELECT count(*) FROM fills').fetchone()[0],0)
        from unittest.mock import patch
        with patch('scalp_v011.storage.VERSION_FIELDS',{'execution':'future'}):
            with self.assertRaisesRegex(ValueError,'incompatible'):
                Store(self.path,apply)

    def test_sqlite_full_before_durability(self):
        signal(self.s)
        tick(self.s,3000)
        pages = self.db.execute('PRAGMA page_count').fetchone()[0]
        self.db.execute(f'PRAGMA max_page_count={pages}')
        with self.assertRaises(sqlite3.OperationalError) as err:
            self.s.send('book',padding=os.urandom(128*1024).hex())
        self.assertEqual(err.exception.sqlite_errorcode,sqlite3.SQLITE_FULL)
        self.s.store.close()
        with closing(Session(self.path,self.clock)) as restored:
            tick(restored,9000,100.8)
            row = restored.store.db.execute('SELECT * FROM closed').fetchone()
            self.assertIsNone(row['r'])
            self.assertIn('COVERAGE_UNKNOWN',json.loads(row['data'])['flags'])
        replay(self.path)

    def test_ledger_checksum(self):
        row = dict(self.rows('events')[-1])
        row['digest'] = '0'*64
        with self.assertRaisesRegex(ValueError,'checksum'):
            decode_event(row)
