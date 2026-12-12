from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
import scalp_ai_v01 as base

from scalp_v011.legacy import migrate
from scalp_v011.review import replay
from scalp_v011.storage import connect, file_sha


class Legacy(unittest.TestCase):
    def snapshot(self, **fields):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        lab = base.Lab(root/'original.sqlite')
        self.addCleanup(lab.db.close)
        lab.s.update(balance=98.,equity=98.,day_halt=True)
        lab.s.update(fields)
        for i in range(120):
            item = dict(r=2 if i%4 else -1, pnl=2 if i%4 else -1, grp='old',
                        gap=False, extra='unknown field')
            lab.db.execute("INSERT INTO trades(cohort,grp,data) VALUES('shadow','old',?)",
                           (json.dumps(item),))
        self.assertTrue(base.eligible(lab.rows('shadow','old')))
        lab.db.execute("INSERT INTO trades(cohort,grp,data) VALUES('paper','old',?)",
                       (json.dumps(dict(r=-4,pnl=-2,grp='old',gap=True)),))
        lab.save()
        self.assertTrue((root/'original.sqlite-wal').exists())
        with closing(sqlite3.connect(root/'backup.sqlite')) as backup:
            lab.db.backup(backup)
        return root/'backup.sqlite',root/'new.sqlite'

    def test_two_independent_imports(self):
        src, dst = self.snapshot()
        digest = file_sha(src)
        for path in [dst,dst.with_suffix('.copy')]:
            migrate(src,path)
            with closing(connect(path)) as db, closing(connect(src,immutable=True)) as old:
                self.assertEqual([tuple(x) for x in old.execute('SELECT id,cohort,grp,cast(data as blob) FROM trades')],
                                 [tuple(x) for x in db.execute('SELECT * FROM legacy ORDER BY id')])
                self.assertEqual(db.execute('SELECT count(*) FROM closed').fetchone()[0],0)
                state = db.execute('SELECT * FROM runtime').fetchone()
                self.assertFalse(state['running'])
                self.assertTrue(json.loads(state['account'])['day_halt'])
                self.assertEqual(json.loads(state['account'])['balance'],98)
            replay(path)
            self.assertEqual(file_sha(src),digest)
            with self.assertRaises(FileExistsError):
                migrate(src,path)

    def test_reject_unsafe_snapshot(self):
        for fields in (dict(running=True),dict(positions={'btc':{}}),dict(shadow={'s':{}}),
                       dict(balance=99,equity=99)):
            src,dst = self.snapshot(**fields)
            with self.assertRaises(ValueError):
                migrate(src,dst)
            self.assertFalse(dst.exists())
            with self.assertRaises(ValueError):
                migrate(src.with_name('original.sqlite'),dst)
