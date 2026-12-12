"""Read only standalone, quiescent v0.1 backup files. Never open production paths."""
import hashlib
import json
import math
from datetime import date
from pathlib import Path

from .risk import Account
from .storage import connect, file_sha, initialize, verify


def digest_rows(state, rows):
    h = hashlib.sha256()
    h.update(len(state).to_bytes(8, 'big'))
    h.update(state)
    for row in rows:
        for field in row:
            value = field if isinstance(field, bytes) else json.dumps(field).encode()
            h.update(len(value).to_bytes(8, 'big'))
            h.update(value)
    return h.hexdigest()


def migrate(snapshot, destination):
    """Fail closed on WAL, open positions, unpaused scans or irreconcilable balance."""
    path = Path(snapshot).resolve(strict=True)
    if path == Path(destination).resolve():
        raise ValueError('destination must be new')

    def check_offline():
        if any(Path(str(path)+suffix).exists() for suffix in ('-wal','-shm','-journal')):
            raise ValueError('supply a standalone SQLite backup without sidecars')
        return file_sha(path)

    before = check_offline()

    def copy(db):
        source = connect(path, immutable=True)
        try:
            verify(source)
            if set(x[0] for x in source.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")) != {'state','trades'}:
                raise ValueError('unexpected tables')
            for table, columns in [('state',['id','data']), ('trades',['id','cohort','grp','data'])]:
                if [x[1] for x in source.execute(f'PRAGMA table_info({table})')] != columns:
                    raise ValueError('unexpected columns')
            state, = source.execute('SELECT id,CAST(data AS BLOB) FROM state').fetchall()
            raw = state[1]
            data = json.loads(raw)
            if (state[0] != 1 or data['running'] is not False or data['shadow'] != {}
                    or data['positions'] != {}):
                raise ValueError('pause and drain all positions in v0.1 first')
            account = Account(**{k:data[k] for k in ('day','balance','equity','peak','day_start',
                                                     'day_halt','halt')})
            date.fromisoformat(account.day)
            if (not all(math.isfinite(x) for x in (account.balance, account.equity,
                                                    account.peak, account.day_start))
                    or not math.isclose(account.equity,account.balance,abs_tol=1e-6,rel_tol=0)
                    or account.peak < account.equity or account.peak < 100
                    or type(account.halt) is not bool or type(account.day_halt) is not bool):
                raise ValueError('invalid account')
            query = 'SELECT id,cohort,grp,CAST(data AS BLOB) FROM trades ORDER BY id'
            total = 0
            balance = 100.
            for row in source.execute(query):
                item = json.loads(row[3])
                if (row[1] not in ('paper','shadow') or not math.isfinite(item['r'])
                        or not math.isfinite(item['pnl']) or row[2] != item['grp']):
                    raise ValueError('invalid legacy trade')
                if row[1] == 'paper':
                    balance += item['pnl']
                db.execute('INSERT INTO legacy VALUES(?,?,?,?)', tuple(row))
                total += 1
            if not math.isclose(balance,account.balance,abs_tol=1e-6,rel_tol=0):
                raise ValueError('balance mismatch')
            digest = digest_rows(raw, source.execute(query))
            db.execute("INSERT INTO legacy_source VALUES('legacy_v0_1',?,?,?,?)",
                       (raw,digest,total,before))
            saved = db.execute('SELECT data FROM legacy_source').fetchone()[0]
            if (digest_rows(saved, db.execute('SELECT * FROM legacy ORDER BY id')) != digest
                    or check_offline() != before):
                raise ValueError('history changed during migration')
            return account
        finally:
            source.close()

    initialize(destination, importer=copy)
