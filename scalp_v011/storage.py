"""One file per immutable series. No mutable portfolio cache, one process writer."""
from contextlib import contextmanager
from dataclasses import asdict
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import uuid
import zlib

from . import BASE_COMMIT, BASE_SHA256, VERSION, rules
from .risk import Account

ROOT = Path(__file__).parent
VERSION_FIELDS = dict(strategy='rules-v01', features='ohlcv-simple-v01',
                      execution='rest-causal-v011-f', risk='risk-v011-f',
                      quality='rest-quality-v011-f', clock='utc-bounds-v1',
                      statistics='descriptive-v011-de', schema=103, codec='dict1-sha256')


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def file_sha(path):
    with open(path, 'rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def manifest():
    params = {k: v for k, v in vars(rules).items() if k.isupper()}
    # Include the exact implementation of every threshold and indicator, even
    # constants local to a pure function. Refuse silent changes within one series.
    params['rules_sha256'] = file_sha(ROOT/'rules.py')
    files = {p.name: file_sha(p) for p in sorted(ROOT.glob('*.py'))}
    files['schema.sql'] = file_sha(ROOT/'schema.sql')
    return dict(base_commit=BASE_COMMIT, base_sha=BASE_SHA256, app=VERSION,
                versions=VERSION_FIELDS, files=files, parameters=params,
                symbols=rules.SYMBOLS, promotion='FROZEN_VALIDATION',
                evidence='REST_SAMPLED',
                parameters_sha=sha(encode(params).encode()), source='Binance USDT-M REST')


def connect(path, writable=False, immutable=False):
    uri = Path(path).resolve().as_uri() + ('?mode=rw' if writable else '?mode=ro')
    conn = sqlite3.connect(uri + ('&immutable=1' if immutable else ''), uri=True,
                           isolation_level=None, timeout=.25)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA foreign_keys=ON')
    if writable:
        conn.execute('PRAGMA recursive_triggers=ON')
        conn.execute('PRAGMA synchronous=FULL')
        # Reclaim the high-water mark on reuse after a reader releases its
        # snapshot. This does not cap or truncate uncheckpointed WAL frames.
        conn.execute('PRAGMA journal_size_limit=8388608')
    return conn


@contextmanager
def transaction(db):
    db.execute('BEGIN IMMEDIATE')
    try:
        yield
        db.execute('COMMIT')
    except BaseException:
        if db.in_transaction:
            db.execute('ROLLBACK')
        raise


def initialize(path, *, account=None, importer=None, series_id=None, passport=None):
    """Only publish a verified complete file, never overwrite a history."""
    path = Path(path).absolute()
    if any(Path(str(path)+suffix).exists() for suffix in ('','-wal','-shm','-journal')):
        raise FileExistsError(path)
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        target = Path(tmp)/'new.sqlite'
        target.touch(mode=0o600)
        db = connect(target, writable=True)
        try:
            db.execute('PRAGMA journal_mode=WAL')
            db.executescript((ROOT/'schema.sql').read_text())
            with transaction(db):
                if importer:
                    account = importer(db)
                start = encode(asdict(account or Account('1970-01-01')))
                meta = encode(passport or manifest())
                db.execute('INSERT INTO series VALUES(?,?,?,?)',
                           (series_id or uuid.uuid4().hex, meta, sha(meta.encode()), start))
                db.execute('INSERT INTO runtime(singleton,account) VALUES(1,?)', (start,))
                for name in ('series','legacy','legacy_source','events','signals',
                             'decisions','fills','closed','slots','outcomes'):
                    for verb in ('UPDATE','DELETE'):
                        db.execute(f"""CREATE TRIGGER freeze_{name}_{verb} BEFORE {verb}
                            ON {name} BEGIN SELECT RAISE(ABORT,'immutable'); END""")
                for name in ('series','legacy','legacy_source'):
                    db.execute(f"""CREATE TRIGGER seal_{name} BEFORE INSERT
                        ON {name} BEGIN SELECT RAISE(ABORT,'sealed'); END""")
            verify(db)
            if db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0]:
                raise RuntimeError('busy checkpoint')
        finally:
            db.close()
        os.link(target, path)
        fd = os.open(path.parent, os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def verify(db):
    if (db.execute('PRAGMA integrity_check').fetchone()[0] != 'ok' or
            db.execute('PRAGMA foreign_key_check').fetchone()):
        raise RuntimeError('integrity check failed')


def checked_series(db):
    if db.execute('PRAGMA user_version').fetchone()[0] != 103:
        raise ValueError('incompatible schema')
    row = db.execute('SELECT * FROM series').fetchone()
    if not row or row['manifest'] != encode(manifest()) or sha(row['manifest'].encode()) != row['digest']:
        raise ValueError('incompatible research version: use the original release')
    return row


# Fixed, reproducible compression dictionary, independent of previous events.
# The canonical JSON and checksum include all fields, including uid and kind.
BOOK_DICT = encode(dict(
    boot='', confirmation_upper=0, confirmation_wait_ms=0, health_blocks=[],
    hi=0, kind='book', lo=0, ms=0, ns=0, quarantine=[], ready={}, received_ns=0,
    request_boot='', request_ns=0, rtt_ms=0, trusted=True, uid='',
    quotes={k:dict(ask=0,bid=0,ts=0) for k in rules.SYMBOLS},
    funds={k:dict(mark=0,next=0,rate=0,ts=0) for k in rules.SYMBOLS})).encode()


def pack(raw):
    codec = zlib.compressobj(5, zdict=BOOK_DICT)
    return codec.compress(raw) + codec.flush()


def decode_event(row):
    codec = zlib.decompressobj(zdict=BOOK_DICT)
    raw = codec.decompress(row['payload'])
    if not codec.eof or codec.unused_data or hashlib.sha256(raw).digest() != row['digest']:
        raise ValueError('event checksum mismatch')
    event = json.loads(raw)
    if event['uid'] != row['uid'] or event['kind'] != row['kind']:
        raise ValueError('event identity mismatch')
    return event


class Store:
    """Append before applying. Only retry the same canonical event under the writer lock."""
    def __init__(self, path, apply, fault=lambda point: None, monitor=None):
        self.path = Path(path).resolve()
        self.monitor = monitor
        self.lock = open(Path(path).resolve(), 'rb')
        self.db = None
        self.failed = True
        self.apply = apply
        self.fault = fault
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.db = connect(path, writable=True)
            self.series = checked_series(self.db)
            if self.db.execute('PRAGMA journal_mode').fetchone()[0] != 'wal':
                raise ValueError('WAL required')
            applied = self.state()['applied']
            last = self.db.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
            if (last < applied or last > applied+1 or
                    self.db.execute('SELECT count(*) FROM events').fetchone()[0] != last or
                    (last and self.db.execute('SELECT min(seq) FROM events').fetchone()[0] != 1)):
                raise ValueError('invalid checkpoint')
            if last:
                decode_event(self.db.execute('SELECT * FROM events WHERE seq=?',(last,)).fetchone())
            if last > applied:
                self._retry(lambda: self._resume(last))
            self.failed = False
        except BaseException:
            if self.monitor:
                self.monitor.note('storage','BLOCKED','STARTUP_FAILED')
            self.close()
            raise

    def state(self):
        return self.db.execute('SELECT * FROM runtime').fetchone()

    def close(self):
        if self.db is not None:
            self.db.close()
        self.lock.close()

    def _apply(self, seq):
        with transaction(self.db):
            row = self.db.execute('SELECT * FROM events WHERE seq=?', (seq,)).fetchone()
            if seq != self.state()['applied']+1:
                raise ValueError('out of order')
            self.fault('begin')
            self.apply(self.db, seq, decode_event(row), self.fault)
            self.db.execute('UPDATE runtime SET applied=?', (seq,))
            self.fault('before_commit')
        self.fault('after_commit')

    def _resume(self, seq):
        if self.state()['applied'] < seq:
            self._apply(seq)
        if self.state()['applied'] != seq:
            raise ValueError('recovery checkpoint conflict')
        return seq

    def _retry(self, operation):
        for delay in (.10, .25, .50, 1., None):
            try:
                result = operation()
            except sqlite3.OperationalError as exc:
                code = getattr(exc, 'sqlite_errorcode', 0) & 255
                retry = delay is not None and code in (
                    sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_IOERR)
                if self.monitor:
                    self.monitor.note('storage', 'RECOVERING' if retry else 'BLOCKED',
                                      getattr(exc,'sqlite_errorname','SQLITE_ERROR'))
                if not retry:
                    raise
                time.sleep(delay)
                if code == sqlite3.SQLITE_IOERR:
                    # Re-read the actual checkpoint after an ambiguous commit.
                    # Never create a replacement file or switch series.
                    self.db.close()
                    if not os.path.samestat(os.fstat(self.lock.fileno()), self.path.stat()):
                        raise RuntimeError('database identity changed')
                    self.db = connect(self.path, writable=True)
                    if checked_series(self.db)['id'] != self.series['id']:
                        raise RuntimeError('series changed')
                continue
            if self.monitor:
                self.monitor.note('storage','OK')
            return result

    def accept(self, event):
        if self.failed:
            raise RuntimeError('storage halted, reopen and recover')
        self.failed = True
        raw = encode(event).encode()
        try:
            seq = self._retry(lambda: self._accept_raw(raw, event['uid'], event['kind']))
        except BaseException:
            if self.monitor:
                self.monitor.note('storage','BLOCKED','REOPEN_REQUIRED')
            raise
        self.failed = False
        return seq

    def _accept_raw(self, raw, uid, kind):
        digest = hashlib.sha256(raw).digest()
        found = self.db.execute('SELECT seq,digest FROM events WHERE uid=?',
                                (uid,)).fetchone()
        if found:
            if found['digest'] != digest:
                raise ValueError('conflicting event')
            if found['seq'] > self.state()['applied']:
                return self._resume(found['seq'])
            return found['seq']
        payload = pack(raw)
        self.fault('before_append')
        with transaction(self.db):
            seq = self.db.execute('INSERT INTO events(uid,kind,payload,digest) VALUES(?,?,?,?)',
                                  (uid,kind,payload,digest)).lastrowid
            self.fault('before_durable')
        self.fault('durable')
        return self._resume(seq)
