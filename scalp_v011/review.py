"""Offline replay of retained causal evidence. Compact, cursor-based status."""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import tempfile

from .engine import apply
from .risk import LOCK
from .rules import net
from .storage import (Store, checked_series, connect, decode_event, encode, initialize,
                      verify)


def facts(db):
    h = hashlib.sha256()
    for table in ('runtime','slots','signals','decisions','active','fills','closed','outcomes'):
        for row in db.execute(f'SELECT * FROM {table} ORDER BY rowid'):
            h.update(encode([table,*row]).encode())
    return h.hexdigest()


def replay(path):
    with closing(connect(path)) as src, tempfile.TemporaryDirectory() as tmp:
        src.execute('BEGIN')
        series = checked_series(src)
        verify(src)
        dst = Path(tmp)/'replay.sqlite'
        from .risk import Account
        initialize(dst, account=Account(**json.loads(series['initial'])), series_id=series['id'])
        with closing(Store(dst,apply)) as copy:
            for event in src.execute('SELECT * FROM events ORDER BY seq'):
                if copy.accept(decode_event(event)) != event['seq']:
                    raise ValueError('replay sequence mismatch')
            digest = facts(src)
            if facts(copy.db) != digest:
                raise ValueError('replay mismatch or unapplied event')
            return dict(seq=copy.state()['applied'],digest=digest)


def status(path, after=0, limit=10):
    if not 0 <= limit <= 50 or after < 0:
        raise ValueError('invalid page')
    with closing(connect(path)) as db:
        db.execute('BEGIN')
        row = db.execute('SELECT * FROM runtime').fetchone()
        series = db.execute('SELECT id FROM series').fetchone()[0]
        latest = db.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
        active = [dict(x) for x in db.execute(
            "SELECT signal,stage,symbol,grp FROM active ORDER BY signal LIMIT 80")]
        recent = [dict(x) for x in db.execute(
            'SELECT id,ts,signal,symbol,grp,reason,r,clean FROM closed WHERE id>? ORDER BY id LIMIT ?',
            (after,limit))]
        return dict(series=series,applied=row['applied'],pending=latest-row['applied'],
                    research_enabled=bool(row['running']),paper=LOCK,
                    active=active,closed=recent,cursor=recent[-1]['id'] if recent else after)


def explain(path, signal_id):
    """Return one decision trace; keep other symbols and unrelated trades off the wire."""
    with closing(connect(path)) as db:
        db.execute('BEGIN')
        series = db.execute('SELECT id,digest FROM series').fetchone()
        signal = db.execute('SELECT * FROM signals WHERE id=?',(signal_id,)).fetchone()
        if signal is None:
            raise ValueError('unknown signal')
        scan = decode_event(db.execute('SELECT * FROM events WHERE seq=?',
                                       (signal['slot'],)).fetchone())
        symbol = scan['symbol']
        decisions = []
        for d in db.execute('SELECT * FROM decisions WHERE signal=? ORDER BY seq,cohort',
                            (signal_id,)):
            step = dict(d)
            step.update(reasons=json.loads(d['reasons']),detail=json.loads(d['detail']))
            decisions.append(step)
        fills = []
        for f in db.execute('SELECT * FROM fills WHERE signal=? ORDER BY seq',(signal_id,)):
            event = decode_event(db.execute('SELECT * FROM events WHERE seq=?',
                                            (f['seq'],)).fetchone())
            fills.append(dict(f, quote=event['quotes'][symbol],fund=event['funds'].get(symbol),
                              ready=event['ready'].get(str(signal_id)),
                              request_ns=event['request_ns'],received_ns=event['received_ns'],
                              processing_ns=event['ns'],lower=event['lo'],upper=event['hi']))
        snapshot = db.execute('SELECT data FROM active WHERE signal=? UNION ALL '
                              'SELECT data FROM closed WHERE signal=?',(signal_id,signal_id)).fetchone()
        position = json.loads(snapshot[0]) if snapshot else None
        if position and 'entry' in position and 'closed' not in position:
            uncertain = {'COVERAGE_UNKNOWN','FUNDING_UNKNOWN','CLOCK_UNCERTAIN'} & set(position['flags'])
            if uncertain:
                position.update(pnl=None,r=None,mfe=None,mae=None,mfe_ms=None,mae_ms=None,
                                mfe_usdt=None,mae_usdt=None)
            else:
                pnl = net(position,position['mark'])
                position.update(pnl=pnl,r=pnl/position['r0'])
        return dict(series=dict(series),signal=dict(signal),scan=scan,decisions=decisions,
                    fills=fills,position=position,
                    coverage='REST_SAMPLED')
