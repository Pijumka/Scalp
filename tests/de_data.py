"""Query fixtures only. Not a substitute for replays of the real ledger."""
from scalp_v011.rules import SYMBOLS
from scalp_v011.storage import encode, transaction
from .helpers import T


def populate(db, values, start=1, split=False, extra_signals=0):
    """Populate real read schema via the production close trigger."""
    with transaction(db):
        seq = db.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
        for i, row in enumerate(values,start):
            seq += 1
            r = row.get('r')
            ts = row.get('ts',T+i*900000)
            opened = row.get('opened',ts-45000)
            symbol = row.get('symbol',SYMBOLS[(i-1)%8] if split else SYMBOLS[0])
            iv = '15m' if split and i%2 else '5m'
            strategy = ('breakout','pullback','reversion')[i%3] if split else 'breakout'
            side = -1 if split and i%2 else 1
            regime = 'range' if strategy=='reversion' else 'down' if side<0 else 'up'
            grp = ':'.join([strategy,iv,regime])
            flags = row.get('flags',[] if r is not None else ['COVERAGE_UNKNOWN'])
            reason = row.get('reason','TARGET' if (r or 0)>0 else 'STOP')
            data = dict(opened=opened,closed=ts,fee=row.get('fee',.02),funding=row.get('funding',0),
                        status='CLOSED_OBSERVED' if r is not None else 'CLOSED_UNCERTAIN',
                        entry=100,exit=100+(r or 0),gross=r,r0=1,mfe=row.get('mfe'),
                        mae=row.get('mae'),flags=flags,reason=reason)
            db.execute("INSERT INTO events VALUES(?,?,'fixture',X'00','fixture')",(seq,'q'+str(seq)))
            db.execute("INSERT INTO slots VALUES(?,?,?,?,'CANDIDATES')",(seq,symbol,iv,T+i*300000))
            db.execute('INSERT INTO signals VALUES(?,?,?,?,?,?)',
                       (i,seq,strategy,side,regime,row.get('episode',i//3)))
            db.execute("INSERT INTO decisions VALUES(?,?,'PAPER','REJECTED',?,?)",
                       (i,seq,encode(['FROZEN_VALIDATION']),'{}'))
            db.execute("INSERT INTO decisions VALUES(?,?,'SHADOW','OPEN',?,?)",
                       (i,seq,encode(['FIRST_CAUSAL_QUOTE']),'{}'))
            for k in range(extra_signals):
                sid = 10000000*(k+1)+i
                db.execute('INSERT INTO signals VALUES(?,?,?,?,?,?)',
                           (sid,seq,'test'+str(k),side,regime,i//3))
                db.execute("INSERT INTO decisions VALUES(?,?,'SHADOW','REJECTED',?,?)",
                           (sid,seq,encode(['SPREAD_LIMIT']),'{}'))
                db.execute("INSERT INTO decisions VALUES(?,?,'PAPER','REJECTED',?,?)",
                           (sid,seq,encode(['FROZEN_VALIDATION']),'{}'))
            db.execute("INSERT INTO closed VALUES(?,?,'SHADOW',?,?,?,?,?,?,?,?,?)",
                       (i,i,symbol,grp,seq,ts,reason,r,r,int(not flags and r is not None),encode(data)))
        db.execute('UPDATE runtime SET applied=?',(seq,))
