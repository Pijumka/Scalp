"""Single ordered consumer. All effects of one event share a single transaction."""
from dataclasses import asdict
from datetime import datetime, timezone
import json

from . import rules
from .execution import clock_ok, flag, fund_valid, observe, open_shadow, quote_error
from .risk import Account, LOCK, RiskManager
from .storage import encode


def decision(db, sid, seq, stage, reasons, detail=None, cohort='SHADOW'):
    db.execute('INSERT INTO decisions VALUES(?,?,?,?,?,?)',
               (sid,seq,cohort,stage,encode(reasons),encode(detail or {})))


def remove(db, sid):
    db.execute('DELETE FROM active WHERE signal=?',(sid,))


def day(ms):
    return datetime.fromtimestamp(ms/1000, timezone.utc).date().isoformat()


def scan(db, seq, e, state):
    symbol, iv, bar = e['symbol'], e['iv'], e['bar']
    if symbol not in rules.SYMBOLS or iv not in ('5m','15m'):
        raise ValueError('unsupported symbol or interval')
    prior = db.execute('SELECT id FROM slots WHERE symbol=? AND iv=? AND bar=?',
                       (symbol,iv,bar)).fetchone()
    if prior:
        return  # The repeated payload remains in events, not a second candidate.
    status = e.get('error')
    choices = []
    if not status:
        f, hour = e['features'], e['hour']
        if (not clock_ok(e) or not 0 < e['input_ns'] <= e['signal_ns'] <= e['ns']
                or e['bar_request_lower'] <= bar or bar != f['ts']
                or (bar+1) % rules.INTERVALS[iv] or bar >= e['lo']
                or hour['ts'] != (bar+1)//3600000*3600000-1
                or e['hi']-hour['ts'] >= 3610000):
            status = 'INVALID_INPUT_TIME'
        else:
            ctx = rules.regime(hour)
            choices = rules.candidates(f,ctx)
            status = 'CANDIDATES' if choices else 'NO_SETUP'
    db.execute('INSERT INTO slots VALUES(?,?,?,?,?)',(seq,symbol,iv,bar,status))
    for strategy, side in choices:
        sid = db.execute('INSERT INTO signals(slot,strategy,side,regime,episode) VALUES(?,?,?,?,?)',
                         (seq,strategy,side,ctx,(bar+1)//900000)).lastrowid
        decision(db,sid,seq,'REJECTED',[LOCK],cohort='PAPER')
        grp = f'{strategy}:{iv}:{ctx}'
        reasons = []
        if e.get('health_blocks'):
            reasons.append('HEALTH_HALT')
        if not state['running'] or e['start_revision'] != state['enabled_ms']:
            reasons.append('PAUSED')
        if state['enabled_ms'] is None or bar < state['enabled_ms']:
            reasons.append('BEFORE_ENABLE')
        if e['hi']-bar >= 120000:
            reasons.append('SIGNAL_EXPIRED')
        if db.execute('SELECT 1 FROM active WHERE symbol=? AND grp=?',(symbol,grp)).fetchone():
            reasons.append('SHADOW_OCCUPIED')
        if reasons:
            decision(db,sid,seq,'REJECTED',reasons)
        else:
            intent = dict(side=side, bar=bar, iv=iv, f=f, decision_ns=e['ns'],
                          decision_hi=e['hi'], boot=e['boot'])
            db.execute("INSERT INTO active VALUES(?,'SHADOW',?,?,'WAIT',?)",
                       (sid,symbol,grp,encode(intent)))
            decision(db,sid,seq,'WAIT_QUOTE',[strategy])


def fill(db, sid, stage, seq, e, p, price):
    db.execute("INSERT INTO fills VALUES(?,'SHADOW',?,?,?,?,?)",
               (sid,stage,seq,e['ms'],price,p['qty']))


def enter(db, seq, e, row, a, account, fault):
    sid, symbol = row['signal'], row['symbol']
    ready = e['ready'].get(str(sid))
    if not clock_ok(e):
        decision(db,sid,seq,'WAIT_QUOTE',['CLOCK_UNCERTAIN'])
        return
    if e['hi']-a['bar'] >= 120000:
        decision(db,sid,seq,'EXPIRED',['NO_CAUSAL_QUOTE'])
        remove(db,sid)
        return
    if (not ready or ready['boot'] != a['boot'] or ready['ns'] < a['decision_ns']
            or ready['hi'] < a['decision_hi']):
        decision(db,sid,seq,'WAIT_QUOTE',['NOT_READY'])
        return
    q = e['quotes'].get(symbol)
    error = quote_error(q,e,ready=ready,bar=a['bar'])
    if error:
        decision(db,sid,seq,'WAIT_QUOTE',[error])
        return
    plan, reasons = rules.plan(q,a['f'],a['side'],a['iv'],e['ms'])
    if symbol in e.get('quarantine',()):
        # Recovery is an admission filter on the first causal quote.
        # Do not keep shopping for a different price.
        reasons.append('SOURCE_RECOVERING')
    if e.get('health_blocks'):
        reasons.append('HEALTH_HALT')
    fund = e['funds'].get(symbol)
    if not fund_valid(fund,e):
        reasons.append('FUNDING_STALE')
    elif plan['deadline']+60000 >= fund['next']:
        reasons.append('FUNDING_NEAR')
    mid = (q['ask']+q['bid'])/2
    detail = dict(spread=(q['ask']-q['bid'])/mid, drift=abs(mid/a['f']['p']-1),
                  plan=plan, wait_ms=(e['ns']-a['decision_ns'])/1e6)
    if reasons:
        decision(db,sid,seq,'REJECTED',reasons,detail)
        remove(db,sid)
        return
    p = open_shadow(plan,symbol,q,e,seq,fund)
    # There is no PAPER execution path. Only a diagnostic check against the flat account.
    detail['risk'] = RiskManager.check(account, [], p)
    fill(db,sid,'ENTRY',seq,e,p,p['entry'])
    fault('entry_fill')
    db.execute("UPDATE active SET stage='OPEN',data=? WHERE signal=?",(encode(p),sid))
    decision(db,sid,seq,'OPEN',['FIRST_CAUSAL_QUOTE'],detail)


def apply(db, seq, e, fault):
    state = db.execute('SELECT * FROM runtime').fetchone()
    kind = e['kind']
    if kind != 'boot' and e['boot'] != state['boot']:
        raise ValueError('wrong boot')
    account = Account(**json.loads(state['account']))
    if clock_ok(e) and day(e['lo']) == day(e['hi']):
        current = RiskManager.update(account,day(e['lo']))
        if current != account:
            db.execute('UPDATE runtime SET account=?',(encode(asdict(current)),))
        account = current
    if kind in ('boot','pause','finish'):
        for row in db.execute('SELECT * FROM active ORDER BY signal').fetchall():
            sid = row['signal']
            if row['stage'] == 'WAIT':
                decision(db,sid,seq,'CANCELLED',['PAUSED' if kind == 'pause' else 'RESTART_EXPIRED'])
                remove(db,sid)
            elif kind == 'boot':
                p = json.loads(row['data'])
                flag(p,'RECOVERED_AFTER_RESTART')
                # Even a clean finish has no observations until the next process.
                flag(p,'COVERAGE_UNKNOWN')
                db.execute('UPDATE active SET data=? WHERE signal=?',(encode(p),sid))
        if kind == 'boot':
            db.execute('UPDATE runtime SET boot=?',(e['boot'],))
        elif kind == 'pause':
            db.execute('UPDATE runtime SET running=0,enabled_ms=NULL')
        else:
            db.execute('UPDATE runtime SET boot=NULL')
        return
    if kind == 'start':
        if not clock_ok(e):
            raise ValueError('untrusted activation')
        if not state['running']:
            db.execute('UPDATE runtime SET running=1,enabled_ms=?',(e['hi'],))
        return
    if kind == 'scan':
        scan(db,seq,e,state)
        return
    if kind != 'book':
        raise ValueError('unsupported event')
    rows = db.execute("SELECT * FROM active ORDER BY stage,signal").fetchall()
    for row in rows:  # OPEN precedes WAIT, newly entered positions never see this tick twice
        p = json.loads(row['data'])
        sid = row['signal']
        if row['stage'] == 'WAIT':
            enter(db,seq,e,row,p,account,fault)
            continue
        reason = observe(p,e['quotes'].get(row['symbol']),e,seq)
        if not reason:
            data = encode(p)
            if data != row['data']:
                db.execute('UPDATE active SET data=? WHERE signal=?',(data,sid))
            continue
        fill(db,sid,'EXIT',seq,e,p,p['exit'])
        fault('exit_fill')
        db.execute("""INSERT INTO closed(signal,cohort,symbol,grp,seq,ts,reason,pnl,r,clean,data)
                      VALUES(?,'SHADOW',?,?,?,?,?,?,?,?,?)""",
                   (sid,row['symbol'],row['grp'],seq,e['ms'],reason,p['pnl'],p['r'],
                    int(not p['flags']),encode(p)))
        fault('closed')
        decision(db,sid,seq,p['status'],p['hits'])
        remove(db,sid)
        fault('removed')
