"""Deterministic observations. All clocks and prices are explicit inputs."""
import math

from .rules import FEE, SLIP, exit_value, net

MAX_AGE = 10_000


def clock_ok(e):
    return (e['trusted'] and 0 <= e['hi']-e['lo'] <= 1000 and
            e['lo'] <= e['ms'] <= e['hi'])


def confirmation_wait_ms(stamp, timestamps):
    """Only wait for a snapshot inside the clock error interval, never fetch a replacement."""
    if not clock_ok(stamp):
        return 0
    return max((ts-stamp['lo']+1 for ts in timestamps
                if stamp['lo'] < ts <= stamp['hi']), default=0)


def quote_error(q, e, *, ready=None, bar=None):
    if not clock_ok(e):
        return 'CLOCK_UNCERTAIN'
    if e['boot'] != e['request_boot']:
        return 'REQUEST_BOOT'
    if not 0 < e['request_ns'] < e['received_ns'] <= e['ns']:
        return 'INVALID_ORDER'
    if ready and (ready['boot'] != e['boot'] or e['request_ns'] <= ready['ns']):
        return 'REQUEST_BEFORE_READY'
    if not q:
        return 'MISSING_SYMBOL'
    if (not 0 < q['bid'] <= q['ask'] or not math.isfinite(q['ask'])
            or type(q['ts']) is not int):
        return 'INVALID_QUOTE'
    if ready and q['ts'] <= max(ready['hi'],bar):
        return 'PRE_SIGNAL_QUOTE'
    if q['ts'] > min(e['lo'], e.get('confirmation_upper',e['lo'])):
        return 'UNCONFIRMED_EXCHANGE_TIME'
    if e['hi']-q['ts'] > MAX_AGE:
        return 'STALE_QUOTE'
    return None


def fund_valid(fund, e):
    return (fund and 0 <= e['lo']-fund['ts'] and e['hi']-fund['ts'] < 120000
            and fund['next'] > e['hi'] and math.isfinite(fund['rate'])
            and math.isfinite(fund['mark']) and fund['mark'] > 0)


def flag(p, code):
    if code not in p['flags']:
        p['flags'].append(code)


def sample(p, q, e, seq):
    price = exit_value(p, q)
    r = net(p, price)/p['r0']
    gap = max(e['ms']-p.get('last_ms', e['ms']), q['ts']-p.get('last_ts',q['ts']))
    if 'received_ns' in e:
        if p.get('last_boot') == e['boot'] and 'last_received_ns' in p:
            gap = max(gap,(e['received_ns']-p['last_received_ns']+999999)//1000000)
        p['last_received_ns'] = e['received_ns']
    if gap > 15000:
        flag(p,'DATA_GAP')
    elif gap > 6000:
        flag(p,'SLOW_SAMPLE')
    p['max_gap_ms'] = max(p.get('max_gap_ms',0),gap)
    p['samples'] = p.get('samples',0)+1
    for name, sign in [('max',1),('min',-1)]:
        key = name+'_r'
        if key not in p or sign*r > sign*p[key]:
            p[key] = r
            p[name+'_seq'] = seq
            p[name+'_ms'] = e['ms']
            # First occurrence only. Do not assign a time to a zero-clipped excursion.
            p[name+'_quote'] = dict(q)
            p[name+'_elapsed_ms'] = e['ms']-p['opened']
            p[name+'_net'] = r*p['r0']
    for label, key, sign in [('mfe','max',1), ('mae','min',-1)]:
        actual = sign*p[key+'_r'] > 0
        p[label+'_ms'] = p[key+'_ms'] if actual else None
        p[label+'_usdt'] = max(0.,sign*p[key+'_net'])
    p.update(mark=price, last_ms=e['ms'], last_ts=q['ts'], last_quote=q,
             last_ns=e['ns'], last_boot=e['boot'], last_seq=seq,
             mfe=max(0,p['max_r']), mae=max(0,-p['min_r']))


def open_shadow(plan, symbol, q, e, seq, fund):
    p = dict(plan, qty=1/plan['unit'], symbol=symbol, flags=[], r0=1.,
             entry_seq=seq, entry_upper=e['hi'], fund=fund, settlements=[])
    p['entry_quote'] = q
    p['entry_fee'] = FEE*p['qty']*p['entry']
    sample(p,q,e,seq)
    return p


def update_funding(p, fund, e):
    old = p['fund']
    if old and e['lo'] >= old['next']:
        amount = -p['side']*p['qty']*old['mark']*old['rate']
        p['settlements'].append([old['next'],amount])
        p['funding'] += amount
        flag(p,'FUNDING_ESTIMATED')
        p['fund'] = None
    if fund_valid(fund,e) and (not p['fund'] or p['fund']['next'] == fund['next']):
        if p['fund'] is None:
            # There is no complete settlement ledger across a missed interval.
            flag(p,'FUNDING_UNKNOWN')
        p['fund'] = fund
    if p['fund'] is None or e['lo'] < p['fund']['next'] <= e['hi']:
        flag(p,'FUNDING_UNKNOWN')


def observe(p, q, e, seq):
    """Update an uncommitted position. Return the first observed exit, if any."""
    error = quote_error(q,e)
    if (error == 'CLOCK_UNCERTAIN' and q and p['last_boot'] == e['boot']
            and e['request_boot'] == e['boot']
            and p['last_ns'] < e['request_ns'] < e['received_ns'] <= e['ns']
            and type(q['ts']) is int and q['ts'] > max(p['last_ts'], p['entry_upper'])
            and q['ts'] <= e.get('confirmation_upper',e['ms'])
            and 0 < q['bid'] <= q['ask'] and math.isfinite(q['ask'])
            and 0 <= e['ms'] - q['ts'] <= MAX_AGE):
        # Same continuous monotonic clock and strictly ordered exchange ticks.
        # Only price barriers are usable. The uncertain duration is never a timeout.
        flag(p,'CLOCK_UNCERTAIN')
        error = None
    if error:
        flag(p,error)
        if e['lo'] >= p['deadline']:
            flag(p,'EXIT_OVERDUE')
        return
    if p['last_boot'] == e['boot'] and e['request_ns'] <= p['last_ns']:
        flag(p,'OUT_OF_ORDER')
        return
    if q['ts'] <= p['last_ts'] or q['ts'] <= p['entry_upper']:
        if q['ts'] < p['last_ts']:
            flag(p,'OUT_OF_ORDER')
        elif q['ts'] == p['last_ts'] and q != p['last_quote']:
            flag(p,'AMBIGUOUS_ORDER')
        if e['lo'] >= p['deadline']:
            flag(p,'EXIT_OVERDUE')
        return
    update_funding(p,e['funds'].get(p['symbol']),e)
    previous = p['last_ms']
    sample(p,q,e,seq)
    s = p['side']
    px = q['bid'] if s == 1 else q['ask']
    hits = []
    if s*(px-p['stop']) <= 0:
        hits.append('STOP')
    if s*(px-p['target']) >= 0:
        hits.append('TARGET')
    if clock_ok(e) and q['ts'] >= p['deadline'] and e['lo'] >= p['deadline']:
        hits.append('TIMEOUT')
    if not hits:
        if e['lo'] >= p['deadline']:
            flag(p,'EXIT_OVERDUE')
        return
    price = p['mark']
    known = net(p, price)
    uncertain = bool({'COVERAGE_UNKNOWN','FUNDING_UNKNOWN','CLOCK_UNCERTAIN'} & set(p['flags']))
    p.update(hits=hits, trigger=px, exit=price, closed=e['ms'],
             gross=p['qty']*s*(price-p['entry']), fee=FEE*p['qty']*(price+p['entry']),
             known_net=known, pnl=None if uncertain else known,
             r=None if uncertain else known/p['r0'], reason=hits[0],
             overdue_ms=max(0,e['ms']-p['deadline']),
             status='CLOSED_UNCERTAIN' if uncertain else 'CLOSED_OBSERVED')
    entry_top = p['entry_quote']['ask' if s == 1 else 'bid']
    p.update(duration_ms=e['ms']-p['opened'], previous_ms=previous,
             exit_fee=FEE*p['qty']*price, slippage=SLIP*p['qty']*(entry_top+px),
             overshoot=abs(px-p[hits[0].lower()]) if hits[0] != 'TIMEOUT' else None)
    if uncertain:
        p.update(mfe=None,mae=None,mfe_ms=None,mae_ms=None,mfe_usdt=None,mae_usdt=None)
    return hits[0]
