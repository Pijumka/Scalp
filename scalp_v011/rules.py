"""Frozen v0.1 trading rules. Quote causality is checked before pricing."""
import math
import statistics

SYMBOLS = ('BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'BNBUSDT', 'XRPUSDT', 'ADAUSDT',
           'LINKUSDT', 'DOGEUSDT')
STRATEGIES = ('breakout', 'pullback', 'reversion')
INTERVALS = {'5m': 300000, '15m': 900000, '1h': 3600000}
FEE = .0005
SLIP = .0002
RISK = .005
MAX_LEVERAGE = 3
MAX_POS = 2
MIN_NOTIONAL = 10


def ema(values, n):
    weight = 2 / (n + 1)
    result = values[0]
    for value in values[1:]:
        result += weight * (value - result)
    return result


def features(raw, iv, close):
    """The caller supplies the expected exchange close, never a wall-clock guess."""
    step = INTERVALS[iv]
    bars = [r for r in raw if int(r[6]) <= close]
    if len(bars) < 100 or (close + 1) % step:
        raise ValueError("INCOMPLETE_BARS")
    for offset, row in enumerate(reversed(bars)):
        if int(row[6]) != close - offset * step or int(row[0]) != int(row[6]) - step + 1:
            raise ValueError("BAR_GAP")
        o, high, low, c, volume, buy = map(float, (row[1],row[2],row[3],row[4],row[7],row[10]))
        if not (0 < low <= o <= high and low <= c <= high and 0 <= buy <= volume
                and math.isfinite(high) and math.isfinite(volume)):
            raise ValueError("INVALID_BAR")
    c, h, l, v = ([float(r[i]) for r in bars] for i in (4, 2, 3, 7))
    atr = statistics.mean(max(h[i]-l[i], abs(h[i]-c[i-1]), abs(l[i]-c[i-1]))
                          for i in range(-14, 0))
    delta = [c[i]-c[i-1] for i in range(-14, 0)]
    gain = sum(max(x, 0) for x in delta)
    loss = sum(max(-x, 0) for x in delta)
    vol = statistics.mean(v[-21:-1])
    return dict(p=c[-1], atr=atr, fast=ema(c, 20), slow=ema(c, 50),
                rsi=100*gain/(gain+loss) if gain+loss else 50,
                vol=v[-1]/vol if vol else 0,
                buy=float(bars[-1][10])/v[-1] if v[-1] else .5,
                high=max(h[-21:-1]), low=min(l[-21:-1]), prev_h=h[-2], prev_l=l[-2],
                ts=close)


def regime(f):
    delta = (f['fast'] - f['slow']) / f['p']
    return 'up' if delta > .002 else 'down' if delta < -.002 else 'range'


def candidates(f, context):
    p, a = f['p'], f['atr']
    out = []
    if not .0015 <= a/p <= .05:
        return out
    if context == 'up':
        if p > f['high'] and f['vol'] >= 1.3 and f['buy'] > .54:
            out.append(('breakout', 1))
        if f['prev_l'] <= f['fast']+.25*a and p > max(f['fast'],f['prev_h']) and f['buy'] > .51:
            out.append(('pullback', 1))
    if context == 'down':
        if p < f['low'] and f['vol'] >= 1.3 and f['buy'] < .46:
            out.append(('breakout', -1))
        if f['prev_h'] >= f['fast']-.25*a and p < min(f['fast'],f['prev_l']) and f['buy'] < .49:
            out.append(('pullback', -1))
    if context == 'range':
        if p < f['fast']-1.6*a and f['rsi'] < 30 and f['buy'] > .50:
            out.append(('reversion', 1))
        if p > f['fast']+1.6*a and f['rsi'] > 70 and f['buy'] < .50:
            out.append(('reversion', -1))
    return out


def plan(q, f, side, iv, t):
    mid = (q['bid']+q['ask']) / 2
    reasons = []
    if (q['ask']-q['bid']) / mid > .0006:
        reasons.append('SPREAD_LIMIT')
    if abs(mid/f['p']-1) > .003:
        reasons.append('PRICE_DRIFT')
    entry = (q['ask'] if side == 1 else q['bid']) * (1 + side*SLIP)
    dist = max(1.6*f['atr'], entry*.0035)
    stop, target = entry-side*dist, entry+side*2*dist
    stopfill, targetfill = stop*(1-side*SLIP), target*(1-side*SLIP)
    unit = side*(entry-stopfill)+FEE*(entry+stopfill)
    reward = side*(targetfill-entry)-FEE*(entry+targetfill)
    if min(stop,target,unit) <= 0:
        reasons.append('INVALID_PLAN')
    else:
        if reward/unit < 1.2:
            reasons.append('REWARD_RISK_LIMIT')
        if (unit-dist)/dist > .4:
            reasons.append('COST_LIMIT')
    return dict(side=side, entry=entry, stop=stop, target=target, unit=unit,
                opened=t, deadline=t+INTERVALS[iv]*12, funding=0.), reasons


def exit_value(p, q):
    return (q['bid'] if p['side'] == 1 else q['ask']) * (1-p['side']*SLIP)


def net(p, price):
    return p['qty']*(p['side']*(price-p['entry'])-FEE*(price+p['entry']))+p['funding']
