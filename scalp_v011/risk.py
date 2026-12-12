"""Pure portfolio checks. No execution capability, including for successful projections."""
from dataclasses import dataclass, replace
from decimal import Decimal
import math

from .rules import MAX_LEVERAGE, MAX_POS, MIN_NOTIONAL, RISK, SLIP, net

LOCK = 'FROZEN_VALIDATION'


def money(x):
    return Decimal(str(x)).quantize(Decimal('0.000000000001'))


@dataclass(frozen=True)
class Account:
    day: str
    balance: float = 100.
    equity: float = 100.
    peak: float = 100.
    day_start: float = 100.
    day_halt: bool = False
    halt: bool = False
    unknown: bool = False
    missing_day: str | None = None

    @property
    def floors(self):
        return (money(money(self.day_start)*Decimal('.98')),
                money(money(self.peak)*Decimal('.92')))


class RiskManager:
    @staticmethod
    def update(account, day, marks=(), *, boundary=None, trusted=True):
        """One coherent portfolio snapshot. boundary=(equity, age_ms) at UTC midnight."""
        if day < account.day or not trusted or any(
                p.get('stale') or p.get('mark') is None or not math.isfinite(p['mark'])
                or p['mark'] <= 0 for p in marks):
            return replace(account, unknown=True,
                           missing_day=day if day > account.day else account.missing_day)
        a = account
        if a.missing_day and day < a.missing_day:
            return replace(a, unknown=True)
        if day > a.day:
            if boundary and 0 <= boundary[1] <= 10000 and math.isfinite(boundary[0]):
                start = boundary[0]
            elif not marks and day != a.missing_day:
                start = a.balance
            else:
                return replace(a, unknown=True, missing_day=day)
            a = replace(a, day=day, day_start=start, day_halt=False, missing_day=None)
        equity = a.balance + sum(net(p, p['mark']) for p in marks)
        if not math.isfinite(equity):
            return replace(a, unknown=True)
        a = replace(a, equity=equity, peak=max(a.peak, equity), unknown=False)
        daily, overall = a.floors
        return replace(a, day_halt=a.day_halt or money(equity) <= daily,
                       halt=a.halt or money(equity) <= overall)

    @staticmethod
    def check(account, positions, candidate):
        reasons = []
        a = RiskManager.update(account, account.day, positions, trusted=not account.unknown)
        if a.unknown:
            reasons.append('DAY_BASE_OR_PRICE_UNKNOWN')
        if a.day_halt:
            reasons.append('DAILY_HALT')
        if a.halt:
            reasons.append('DRAWDOWN_HALT')
        if len(positions) >= MAX_POS:
            reasons.append('MAX_POS')
        if any(p['symbol'] == candidate['symbol'] for p in positions):
            reasons.append('SYMBOL_BUSY')
        if (candidate.get('stale') or candidate.get('side') not in (-1,1)
                or not math.isfinite(candidate.get('funding',float('nan'))) or any(
                not math.isfinite(candidate.get(k, 0)) or candidate.get(k, 0) <= 0
                for k in ('unit', 'entry', 'mark', 'stop')) or
                candidate['side']*(candidate['entry']-candidate['stop']) <= 0):
            reasons.append('INVALID_PLAN')
        result = dict(eligible=False, paper=LOCK, reasons=reasons, qty=0.,
                      equity=a.equity, day_start=a.day_start, peak=a.peak)
        if reasons:
            return result
        used = sum(p['qty']*p['entry'] for p in positions)
        e = candidate['entry']
        qty = max(0., min(a.equity*RISK/candidate['unit'],
                          (a.equity*MAX_LEVERAGE-used)/e, a.equity*1.5/e))
        if qty*e < MIN_NOTIONAL:
            reasons.append('MIN_NOTIONAL')
        order = dict(candidate, qty=qty)
        now = a.equity + net(order, order['mark'])
        stress = a.balance + sum(min(net(p,p['mark']), net(p,p['stop']*(1-p['side']*SLIP)))
                                 for p in [*positions, order])
        for floor, code in zip(a.floors, ('PROJECTED_DAILY_LIMIT', 'PROJECTED_DRAWDOWN_LIMIT')):
            if money(min(now, stress)) <= floor:
                reasons.append(code)
        result.update(qty=qty, equity_now_after=now, equity_stop_after=stress)
        return result
