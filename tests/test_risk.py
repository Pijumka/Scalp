from dataclasses import replace
import unittest

from scalp_v011.risk import Account, RiskManager
from scalp_v011.rules import plan, exit_value


def candidate(symbol='BTCUSDT'):
    q = dict(bid=99.995,ask=100.005)
    p,_ = plan(q,dict(p=100,atr=.2),1,'5m',10000)
    return dict(p,symbol=symbol,mark=exit_value(p,q),qty=.5/p['unit'])


class Risk(unittest.TestCase):
    def test_daily_sticky(self):
        a = Account('2026-01-01',balance=98.04,equity=98.04)
        result = RiskManager.check(a,[],candidate())
        self.assertIn('PROJECTED_DAILY_LIMIT',result['reasons'])
        self.assertAlmostEqual(result['equity_now_after'],97.8835074,6)
        self.assertFalse(a.day_halt)
        a = RiskManager.update(a,a.day,[candidate()])
        self.assertTrue(a.day_halt)
        self.assertIn('DAILY_HALT',RiskManager.check(a,[candidate()],candidate('ETHUSDT'))['reasons'])
        a = RiskManager.update(replace(a,balance=100),a.day)
        self.assertTrue(a.day_halt)
        self.assertFalse(RiskManager.update(a,'2026-01-02').day_halt)

    def test_equal_floors_and_gap(self):
        for delta in (-.000001,0,.000001):
            a = Account('2026-01-01',balance=98+delta)
            self.assertEqual(RiskManager.update(a,a.day).day_halt,delta<=0)
            b = replace(a,balance=101.2+delta,peak=110)
            self.assertEqual(RiskManager.update(b,b.day).halt,delta<=0)
        a = Account('2026-01-01',balance=92)
        a = RiskManager.update(a,a.day)
        self.assertTrue(a.halt)
        self.assertTrue(RiskManager.update(a,'2026-01-02').halt)
        self.assertTrue(RiskManager.update(a,'2026-01-02',[candidate()]).unknown)
        c = RiskManager.update(a,'2026-01-02',[candidate()],boundary=(92,5000))
        self.assertEqual(c.day_start,92)
        self.assertTrue(c.halt)
        self.assertFalse(c.unknown)

    def test_aggregate_stop_and_stale(self):
        a = Account('2026-01-01',balance=98.9)
        res = RiskManager.check(a,[candidate()],candidate('ETHUSDT'))
        self.assertGreater(res['equity_now_after'],98.)
        self.assertLess(res['equity_stop_after'],98.)
        self.assertIn('PROJECTED_DAILY_LIMIT',res['reasons'])
        self.assertTrue(RiskManager.update(a,a.day,[dict(candidate(),stale=True)]).unknown)
        self.assertIn('MAX_POS',RiskManager.check(a,[candidate(),candidate('ETHUSDT')],
                                                candidate('SOLUSDT'))['reasons'])
        self.assertIn('SYMBOL_BUSY', RiskManager.check(a,[candidate()],candidate())['reasons'])
        self.assertFalse(RiskManager.check(Account('2026-01-01'),[],candidate())['eligible'])
