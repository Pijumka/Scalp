import hashlib
from pathlib import Path
import unittest

import scalp_ai_v01 as base
from scalp_v011 import BASE_SHA256, rules


class Baseline(unittest.TestCase):
    def test_revision_and_universe(self):
        self.assertEqual(hashlib.sha256(Path(base.__file__).read_bytes()).hexdigest(), BASE_SHA256)
        for key in ('SYMBOLS', 'INTERVALS', 'STRATEGIES', 'FEE', 'SLIP', 'RISK',
                    'MAX_LEVERAGE', 'MAX_POS', 'MIN_NOTIONAL'):
            self.assertEqual(getattr(base, key), getattr(rules, key))

    def test_golden_long_short(self):
        q = dict(bid=99.995, ask=100.005, ts=10000)
        f = dict(p=100, atr=.2)
        for side, entry, target, immediate in [
                (1, 100.025001, 1.2336906764751634, -.15962117499883577),
                (-1, 99.975001, 1.234394162308125, -.15952780694504237)]:
            plan, reasons = rules.plan(q, f, side, '5m', 10000)
            self.assertFalse(reasons)
            self.assertAlmostEqual(plan['entry'], entry, 10)
            plan['qty'] = .5 / plan['unit']
            self.assertAlmostEqual(rules.net(plan, rules.exit_value(plan, q)), immediate, 10)
            self.assertAlmostEqual(rules.net(plan, plan['stop']*(1-side*.0002)), -.5, 10)
            self.assertAlmostEqual(rules.net(plan, plan['target']*(1-side*.0002)), .5*target, 10)

    def test_rules_and_plans(self):
        for price in (.07, 1., 100., 50000.):
            for frac in (.00149, .0015, .002, .02, .05, .05001):
                for buy in (.45, .46, .49, .5, .51, .54, .55):
                    f = dict(p=price, atr=price*frac, buy=buy, vol=1.3, high=price*.999,
                             low=price*.98, fast=price*.99, slow=price*.98, prev_l=price*.98,
                             prev_h=price*.997, rsi=29)
                    for ctx in ('up','down','range'):
                        self.assertEqual(rules.candidates(f, ctx), base.candidates(f, ctx))
                    for side in (-1, 1):
                        for spread in (.0001, .0006, .00061):
                            q = dict(bid=price*(1-spread/2), ask=price*(1+spread/2), ts=10)
                            old = base.plan(q, f, side, '15m', 10)
                            new, reasons = rules.plan(q, f, side, '15m', 10)
                            self.assertEqual(old is None, bool(reasons))
                            if old:
                                for k in ('entry','unit','stop','target','deadline'):
                                    self.assertEqual(new[k], old[k])
                                new['qty'] = old['qty'] = 1.234
                                for x in (new['stop'],new['target'],price):
                                    self.assertEqual(rules.net(new,x), base.net(old,x))
