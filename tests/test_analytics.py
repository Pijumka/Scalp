from decimal import Decimal
import random
import unittest

from scalp_v011 import analytics as a
from scalp_v011.execution import sample
from scalp_v011.review import explain
from .de_data import populate
from .helpers import Research, T, signal, tick


class Analytics(Research):
    def test_quality_before_window(self):
        populate(self.db,[dict(r=1)]*120+[dict(r=-5,flags=['SLOW_SAMPLE'])]*61+[{}])
        data = a.summarize(self.db,{})
        self.assertEqual(data['total'],182)
        self.assertEqual(data['window']['n'],120)
        self.assertEqual(data['clean']['sum_r'],120)
        self.assertEqual(data['excluded']['sum_r'],-305)
        self.assertEqual(data['unknown']['n'],1)
        self.assertEqual(data['known']['n'],181)
        self.assertEqual(data['quality_reasons'],dict(SLOW_SAMPLE=61,COVERAGE_UNKNOWN=1))
        self.assertFalse(data['eligible'])
        self.assertEqual(data['clean']['pf_status'],'NO_LOSSES')

    def test_all_pf_states_and_fees(self):
        populate(self.db,[dict(r=2,fee=.07,funding=-.02,mfe=2,mae=0),
                          dict(r=-1,fee=.1,mfe=.1,mae=1),dict(r=0)])
        def metrics(lo,hi):
            return a.summarize(self.db,{'from':T+lo*900000,'to':T+hi*900000})['clean']
        self.assertEqual(metrics(0,1)['pf_status'],'NO_DATA')
        self.assertEqual(metrics(1,2)['pf_status'],'NO_LOSSES')
        self.assertEqual(metrics(2,3)['pf'],0)
        self.assertEqual(metrics(3,4)['pf_status'],'ALL_FLAT')
        result = metrics(0,4)
        self.assertEqual(result['pf'],2)
        self.assertEqual(result['mean_r'],1/3)
        self.assertEqual(result['median_r'],0)
        self.assertEqual(result['win_rate'],1/3)
        self.assertEqual(result['mfe']['n'],2)
        self.assertEqual(result['mae']['median'],.5)
        self.assertAlmostEqual(result['fee']['total'],.19)
        self.assertEqual(result['funding']['total'],-.02)
        self.assertEqual(result['duration']['mean'],45000)

    def test_connected_episodes_and_half_open_overlap(self):
        populate(self.db,[dict(r=1,episode=1,opened=T,ts=T+1000)]*8+
                         [dict(r=-1,episode=2,opened=T+1000,ts=T+2000)])
        m = a.summarize(self.db,{})['clean']
        self.assertEqual(m['episode_mean'],0)
        self.assertEqual(m['episodes'],2)
        self.assertEqual(m['max_episode_share'],8/9)
        self.assertEqual(m['mean_r'],7/9)
        self.assertEqual(m['overlapping'],8)

    def test_random_reference_vs_decimal_and_quadratic_overlap(self):
        rng = random.Random(901)
        trades = []
        for i in range(500):
            start = rng.randrange(20000)
            trades.append(dict(r=rng.randint(-9,12)/10,opened=T+start,ts=T+start+rng.randint(1,50),
                               episode=rng.randrange(75)))
        populate(self.db,trades,split=True)
        for group in a.DIMENSIONS:
            result = a.summarize(self.db,dict(group=group))
            self.assertEqual(sum(m['n'] for m in result['groups'].values()),500)
        rs = sorted(Decimal(str(x['r'])) for x in trades)
        metric = result['clean']
        self.assertAlmostEqual(metric['mean_r'],float(sum(rs)/500))
        self.assertAlmostEqual(metric['median_r'],float((rs[249]+rs[250])/2))
        self.assertAlmostEqual(metric['pf'],float(-sum(x for x in rs if x>0)/sum(x for x in rs if x<0)))
        self.assertEqual(metric['overlapping'],sum(any(
            y is not x and y['opened'] < x['ts'] and x['opened'] < y['ts'] for y in trades) for x in trades))
        self.assertLessEqual(len(result['curve']),240)
        self.assertAlmostEqual(result['curve'][-1][1],float(sum(rs)))
        self.assertEqual(a.summarize(self.db,dict(side='-1',iv='15m'))['total'],250)
        self.assertEqual(a.summarize(self.db,dict(symbol='BTCUSDT'))['total'],63)

    def test_episode_cut_and_group_windows(self):
        populate(self.db,[dict(r=i/10,episode=42) for i in range(242)],split=True)
        v = a.summarize(self.db,dict(scope='window',group='side'))
        self.assertTrue(v['window_cut_episode'])
        self.assertEqual(v['window']['n'],120)
        for group in v['groups'].values():
            self.assertEqual(group['n'],120)

    def test_actual_signal_reasons(self):
        signal(self.s)
        tick(self.s,3000,spread=.08)
        a1 = a.decision_analysis(self.db,{})
        self.assertEqual(a1['signals'],1)
        self.assertEqual(a1['reasons']['SHADOW_REJECTED']['SPREAD_LIMIT'],1)
        self.assertEqual(a1['reasons']['PAPER_REJECTED']['FROZEN_VALIDATION'],1)

    def test_observed_extremes_first_and_final(self):
        signal(self.s)
        for t,price in [(3000,100),(6000,100.3),(9000,100.3),(12000,99.5)]:
            tick(self.s,t,price)
        p = explain(self.path,1)['position']
        self.assertEqual(p['mfe_ms'],T+6000)
        self.assertEqual(p['mae_ms'],T+12000)
        self.assertEqual(p['max_quote']['bid'],100.3-.005)
        self.assertAlmostEqual(p['mae'],-p['r'])
        self.assertAlmostEqual(p['fee'],p['entry_fee']+p['exit_fee'])
        self.assertAlmostEqual(p['pnl'],p['gross']-p['fee']+p['funding'])
        self.assertEqual(p['samples'],4)

    def test_independent_excursion_math(self):
        for side in (-1,1):
            p=dict(qty=2,entry=100,side=side,r0=2,funding=0,opened=T,flags=[])
            for i,r in enumerate([-.32,.60,-.80,.10]):
                exit_px=(r+(side+.0005)*100)/(side-.0005)
                top=exit_px/(1-side*.0002)
                sample(p,dict(bid=top,ask=top,ts=T+i),dict(ms=T+i,ns=i,boot='t'),i)
                if i==0:
                    self.assertIsNone(p['mfe_ms'])
            self.assertAlmostEqual(p['mfe'],.6)
            self.assertAlmostEqual(p['mae'],.8)
            self.assertAlmostEqual(p['mae_usdt'],1.6)
            self.assertAlmostEqual(p['mfe_usdt'],1.2)

    def test_unknown_not_imputed_or_ranked(self):
        populate(self.db,[dict(r=None,fee=.025),dict(r=0.0,fee=.05)])
        report=a.summarize(self.db,{})
        self.assertEqual(report['known']['n'],1)
        self.assertEqual(report['unknown']['n'],1)
        self.assertIsNone(report['unknown']['sum_r'])
        self.assertIsNone(report['unknown']['pf'])
        self.assertEqual(report['unknown']['fee_observed'],.025)

    def test_unrecognized_quality_flag_never_enters_window(self):
        populate(self.db,[dict(r=1,flags=['FUTURE_UNKNOWN_CODE'])])
        report=a.summarize(self.db,{})
        self.assertEqual(report['clean']['n'],0)
        self.assertEqual(report['known']['n'],1)
        self.assertEqual(report['window']['n'],0)
