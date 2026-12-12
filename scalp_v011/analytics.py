"""Descriptive SHADOW analytics. Closed periods use [from, to), in UTC ms."""
from collections import Counter, defaultdict, namedtuple
import json
from math import fsum
from statistics import median

from .risk import LOCK

DIMENSIONS = ('strategy', 'symbol', 'side', 'iv', 'regime', 'group')
SLICES = ('clean', 'known', 'excluded', 'unknown')
Fact = namedtuple('Fact', 'ts opened episode r fee funding duration mfe mae quality reason flags bucket')


def selection(params, signals=False):
    """Only predefined column names are interpolated. No expressions from clients."""
    terms, values = [], []
    for field in ('strategy','symbol','side','iv','regime','reason','quality'):
        if not params.get(field):
            continue
        if signals:
            if field in ('reason','quality'):
                continue
            column = ('k.' if field in ('iv','symbol') else 's.') + field
        else:
            column = field
        if field == 'quality' and params[field] == 'known':
            terms.append("quality!='unknown'")
        else:
            terms.append(column + '=?')
            values.append(params[field])
    for key, op in [('from','>='),('to','<')]:
        if params.get(key):
            terms.append(('k.bar' if signals else 'ts') + op + '?')
            values.append(int(params[key]))
    return ' AND '.join(terms) or '1', values


def profit_factor(gain, loss, n):
    if not n:
        return None, 'NO_DATA'
    if loss:
        return gain/loss, 'FINITE'
    return None, 'NO_LOSSES' if gain else 'ALL_FLAT'


def overlap_count(rows):
    """Sweep half-open time intervals. Each participating trade counts once."""
    far_end = -1
    total = 0
    leader_counted = False
    for row in sorted(rows, key=lambda x:x.opened):
        if row.opened >= row.ts:
            continue
        overlaps = row.opened < far_end
        if overlaps:
            total += 1 + int(not leader_counted)
            leader_counted = True
        if row.ts > far_end:
            far_end = row.ts
            leader_counted = overlaps
    return total


def average(values):
    return fsum(values)/len(values) if values else None


def describe(rows):
    n = len(rows)
    rs = [x.r for x in rows]
    wins = [v for v in rs if v > 0]
    losses = [v for v in rs if v < 0]
    pf, pf_status = profit_factor(fsum(wins),-fsum(losses),n)
    episodes = defaultdict(list)
    for row in rows:
        episodes[row.episode].append(row.r)
    overlaps = overlap_count(rows)
    result = dict(n=n, wins=len(wins), losses=len(losses), flat=n-len(wins)-len(losses),
                  win_rate=len(wins)/n if n else None, pf=pf, pf_status=pf_status,
                  sum_r=fsum(rs) if n else None, mean_r=average(rs), expectancy_r=average(rs),
                  median_r=median(rs) if n else None, mean_win=average(wins),
                  mean_loss=average(losses), episodes=len(episodes),
                  episode_mean=average([average(v) for v in episodes.values()]),
                  max_episode_share=max(map(len,episodes.values()))/n if n else None,
                  days=len({x.ts//86400000 for x in rows}), overlapping=overlaps,
                  overlap_share=overlaps/n if n else None,
                  exits=dict(Counter(x.reason for x in rows)))
    for field in ('fee','funding','duration','mfe','mae'):
        values = [getattr(x,field) for x in rows if getattr(x,field) is not None]
        result[field] = dict(n=len(values),mean=average(values),
                             median=median(values) if values else None,
                             total=fsum(values) if values else None)
    return result


def unknown_metrics(rows):
    # Partial observations may describe cost and time, never an inferred trade outcome.
    durations = [x.duration for x in rows]
    fees = [x.fee for x in rows if x.fee is not None]
    return dict(n=len(rows), exits=dict(Counter(x.reason for x in rows)),
                episodes=len({x.episode for x in rows}), fee_observed=fsum(fees) if fees else None,
                mean_duration=average(durations), mean_r=None, sum_r=None, pf=None,
                pf_status='OUTCOME_UNCERTAIN')


def curve(rows, limit=240):
    """Keep local troughs and peaks, chronological order and the actual last sum."""
    if not rows:
        return []
    width = max(1, (len(rows)+limit//2-2)//(limit//2-1))
    value = 0.
    points = [[0, 0.]]
    for start in range(0,len(rows),width):
        block = []
        for i, row in enumerate(rows[start:start+width],start+1):
            value += row.r
            block.append((i,value))
        if width == 1:
            points.append(list(block[0]))
        else:
            for i, r in sorted({min(block,key=lambda p:p[1]),max(block,key=lambda p:p[1])}):
                points.append([i,r])
    if points[-1][0] != len(rows):
        points.append([len(rows),value])
    return [[i,round(v,8)] for i,v in points]


def summarize(db, params):
    dimension = params.get('group','strategy')
    if dimension not in DIMENSIONS:
        raise ValueError('bad grouping')
    column = "strategy||':'||iv||':'||regime" if dimension == 'group' else dimension
    scope = params.get('scope','clean')
    if scope not in ('clean','known','excluded','window'):
        raise ValueError('bad scope')
    where, args = selection(params)
    rows = [Fact(*r) for r in db.execute(f"""
        SELECT ts,opened,episode,r,fee,funding,duration,mfe,mae,quality,reason,flags,{column}
        FROM outcomes WHERE {where} ORDER BY ts,id""",args)]
    clean = [x for x in rows if x.quality == 'clean']
    excluded = [x for x in rows if x.quality == 'excluded']
    known = [x for x in rows if x.quality != 'unknown']
    unknown = [x for x in rows if x.quality == 'unknown']
    flags = Counter()
    for x in rows:
        if x.quality != 'clean':
            flags.update(set(json.loads(x.flags)))
    sets = dict(clean=clean, excluded=excluded, known=known, window=clean[-120:])
    selected = sets[scope]
    buckets = defaultdict(list)
    for x in rows:
        buckets[str(x.bucket)].append(x)
    groups = {}
    for key, group in buckets.items():
        valid = [x for x in group if x.quality == 'clean']
        target = (valid[-120:] if scope == 'window' else
                  [x for x in group if x.quality == scope or
                   (scope == 'known' and x.quality != 'unknown')])
        item = describe(target)
        item.update(total_closed=len(group), clean_count=len(valid),
                    unknown_count=sum(x.quality == 'unknown' for x in group))
        groups[key] = item
    # The window is taken AFTER quality filtering, independently for each group.
    cut = bool({x.episode for x in clean[:-120]} & {x.episode for x in sets['window']})
    metrics = {k:describe(v) for k,v in sets.items()}
    difference = (metrics['known']['mean_r']-metrics['clean']['mean_r']) if clean else None
    return dict(total=len(rows), scope=scope, group=dimension, groups=groups,
                quality_reasons=dict(flags), window_cut_episode=cut,
                unknown=unknown_metrics(unknown),
                excluded_share=(len(rows)-len(clean))/len(rows) if rows else None,
                known_minus_clean=difference, curve=curve(selected) if params.get('chart') != '0' else [],
                promotion=LOCK, eligible=False, **metrics)


def decision_analysis(db, params):
    """Signal populations are dated by signal candle. A reason counts once per signal."""
    where, args = selection(params, signals=True)
    records = db.execute(f"""
        SELECT d.stage,d.cohort,j.value,count(DISTINCT d.signal)
        FROM decisions d JOIN signals s ON s.id=d.signal JOIN slots k ON k.id=s.slot
        JOIN json_each(d.reasons) j
        WHERE {where}
        GROUP BY d.stage,d.cohort,j.value""",args)
    result = defaultdict(dict)
    for stage, cohort, reason, count in records:
        result[cohort+'_'+stage][reason] = count
    totals = db.execute(f"""SELECT count(*), count(DISTINCT episode) FROM signals s
                           JOIN slots k ON k.id=s.slot WHERE {where}""",args).fetchone()
    return dict(signals=totals[0],episodes=totals[1],reasons=dict(result))
