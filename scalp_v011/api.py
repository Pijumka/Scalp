"""Read-only, bounded views. A page cursor pins the event revision and filters."""
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import hmac
import json
import secrets
import threading
import time

from . import analytics
from .review import explain
from .risk import LOCK
from .rules import net
from .storage import connect, encode


def limited(params, name, default, low, high):
    value = int(params.get(name, default))
    if not low <= value <= high:
        raise ValueError(name)
    return value


def validate(p):
    for k in ('from','to'):
        limited(p,k,0,0,2**53-1)
    if any(len(str(v))>256 for v in p.values()):
        raise ValueError('query too large')


def versions(db):
    return db.execute("""SELECT applied,running,account,boot,
        (SELECT id FROM series) AS series,
        (SELECT coalesce(max(id),0) FROM closed) AS closed_rev,
        (SELECT coalesce(max(seq),0) FROM decisions) AS decision_rev,
        (SELECT coalesce(max(seq),0) FROM events)-applied AS pending,
        (SELECT count(*) FROM active WHERE stage='OPEN') AS opened,
        (SELECT count(*) FROM active WHERE stage='WAIT') AS waiting FROM runtime""").fetchone()


def open_items(db):
    items = {}
    for row in db.execute("""SELECT a.*,s.side FROM active a JOIN signals s ON s.id=a.signal
                             WHERE a.stage='OPEN' ORDER BY a.signal"""):
        p = json.loads(row['data'])
        sid = row['signal']
        uncertain = {'COVERAGE_UNKNOWN','FUNDING_UNKNOWN','CLOCK_UNCERTAIN'} & set(p['flags'])
        pnl = None if uncertain else net(p,p['mark'])
        items[sid] = dict(id=sid,symbol=row['symbol'],grp=row['grp'],side=row['side'],
                          entry=p['entry'],mark=p['mark'],stop=p['stop'],target=p['target'],
                          qty=p['qty'],opened=p['opened'],deadline=p['deadline'],flags=p['flags'],
                          samples=p['samples'],mfe=None if uncertain else p['mfe'],
                          mae=None if uncertain else p['mae'],pnl=pnl,
                          r=None if pnl is None else pnl/p['r0'],ts=p['last_ts'])
    return items


class Pages:
    def __init__(self):
        self.key = secrets.token_bytes(32)
        self.frames = OrderedDict()
        self.lock = threading.Lock()

    def delta(self, db, rev, p):
        items = open_items(db)
        since = limited(p,'since_rev',-1,-1,2**63-1)
        with self.lock:
            old = self.frames.get(since)
            self.frames[rev] = items
            if len(self.frames)>32:
                self.frames.popitem(last=False)
        return dict(rev=rev,reset=old is None,
                    changed=[v for k,v in items.items() if old is None or old.get(k)!=v],
                    removed_ids=sorted(set(old or {})-set(items)))

    def page(self, db, kind, rev, p):
        limit = limited(p,'limit',20,1,50)
        signature = encode([kind,{k:v for k,v in p.items() if k!='cursor'}])

        def cursor(stamp, ts, key):
            raw = f'{stamp}.{ts}.{key}'
            checksum = hmac.new(self.key,(signature+raw).encode(),hashlib.sha256).hexdigest()[:24]
            return raw+'.'+checksum

        bound = 2**63-1
        ts = key = bound
        if p.get('cursor'):
            stamp, last, ident, _ = p['cursor'].split('.')
            stamp, ts, key = int(stamp),int(last),int(ident)
            if stamp>rev or not hmac.compare_digest(cursor(stamp,ts,key),p['cursor']):
                raise ValueError('invalid cursor')
            rev = stamp
        if kind == 'shadow/closed':
            where, args = analytics.selection(p)
            rows = db.execute(f"""SELECT o.id,o.signal,o.ts,o.symbol,o.strategy,o.iv,o.regime,
                            o.side,o.reason,o.quality,o.r,o.fee,o.funding,o.duration,o.mfe,o.mae,
                            c.pnl,json_extract(c.data,'$.entry') entry,json_extract(c.data,'$.exit') exit,
                            json_extract(c.data,'$.gross') gross,o.flags
                       FROM (SELECT * FROM outcomes WHERE {where}) o JOIN closed c ON c.id=o.id
                       WHERE c.seq<=? AND (o.ts,o.id)<(?,?)
                       ORDER BY o.ts DESC,o.id DESC LIMIT ?""",
                       (*args,rev,ts,key,limit+1))
        elif kind == 'signals':
            where,args = analytics.selection(p,signals=True)
            reason = p.get('rejection')
            if reason:
                where += ' AND EXISTS (SELECT 1 FROM json_each(d.reasons) WHERE value=?)'
                args.append(reason)
            rows = db.execute(f"""SELECT s.id,s.id AS signal,k.bar AS ts,k.symbol,k.iv,
                       s.strategy,s.side,s.regime,s.episode,d.stage,d.reasons
                       FROM signals s JOIN slots k ON k.id=s.slot
                       JOIN decisions d ON d.rowid=(SELECT x.rowid FROM decisions x
                         WHERE x.signal=s.id AND x.cohort='SHADOW' AND x.seq<=?
                         ORDER BY x.seq DESC LIMIT 1)
                       WHERE s.id<? AND k.id<=? AND {where}
                       ORDER BY s.id DESC LIMIT ?""",(rev,key,rev,*args,limit+1))
        elif kind == 'slots':
            rows = db.execute("""SELECT id,symbol,iv,bar AS ts,status FROM slots
                              WHERE id<=? AND id<? AND status NOT IN ('NO_SETUP','CANDIDATES')
                              ORDER BY id DESC LIMIT ?""",(rev,key,limit+1))
        elif kind == 'legacy':
            cohort = p.get('cohort','shadow')
            if cohort not in ('paper','shadow'):
                raise ValueError('cohort')
            rows = db.execute("""SELECT id,cohort,grp,0 AS ts,data FROM legacy
                                WHERE cohort=? AND id<? ORDER BY id DESC LIMIT ?""",
                              (cohort,key,limit+1))
        else:
            raise KeyError(kind)
        result = [dict(row) for row in rows]
        more = len(result)>limit
        result = result[:limit]
        for item in result:
            for field in ('flags','reasons'):
                if field in item:
                    item[field] = json.loads(item[field])
            if kind == 'legacy':
                data = json.loads(item.pop('data'))
                for field in ('symbol','side','reason','r','pnl','entry','exit','gap','opened','closed'):
                    item[field] = data.get(field)
                item['ts'] = item['closed'] or 0
        token = cursor(rev,result[-1]['ts'],result[-1]['id']) if more else None
        return dict(as_of_seq=rev,items=result,cursor=token)


class Reports:
    """One bounded worker and a small LRU. No expensive queries in handler threads."""
    def __init__(self,path,health):
        self.path = path
        self.health = health
        self.pool = ThreadPoolExecutor(max_workers=1,thread_name_prefix='statistics')
        self.lock = threading.Lock()
        self.cache = OrderedDict()
        self.jobs = {}

    def _build(self, kind, p):
        start = time.monotonic()
        try:
            with closing(connect(self.path)) as db:
                db.execute('BEGIN')
                v = versions(db)
                if kind == 'statistics':
                    data = analytics.summarize(db,p)
                    rev = v['closed_rev']
                else:
                    data = analytics.decision_analysis(db,p)
                    rev = v['decision_rev']
                data.update(as_of_seq=v['applied'],series=v['series'],revision=rev)
            slow = time.monotonic()-start > 30
            self.health.note('statistics','DEGRADED' if slow else 'OK')
            return data
        except Exception:
            self.health.note('statistics','DEGRADED','REPORT_FAILED')
            raise

    def request(self, kind, p, rev):
        if p.get('group','strategy') not in analytics.DIMENSIONS or p.get('scope','clean') not in (
                'window','clean','known','excluded'):
            raise ValueError('filter')
        key = (kind,encode(p))
        with self.lock:
            for name, job in list(self.jobs.items()):
                if job.done():
                    del self.jobs[name]
                    if not job.exception():
                        self.cache[name] = job.result()
                        if len(self.cache) > 16:
                            self.cache.popitem(last=False)
            old = self.cache.get(key)
            if old and old['revision']==rev:
                self.cache.move_to_end(key)
                return old
            if key not in self.jobs and len(self.jobs)<4:
                self.jobs[key] = self.pool.submit(self._build,kind,dict(p))
            return dict(computing=True,revision=rev)


class API:
    def __init__(self,path,health):
        self.path,self.health = path,health
        self.pages = Pages()
        self.reports = Reports(path,health)

    def close(self):
        self.reports.pool.shutdown(wait=True,cancel_futures=True)

    def get(self, kind, p):
        validate(p)
        if kind == 'health':
            return self.health.snapshot()
        if kind.startswith(('signals/','trades/')):
            sid = int(kind.split('/')[1])
            if not 0 < sid < 2**63:
                raise ValueError('id')
            return explain(self.path,sid)
        with closing(connect(self.path)) as db:
            db.execute('BEGIN')
            v = versions(db)
            rev = v['applied']
            if kind == 'status':
                health = self.health.snapshot()
                return dict(series=v['series'],rev=rev,enabled=bool(v['running']),
                            pending=v['pending'], opened=v['opened'],waiting=v['waiting'],
                            closed_rev=v['closed_rev'],decision_rev=v['decision_rev'],
                            paper=LOCK,ready=health['ready_for_shadow'],alive=health['alive'],
                            uptime_s=health['uptime_s'],resources=health['resources'],
                            states={k:x['state'] for k,x in health['components'].items()})
            if kind in ('statistics','reasons'):
                if self.health.snapshot()['components']['disk']['state'] != 'OK':
                    return dict(unavailable=True,error='DISK_PRESSURE')
                version = v['closed_rev' if kind=='statistics' else 'decision_rev']
                return self.reports.request(kind,p,version)
            if kind.startswith('legacy/'):
                legacy_id = int(kind.split('/')[1])
                row = db.execute('SELECT id,cohort,grp,data FROM legacy WHERE id=?',(legacy_id,)).fetchone()
                if not row:
                    raise KeyError('unknown legacy id')
                return dict(series='legacy_v0_1',id=row['id'],cohort=row['cohort'],
                            grp=row['grp'],trade=json.loads(row['data']))
            if kind == 'experiments':
                row = db.execute('SELECT * FROM series').fetchone()
                legacy = db.execute('SELECT name,total,digest FROM legacy_source').fetchone()
                return dict(series=v['series'],digest=row['digest'],
                            versions=json.loads(row['manifest'])['versions'],
                            legacy=dict(legacy) if legacy else None)
            if kind == 'shadow/open':
                result = self.pages.delta(db,rev,p)
            else:
                result = self.pages.page(db,kind,rev,p)
            result['series'] = 'legacy_v0_1' if kind=='legacy' else v['series']
            return result
