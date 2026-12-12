"""One consumer with bounded REST concurrency. No HTTP work in a transaction."""
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import json
import time
import uuid

from . import rules
from .engine import apply, day
from .execution import clock_ok, confirmation_wait_ms
from .health import Health
from .market import Clock, PublicREST
from .storage import Store, encode, sha


class Session:
    def __init__(self, path, clock, fault=lambda point: None, monitor=None):
        self.monitor = monitor
        self.clock = clock
        self.store = Store(path,apply,fault,monitor)
        self.boot = uuid.uuid4().hex
        self.ready = {}
        try:
            self.send('boot')
        except BaseException:
            self.store.close()
            raise

    def send(self, kind, uid=None, **data):
        stamp = self.clock.stamp()
        # A second clock read can invalidate a previously approved command.
        # Never leave a permanently unprocessable start at the head of the log.
        if kind == 'start' and not clock_ok(stamp):
            return None
        return self.store.accept(dict(**stamp, kind=kind, uid=uid or uuid.uuid4().hex,
                                      boot=self.boot, **data))

    def scan(self, **data):
        if self.monitor:
            data['health_blocks'] = self.monitor.blocked()
        seq = self.send('scan',**data)
        # Capture readiness only AFTER durable intent commit. This proof accompanies
        # the next relevant book event. A restart can only cancel an unfilled intent.
        ready = self.clock.stamp()
        for row in self.store.db.execute(
                'SELECT a.signal FROM active a JOIN signals s ON a.signal=s.id WHERE s.slot=?',
                (seq,)):
            if clock_ok(ready):
                self.ready[str(row[0])] = dict(ns=ready['ns'],hi=ready['hi'],boot=self.boot)

    def prepare_book(self, result, funds):
        active = self.store.db.execute('SELECT signal,symbol,stage FROM active').fetchall()
        watch = {r['symbol'] for r in active}
        waiting = {str(r['signal']) for r in active if r['stage']=='WAIT'}
        self.ready = {k:v for k,v in self.ready.items() if k in waiting}
        if not active:
            # There is no trading decision to reconstruct during an idle poll.
            account = json.loads(self.store.state()['account'])
            stamp = self.clock.stamp()
            if not clock_ok(stamp) or day(stamp['lo']) == account['day']:
                return
        payload = dict(result)
        payload['quotes'] = {k:q for k,q in result['quotes'].items() if k in watch}
        payload['funds'] = {k:f for k,f in funds.items() if k in watch}
        before = self.clock.stamp()
        # Project the upper bound back to receipt, allowing 100 ppm drift.
        # Time in the dispatcher queue must not legitimize a future quote.
        queued_ns = max(0, before['ns'] - result['received_ns'])
        upper = before['hi'] - queued_ns*9999//10_000_000_000
        delay = confirmation_wait_ms(before, [q['ts'] for q in payload['quotes'].values()
                                              if q['ts'] <= upper])
        payload['confirmation_upper'] = upper
        payload['confirmation_wait_ms'] = delay
        payload['ready'] = dict(self.ready)
        return payload

    def commit_book(self, payload):
        if self.monitor:
            payload['health_blocks'] = self.monitor.blocked()
            payload['quarantine'] = self.monitor.quarantined()
        self.send('book',**payload)

    def book(self, result, funds):
        """Synchronous adapter for offline clients. The scheduler uses a deadline."""
        payload = self.prepare_book(result, funds)
        if payload:
            if payload['confirmation_wait_ms']:
                time.sleep(payload['confirmation_wait_ms']/1000)
            self.commit_book(payload)

    def close(self, graceful=True):
        try:
            if graceful and not self.store.failed:
                self.send('finish')
        finally:
            self.store.close()


def fetch_slot(market, lower_ms, symbol, iv, bar, revision, cached_hour):
    """No clock writes in worker threads. Request bounds supplied by the dispatcher."""
    item = dict(symbol=symbol,iv=iv,bar=bar,start_revision=revision,bar_request_lower=lower_ms)
    expected_hour = (bar+1)//3600000*3600000-1
    try:
        if cached_hour is None:
            hourly, _ = market.candles(symbol,'1h')
            h = rules.features(hourly,'1h',expected_hour)
            cached_hour = (h,sha(encode(hourly).encode()))
        raw, ns = market.candles(symbol,iv)
        item.update(features=rules.features(raw,iv,bar),hour=cached_hour[0],
                    input_ns=ns,bar_hash=sha(encode(raw).encode()),hour_hash=cached_hour[1])
    except (OSError,RuntimeError,ValueError,KeyError,IndexError,TypeError) as exc:
        item.update(error='INPUT_MISSING',failure=type(exc).__name__)
    return item, cached_hour


def run(path, stop, start=False, pause=False, web=None):
    """Start explicitly with --start-shadow, or resume a committed running intent."""
    market, clock = PublicREST(), Clock()
    monitor = Health(path)
    session = Session(path,clock,monitor=monitor)
    monitor.start_thread()
    dashboard = None
    pending = None
    confirm_at = 0.
    due = dict(time=0,funding=0,book=0)
    pool = ThreadPoolExecutor(max_workers=4)
    futures = {}
    funds = {}
    done_slots, hourly = {}, {}
    retries = {}
    next_scan = 0.
    clean = False
    try:
        if web:
            from .web import Dashboard
            try:
                dashboard = Dashboard(path, monitor, **web)
                dashboard.start()
            except (OSError,ValueError) as exc:
                # The UI must fail closed without abandoning open observations.
                dashboard = None
                monitor.note('http','BLOCKED','PANEL_DISABLED')
                print('Dashboard disabled. Check SCALP_PASSWORD, SCALP_ORIGIN and port.',
                      type(exc).__name__, flush=True)
        if pause:
            session.send('pause')
        while not stop.is_set():
            now = time.monotonic()
            state = session.store.state()
            monitor.progress(state,clock.stamp(),market.until)
            monitor.note('risk','BLOCKED' if json.loads(state['account'])['unknown'] else 'OK')
            if dashboard:
                dashboard.process(session)
            if pending is not None and now >= confirm_at:
                session.commit_book(pending)
                pending = None
            for key, delay in [('time',60),('funding',45),('book',3),('scan',0)]:
                if key not in futures or not futures[key].done():
                    continue
                job = futures.pop(key)
                due[key] = now+delay
                try:
                    result = job.result()
                except (OSError,RuntimeError,ValueError,KeyError,TypeError) as exc:
                    monitor.note(dict(time='clock',book='quotes',scan='scanner').get(key,key),
                                 'DEGRADED',type(exc).__name__)
                    if key in ('funding','book'):
                        monitor.observe(key,{},clock.stamp())
                    print(key, type(exc).__name__, flush=True)
                    continue
                if key == 'time':
                    clock.calibrate(result)
                elif key == 'funding':
                    funds = result
                    monitor.observe('funding',funds,clock.stamp())
                elif key == 'book':
                    monitor.observe('book',result['quotes'],clock.stamp())
                    pending = session.prepare_book(result,funds)
                    if pending:
                        confirm_at = time.monotonic()+pending['confirmation_wait_ms']/1000
                        if not pending['confirmation_wait_ms']:
                            session.commit_book(pending)
                            pending = None
                else:
                    item, cache = result
                    if cache:
                        hourly[item['symbol']] = cache
                    slot = item['iv'], item['symbol'], item['bar']
                    attempts, _ = retries.get(slot, (0,0))
                    item['attempts'] = attempts+1
                    delay_s = (2,5,0)[attempts]
                    if (item.get('error') and delay_s and now >= market.until and
                            clock.stamp()['hi']+delay_s*1000-item['bar'] <= 90000):
                        retries[slot] = attempts+1, now+delay_s
                    else:
                        retries.pop(slot,None)
                        done_slots[slot[:2]] = item['bar']
                        session.scan(**item,signal_ns=time.monotonic_ns())
                        monitor.observe('scan',item,clock.stamp())
            if start and clock_ok(clock.stamp()):
                start = session.send('start') is None
            if 'time' not in futures and now >= due['time']:
                futures['time'] = pool.submit(market.calibration)
            if 'funding' not in futures and now >= due['funding']:
                futures['funding'] = pool.submit(market.funding)
            if pending is None and 'book' not in futures and now >= due['book']:
                futures['book'] = pool.submit(market.book,session.boot)
            if now >= next_scan and 'scan' not in futures:
                state = session.store.state()
                stamp = clock.stamp()
                if state['running'] and clock_ok(stamp):
                    next_scan = now+5
                    for iv in ('5m','15m'):
                        step = rules.INTERVALS[iv]
                        bar = stamp['lo']//step*step-1
                        if bar < state['enabled_ms']:
                            continue
                        for symbol in rules.SYMBOLS:
                            if done_slots.get((iv,symbol)) == bar:
                                continue
                            slot = iv,symbol,bar
                            attempts, retry_at = retries.get(slot,(0,0))
                            if stamp['hi']-bar > 90000:
                                if not session.store.db.execute(
                                        'SELECT 1 FROM slots WHERE symbol=? AND iv=? AND bar=?',
                                        (symbol,iv,bar)).fetchone():
                                    skipped = dict(symbol=symbol,iv=iv,bar=bar,attempts=attempts,
                                                   error='MISSED_SLOT')
                                    session.scan(**skipped)
                                    monitor.observe('scan',skipped,stamp)
                                done_slots[iv,symbol] = bar
                                retries.pop(slot,None)
                                continue
                            if retry_at > now:
                                next_scan = min(next_scan,retry_at)
                                continue
                            cache = hourly.get(symbol)
                            if cache and cache[0]['ts'] != (bar+1)//3600000*3600000-1:
                                cache = None
                            futures['scan'] = pool.submit(fetch_slot,market,stamp['lo'],symbol,iv,
                                                          bar,state['enabled_ms'],cache)
                            next_scan = now
                            break
                        if 'scan' in futures:
                            break
            timeout = .05 if not pending else min(.05,max(0.,confirm_at-time.monotonic()))
            if futures:
                wait(futures.values(),timeout=timeout,return_when=FIRST_COMPLETED)
            else:
                stop.wait(timeout)
        if pending:
            time.sleep(max(0.,confirm_at-time.monotonic()))
            session.commit_book(pending)
        if 'book' in futures:
            session.book(futures.pop('book').result(),funds)
        if 'scan' in futures:
            item, _ = futures.pop('scan').result()
            session.scan(**item,signal_ns=time.monotonic_ns())
        clean = True
    finally:
        if dashboard:
            dashboard.close()
        monitor.shutdown.set()
        pool.shutdown(wait=True,cancel_futures=True)
        session.close(graceful=clean)
