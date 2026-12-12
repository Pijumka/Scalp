"""Runtime telemetry independent of the database writer and dashboard clients."""
from collections import deque
from pathlib import Path
import json
import math
import os
import shutil
import socket
import threading
import time

from .rules import INTERVALS, SYMBOLS


class Health:
    def __init__(self, path):
        self.path = Path(path)
        self.lock = threading.RLock()
        self.start = self.last_cpu = self.last_progress = time.monotonic()
        self.cpu = time.process_time()
        self.stats = {}
        self.parts = {}
        self.changes = deque(maxlen=32)
        self.log = Path(str(self.path)+'.incidents.jsonl')
        self.incidents = deque(maxlen=32)
        self._read_incidents()
        self.quotes = {}
        self.funding = {}
        self.next_funding = {}
        self.scans = {}
        self.recovering = {'book':set(),'funding':set()}
        self.running = False
        self.enabled = None
        self.until = 0
        self.clock_base = None
        self.revision = 0
        self.requests = deque(maxlen=500)
        self.shutdown = threading.Event()
        for name in ('execution','storage','clock','risk','scanner','quotes','funding'):
            self.note(name,'STARTING')
        self.note('statistics','OK')
        self.note('http','PAUSED')
        self.note('backup','UNKNOWN','NOT_VERIFIED')
        self.poll()

    def _read_incidents(self):
        # Bound startup I/O. Ignore a torn record, but report degraded evidence.
        bad = False
        try:
            with self.log.open('rb') as src:
                offset = max(0, os.fstat(src.fileno()).st_size - 65536)
                src.seek(offset)
                if offset:
                    src.readline()
                for raw in src:
                    if not raw.strip():
                        continue
                    try:
                        event = json.loads(raw)
                        if not (isinstance(event,list) and len(event)==4
                                and type(event[0]) is int and all(isinstance(v,str) for v in event[1:])):
                            raise ValueError
                        self.incidents.append(event)
                    except (ValueError,UnicodeError):
                        bad = True
        except FileNotFoundError:
            pass
        except OSError:
            bad = True
        self.note('incidents','DEGRADED' if bad else 'OK','LOG_INCOMPLETE' if bad else '')

    def _record(self, event):
        self.incidents.append(event)
        try:
            # A leading newline separates a previous incomplete final write.
            raw = ('\n'+json.dumps(event,separators=(',',':'))+'\n').encode()
            fd = os.open(self.log,os.O_WRONLY|os.O_CREAT|os.O_APPEND|os.O_NOFOLLOW,0o600)
            try:
                if os.write(fd,raw) != len(raw):
                    raise OSError('short incident write')
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            self.note('incidents','BLOCKED','INCIDENT_WRITE_FAILED')

    def note(self, name, state, code=''):
        now = time.monotonic()
        with self.lock:
            part = self.parts.setdefault(name,dict(errors=0,success=None))
            if (part.get('state'),part.get('code')) != (state,code):
                severe = ('BLOCKED','RECOVERING','DEGRADED')
                important = state in severe or part.get('state') in severe
                part.update(state=state,code=code,since=now)
                self.changes.append([int(time.time()),name,state,code])
                if important and name!='incidents':
                    self._record(self.changes[-1])
            part['attempt'] = now
            if state == 'OK':
                part.update(success=now,errors=0)
            elif state in ('BLOCKED','DEGRADED','RECOVERING'):
                part['errors'] += 1

    def progress(self, state, stamp, until):
        with self.lock:
            self.last_progress = time.monotonic()
            self.running = bool(state['running'])
            self.revision = state['applied']
            self.enabled = state['enabled_ms']
            self.until = until
            self.clock_base = stamp['hi'],self.last_progress
            self.note('clock','OK' if stamp['trusted'] else 'BLOCKED',
                      '' if stamp['trusted'] else 'CLOCK_UNCERTAIN')

    def observe(self, kind, packet, stamp):
        with self.lock:
            if kind == 'scan':
                self.scans[packet['symbol'],packet['iv']] = (packet['bar'],packet.get('error'))
                return
            quotes = kind == 'book'
            dest = self.quotes if quotes else self.funding
            for symbol in SYMBOLS:
                row = packet.get(symbol)
                prev, streak = dest.get(symbol,(0,0))
                valid = (row and (0 < row['bid'] <= row['ask'] if quotes else
                                  row['mark'] > 0 and row['next'] > stamp['hi'])
                         and row['ts'] <= stamp['hi'] and row['ts'] >= prev
                         and stamp['hi']-row['ts'] < (10001 if quotes else 120000))
                if not valid:
                    self.recovering[kind].add(symbol)
                    dest[symbol] = (prev,0)
                elif row['ts'] > prev:
                    if not quotes:
                        self.next_funding[symbol] = row['next']
                    if prev and row['ts']-prev > (10000 if quotes else 120000):
                        self.recovering[kind].add(symbol)
                        streak = 0
                    dest[symbol] = (row['ts'],min(streak+1,3))
                    if streak+1 >= 3:
                        self.recovering[kind].discard(symbol)

    def quarantined(self):
        with self.lock:
            return sorted(self.recovering['book'] | self.recovering['funding'])

    def http(self, status, seconds):
        with self.lock:
            self.requests.append((time.monotonic(),status,seconds))

    def poll(self):
        now = time.monotonic()
        with self.lock:
            if now-self.last_cpu >= 1:
                cpu = time.process_time()
                self.stats['cpu_pct'] = round((cpu-self.cpu)/(now-self.last_cpu)*100,2)
                self.cpu,self.last_cpu = cpu,now
            pages = int(Path('/proc/self/statm').read_text().split()[1])
            rss = pages*os.sysconf('SC_PAGE_SIZE')
            disk = shutil.disk_usage(self.path.parent)
            wal = Path(str(self.path)+'-wal')
            try:
                wal_bytes = wal.stat().st_size
            except FileNotFoundError:
                wal_bytes = 0
            self.stats.update(rss_bytes=rss,free_bytes=disk.free,wal_bytes=wal_bytes,
                              db_bytes=self.path.stat().st_size)
            critical = disk.free < max(.10*disk.total,2*1024**3)
            warning = disk.free < max(.20*disk.total,4*1024**3) or wal_bytes > 64*1024**2
            self.note('disk','BLOCKED' if critical else 'DEGRADED' if warning else 'OK')
            self.note('process','DEGRADED' if rss > 300*1024**2 or
                      self.stats.get('cpu_pct',0)>85 else 'OK')
            lag = now-self.last_progress
            self.note('execution','BLOCKED' if lag>3 else 'DEGRADED' if lag>1 else 'OK')
            if self.requests:
                recent = [r for r in self.requests if r[0] > now-300]
                bad = sum(r[1]>=500 or r[2]>2 for r in recent)
                self.note('http','DEGRADED' if recent and bad/len(recent)>.05 else 'OK')
            if self.clock_base:
                ms = self.clock_base[0]+int(1000*(now-self.clock_base[1]))
                for name, data, warn, limit in [('quotes',self.quotes,6000,10000),
                                                 ('funding',self.funding,90000,119999)]:
                    ages = [ms-t for sym,(t,n) in data.items() if n and 0 <= ms-t <= limit
                            and (name=='quotes' or self.next_funding.get(sym,0)>ms)]
                    level = ('BLOCKED' if not ages else 'DEGRADED' if len(ages)<len(SYMBOLS)
                             or max(ages)>warn or self.recovering['book' if name=='quotes' else 'funding'] else 'OK')
                    self.note(name,'BLOCKED' if self.until>now else level,
                              'RATE_LIMIT' if self.until > now else '')
                late, missed = [], []
                if self.running and self.enabled is not None:
                    for iv in ('5m','15m'):
                        bar = ms//INTERVALS[iv]*INTERVALS[iv]-1
                        if bar < self.enabled:
                            continue
                        for sym in SYMBOLS:
                            last,err = self.scans.get((sym,iv),(0,None))
                            if err or (bar > last and ms-bar >= 90000):
                                (missed if err or ms-bar>=120000 else late).append(sym+'/'+iv)
                self.note('scanner','PAUSED' if not self.running else
                          'BLOCKED' if missed else 'DEGRADED' if late else 'OK',
                          ','.join(missed or late))

    def blocked(self):
        with self.lock:
            return [n for n in ('execution','storage','disk','risk','clock','incidents')
                    if self.parts[n]['state'] in ('BLOCKED','RECOVERING')]

    def snapshot(self):
        now = time.monotonic()
        with self.lock:
            age = lambda t: None if t is None else int((now-t)*1000)
            parts = {k:dict(state=v['state'],code=v['code'],errors=v['errors'],
                            since_ms=age(v['since']),success_age_ms=age(v['success']),
                            attempt_age_ms=age(v['attempt'])) for k,v in self.parts.items()}
            ms = (self.clock_base[0]+age(self.clock_base[1])) if self.clock_base else 0
            def ages(data):
                return {s: [ms-data[s][0],data[s][1]] if s in data and data[s][0] else None
                        for s in SYMBOLS}
            ready = self.until <= now and any(
                        s not in self.quarantined() and self.quotes.get(s,(0,0))[1] and self.funding.get(s,(0,0))[1]
                        and 0<=ms-self.quotes[s][0]<=10000 and 0<=ms-self.funding[s][0]<120000
                        and self.next_funding.get(s,0)>ms
                        for s in SYMBOLS)
            return dict(resources=dict(self.stats),uptime_s=int(now-self.start),
                        incidents=list(self.incidents),
                        alive=now-self.last_progress<=30,revision=self.revision,
                        ready_for_shadow=self.running and ready and not self.blocked(),
                        paper_locked=True,quarantined=self.quarantined(),components=parts,changes=list(self.changes),
                        quotes=ages(self.quotes),funding=ages(self.funding),
                        retry_after=max(0,math.ceil(self.until-now)))

    def start_thread(self):
        def watch():
            while not self.shutdown.wait(2):
                self.poll()
                notify = os.getenv('NOTIFY_SOCKET')
                if notify and time.monotonic()-self.last_progress < 5:
                    try:
                        with socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM) as sock:
                            sock.settimeout(.1)
                            addr = '\0'+notify[1:] if notify.startswith('@') else notify
                            sock.sendto(b'WATCHDOG=1',addr)
                    except OSError:
                        self.note('watchdog','DEGRADED','NOTIFY_FAILED')
        threading.Thread(target=watch,name='health',daemon=True).start()
