"""Public USD-M REST adapter and bounded exchange time estimates."""
from dataclasses import dataclass
import json
import math
import threading
import time
from urllib import error, parse, request

from .rules import SYMBOLS


@dataclass(frozen=True)
class Probe:
    begin: int
    end: int
    exchange: int
    wall: int

    def bounds(self, ns, wall):
        elapsed = (ns-self.end)/1e6
        rtt = (self.end-self.begin)/1e6
        center = self.exchange + elapsed + rtt/2
        margin = rtt/2 + 5 + abs(elapsed)*.0001
        trusted = (0 <= elapsed <= 180000 and 0 <= rtt and margin <= 500
                   and abs(wall-self.wall-elapsed) <= 500)
        return dict(ns=ns,ms=round(center),lo=math.floor(center-margin),
                    hi=math.ceil(center+margin),trusted=trusted,rtt_ms=rtt)


class Clock:
    def __init__(self):
        self.probe = None
        self.valid = False

    def calibrate(self, samples):
        last = samples[-1]
        bounds = [x.bounds(last.end,last.wall) for x in samples]
        if (len(samples) != 3 or not all(b['trusted'] for b in bounds)
                or max(b['lo'] for b in bounds) > min(b['hi'] for b in bounds)):
            self.valid = False
            return
        self.probe = min(samples,key=lambda x:x.end-x.begin)
        self.valid = True

    def stamp(self):
        ns, wall = time.monotonic_ns(), time.time_ns()//1000000
        if not self.probe:
            return dict(ns=ns,ms=wall,lo=wall,hi=wall,trusted=False)
        stamp = self.probe.bounds(ns,wall)
        self.valid = self.valid and stamp['trusted']
        stamp['trusted'] = self.valid
        return stamp


class PublicREST:
    def __init__(self):
        self.lock = threading.Lock()
        self.until = 0

    def get(self, endpoint, **params):
        with self.lock:
            if time.monotonic() < self.until:
                raise RuntimeError('RATE_LIMIT')
        url = 'https://fapi.binance.com/fapi/v1/' + endpoint
        if params:
            url += '?' + parse.urlencode(params)
        try:
            with request.urlopen(url,timeout=8) as response:
                data = response.read(2_000_001)
                received = time.monotonic_ns()
                if len(data) > 2_000_000:
                    raise ValueError('OVERSIZE')
                return json.loads(data), received
        except error.HTTPError as ex:
            if ex.code in (418,429):
                try:
                    wait = max(120,int(ex.headers.get('Retry-After','120')))
                except ValueError:
                    wait = 120
                with self.lock:
                    self.until = max(self.until,time.monotonic()+wait)
            raise

    def calibration(self):
        probes = []
        for _ in range(3):
            start = time.monotonic_ns()
            data, end = self.get('time')
            probes.append(Probe(start,end,int(data['serverTime']),time.time_ns()//1000000))
        return probes

    def candles(self, symbol, iv):
        return self.get('klines',symbol=symbol,interval=iv,limit=120)

    def funding(self):
        rows, _ = self.get('premiumIndex')
        out = {}
        for r in rows:
            if isinstance(r,dict) and r.get('symbol') in SYMBOLS:
                try:
                    mark, rate = float(r['markPrice']), float(r['lastFundingRate'])
                    if math.isfinite(mark) and math.isfinite(rate):
                        out[r['symbol']] = dict(mark=mark,rate=rate,ts=int(r['time']),
                                                next=int(r['nextFundingTime']))
                except (KeyError,ValueError,TypeError):
                    continue
        return out

    def book(self, boot):
        ns = time.monotonic_ns()
        out = {}
        try:
            rows, received = self.get('ticker/bookTicker')
        except (OSError,ValueError,RuntimeError) as exc:
            return dict(request_ns=ns,received_ns=time.monotonic_ns(),request_boot=boot,
                        quotes={},error=type(exc).__name__)
        for r in rows:
            if isinstance(r,dict) and r.get('symbol') in SYMBOLS:
                try:
                    bid, ask = float(r['bidPrice']), float(r['askPrice'])
                    if math.isfinite(bid) and math.isfinite(ask):
                        out[r['symbol']] = dict(bid=bid,ask=ask,ts=int(r['time']))
                except (KeyError,ValueError,TypeError):
                    continue
        return dict(request_ns=ns,received_ns=received,request_boot=boot,quotes=out)
