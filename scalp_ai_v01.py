#!/usr/bin/env python3
"""Scalp AI 0.1: strictly local paper futures research; public GET endpoints only."""
import os, time, json, math, sqlite3, threading, urllib.request, urllib.parse, urllib.error, statistics, hmac, base64
from pathlib import Path
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT=Path(__file__).resolve().parent
HTML='<!doctype html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Scalp AI — Research</title><style>\n:root{color-scheme:dark;--bg:#10151d;--card:#1a222e;--muted:#a9b5c5;--green:#63dba7;--red:#ff8c90;--border:#2c3949}*{box-sizing:border-box}body{margin:0;background:var(--bg);color:#eaf1fa;font:15px system-ui,sans-serif}main{max-width:1000px;margin:auto;padding:20px 14px}h1{font-size:26px;margin:0}h2{font-size:17px;margin:0 0 12px}.muted{color:var(--muted);font-size:12px}.tag{color:#f3c477;font-size:12px;letter-spacing:1px}header{display:flex;justify-content:space-between;align-items:center;margin-bottom:16px}.cards{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.panel,.metric{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:14px;margin-bottom:12px}.metric{margin:0}.value{font-size:25px;font-weight:650;margin-top:5px;font-variant-numeric:tabular-nums}.green{color:var(--green)}.red{color:var(--red)}button{border:1px solid var(--border);border-radius:9px;padding:12px 18px;font:inherit;color:#eaf1fa;background:#263446;cursor:pointer}button.start{background:#1b614a}button.stop{background:#713d48}button:disabled{opacity:.5}.actions{display:flex;gap:8px;margin:14px 0}.scroll{overflow-x:auto}table{border-collapse:collapse;width:100%;font-size:12px;white-space:nowrap}td,th{text-align:left;padding:9px 7px;border-bottom:1px solid var(--border)}th{color:var(--muted);font-weight:500}svg{width:100%;height:140px}#status{line-height:1.55;overflow-wrap:anywhere}pre{white-space:pre-wrap;overflow-wrap:anywhere;font:12px system-ui;margin:0;line-height:1.5}.alert{color:#f3c477}@media(min-width:700px){.cards{grid-template-columns:repeat(4,1fr)}}\n</style></head><body><main><header><div><div class="tag">RESEARCH / PAPER ONLY</div><h1>Scalp AI <span class="muted">v0.1</span></h1></div><div id="mode" class="muted">Загрузка</div></header><div class="cards"><div class="metric"><div class="muted">Капитал · USDT</div><div class="value" id="equity">—</div></div><div class="metric"><div class="muted">Чистый PNL</div><div class="value" id="pnl">—</div></div><div class="metric"><div class="muted">Просадка от пика</div><div class="value" id="dd">—</div></div><div class="metric"><div class="muted">Расход ИИ</div><div class="value">$0.00</div><div class="muted">ИИ пока не подключён</div></div></div><div class="actions"><button class="start" id="start">Запустить</button><button class="stop" id="stop">Стоп входов</button></div><section class="panel"><h2>Состояние системы</h2><div id="status" class="muted">Ожидание</div></section><section class="panel"><h2>График виртуального капитала</h2><svg id="chart" viewBox="0 0 320 140" preserveAspectRatio="none" role="img" aria-label="График капитала"></svg><div class="muted" id="range"></div></section><section class="panel"><h2>Открытые PAPER позиции</h2><div class="scroll"><table><thead><tr><th>Монета</th><th>Сторона</th><th>Вход</th><th>Стоп</th><th>Цель</th><th>PNL*</th></tr></thead><tbody id="positions"></tbody></table></div><div class="muted">*По последней доступной котировке, с модельными издержками.</div></section><section class="panel"><h2>Стратегии · теневой эксперимент</h2><div class="muted" id="counts"></div><div class="scroll"><table><thead><tr><th>Группа</th><th>N</th><th>Win%</th><th>Avg R</th><th>PF</th><th>Допуск</th></tr></thead><tbody id="groups"></tbody></table></div><div class="muted">Последние 120 результатов группы, без наблюдений с пробелами данных/funding. Допуск: минимум 60, две хронологические выборки.</div></section><section class="panel"><h2>Последние сделки PAPER</h2><div class="scroll"><table><thead><tr><th>Время UTC</th><th>Монета</th><th>Сторона</th><th>PNL</th><th>R</th><th>Выход</th><th>Качество</th></tr></thead><tbody id="trades"></tbody></table></div></section><section class="panel"><h2>Сканер</h2><pre id="decisions"></pre></section><section class="panel"><h2>Журнал</h2><pre id="logs"></pre></section><p class="muted">Только исследовательская симуляция. Нет связи с аккаунтом Binance и реальных ордеров. Котировки опрашиваются через REST; пропуски возможны. Комиссии и проскальзывание — модельные. Funding приблизительный при пересечении расчётного времени.</p></main><script>\nconst $=id=>document.getElementById(id),fmt=(x,n=2)=>Number.isFinite(x)?x.toFixed(n):\'—\', utc=t=>t?new Date(t).toISOString().slice(11,19):\'—\';function text(id,v){$(id).textContent=v}function rows(id,data,empty){const el=$(id);el.replaceChildren();if(!data.length){const tr=document.createElement(\'tr\'),td=document.createElement(\'td\');td.colSpan=7;td.textContent=empty;tr.append(td);el.append(tr);return}for(const row of data){const tr=document.createElement(\'tr\');for(const v of row){const td=document.createElement(\'td\');td.textContent=v;tr.append(td)}el.append(tr)}}function chart(arr){const svg=$(\'chart\');svg.replaceChildren();if(arr.length<2){text(\'range\',\'Недостаточно данных\');return}const v=arr.map(x=>x[1]),lo=Math.min(...v)-.01,hi=Math.max(...v)+.01;const poly=document.createElementNS(\'http://www.w3.org/2000/svg\',\'polyline\');poly.setAttribute(\'points\',v.map((x,i)=>`${i/(v.length-1)*320},${135-(x-lo)/(hi-lo)*130}`).join(\' \'));poly.setAttribute(\'fill\',\'none\');poly.setAttribute(\'stroke\',\'#63dba7\');poly.setAttribute(\'stroke-width\',\'2\');svg.append(poly);text(\'range\',fmt(Math.min(...v))+\' – \'+fmt(Math.max(...v))+\' USDT\')}\nasync function refresh(){try{const resp=await fetch(\'/api/state\',{cache:\'no-store\'});if(!resp.ok)throw Error(\'HTTP \'+resp.status);const s=await resp.json();text(\'equity\',fmt(s.equity));text(\'pnl\',fmt(s.equity-100));$(\'pnl\').className=\'value \'+(s.equity>=100?\'green\':\'red\');text(\'dd\',fmt((1-s.equity/s.peak)*100)+\'%\');text(\'mode\',s.running?\'СКАНИРОВАНИЕ\':\'ПАУЗА\');$(\'start\').disabled=s.running;$(\'stop\').disabled=!s.running;text(\'status\',`${s.fresh?\'Данные обновляются\':\'ВНИМАНИЕ: данные устарели\'} · ${s.quote_status}\\nКотировки: ${utc(s.last_quote)} UTC | Funding: ${s.fund_status}\\nСканер: ${s.scan_status} (${utc(s.last_scan)} UTC)\\nНовые PAPER входы: ${s.halt?\'БЛОКИРОВКА ПРОСАДКИ\':s.day_halt?\'ДНЕВНОЙ ЛИМИТ\':s.running?\'По допуску стратегии\':\'Отключены\'}`);$(\'status\').style.whiteSpace=\'pre-line\';chart(s.curve);rows(\'positions\',Object.values(s.positions).map(p=>[p.symbol,p.side===1?\'LONG\':\'SHORT\',fmt(p.entry,5),fmt(p.stop,5),fmt(p.target,5),fmt(p.qty*(p.side*(p.mark-p.entry)-.0005*(p.mark+p.entry))+p.funding,3)]),\'Нет открытых позиций\');text(\'counts\',`Теневых закрыто: ${s.counts.shadow} · открыто: ${Object.keys(s.shadow).length} · PAPER закрыто: ${s.counts.paper}`);rows(\'groups\',Object.entries(s.groups).map(([k,v])=>[k,v.n,v.win===null?\'—\':fmt(v.win*100,1),fmt(v.mean,3),fmt(v.pf),v.eligible?\'Да\':\'Тень\']),\'Идёт накопление статистики\');rows(\'trades\',s.paper.reverse().map(p=>[utc(p.closed),p.symbol,p.side===1?\'LONG\':\'SHORT\',fmt(p.pnl,3),fmt(p.r,2),p.reason,p.gap?\'Пробел/оценка\':\'OK\']),\'Пока нет сделок\');text(\'decisions\',Object.entries(s.decisions).map(([k,v])=>k+\' — \'+v).join(\'\\n\')||\'Ожидание закрытия свечи\');text(\'logs\',s.logs.slice().reverse().map(x=>utc(x.ts)+\' \'+x.msg).join(\'\\n\')||\'Пусто\')}catch(e){text(\'status\',\'Нет связи с приложением: \'+e.message);text(\'mode\',\'OFFLINE\')}}async function act(x){try{const r=await fetch(\'/api/\'+x,{method:\'POST\',headers:{\'X-Scalp-Action\':\'1\'}});if(!r.ok)throw Error(\'HTTP \'+r.status);await refresh()}catch(e){text(\'status\',\'Ошибка управления: \'+e.message)}}$(\'start\').onclick=()=>act(\'start\');$(\'stop\').onclick=()=>act(\'stop\');refresh();setInterval(refresh,5000);\n</script></body></html>\n'
SYMBOLS=('BTCUSDT','ETHUSDT','SOLUSDT','BNBUSDT','XRPUSDT','ADAUSDT','LINKUSDT','DOGEUSDT')
FEE=.0005; SLIP=.0002; RISK=.005; MAX_LEVERAGE=3; MAX_POS=2; MIN_NOTIONAL=10
INTERVALS={'5m':300000,'15m':900000,'1h':3600000}
STRATEGIES=('breakout','pullback','reversion')
BASE='https://fapi.binance.com'
def now(): return int(time.time()*1000)
def day(t): return datetime.fromtimestamp(t/1000,timezone.utc).date().isoformat()
def ema(v,n):
    a=2/(n+1); e=v[0]
    for x in v[1:]: e+=a*(x-e)
    return e

def features(raw,iv,t,max_age=120000):
    b=[r for r in raw if int(r[6])<t]
    step=INTERVALS[iv]
    if len(b)<100 or any(int(y[0])-int(x[0])!=step for x,y in zip(b,b[1:])) or not 0<t-int(b[-1][6])<max_age: raise ValueError('Свечи отсутствуют или устарели')
    c=[float(r[4]) for r in b]; h=[float(r[2]) for r in b]; l=[float(r[3]) for r in b]; v=[float(r[7]) for r in b]
    if not all(math.isfinite(x) and x>0 for x in c+h+l) or not all(math.isfinite(x) and x>=0 for x in v): raise ValueError('Некорректные свечи')
    p=c[-1]; atr=statistics.mean(max(h[i]-l[i],abs(h[i]-c[i-1]),abs(l[i]-c[i-1])) for i in range(-14,0))
    d=[c[i]-c[i-1] for i in range(-14,0)]; gain=sum(max(x,0) for x in d); loss=sum(max(-x,0) for x in d); rsi=100*gain/(gain+loss) if gain+loss else 50
    vol=statistics.mean(v[-21:-1]); buy=float(b[-1][10])/v[-1] if v[-1] else .5
    return dict(p=p,atr=atr,fast=ema(c,20),slow=ema(c,50),rsi=rsi,vol=v[-1]/vol if vol else 0,buy=buy,high=max(h[-21:-1]),low=min(l[-21:-1]),prev_h=h[-2],prev_l=l[-2],ts=int(b[-1][6]))

def regime(f):
    delta=(f['fast']-f['slow'])/f['p']
    return 'up' if delta>.002 else 'down' if delta<-.002 else 'range'

def candidates(f,context):
    p=f['p']; a=f['atr']; out=[]
    if not .0015<=a/p<=.05: return out
    if context=='up':
        if p>f['high'] and f['vol']>=1.3 and f['buy']>.54: out.append(('breakout',1))
        if f['prev_l']<=f['fast']+.25*a and p>max(f['fast'],f['prev_h']) and f['buy']>.51: out.append(('pullback',1))
    if context=='down':
        if p<f['low'] and f['vol']>=1.3 and f['buy']<.46: out.append(('breakout',-1))
        if f['prev_h']>=f['fast']-.25*a and p<min(f['fast'],f['prev_l']) and f['buy']<.49: out.append(('pullback',-1))
    if context=='range':
        if p<f['fast']-1.6*a and f['rsi']<30 and f['buy']>.50: out.append(('reversion',1))
        if p>f['fast']+1.6*a and f['rsi']>70 and f['buy']<.50: out.append(('reversion',-1))
    return out

def valid_quote(q,t):
    return q and all(math.isfinite(q[k]) for k in ('bid','ask','ts')) and 0<q['bid']<=q['ask'] and -2000<=t-q['ts']<=10000

def plan(q,f,side,iv,t):
    if not valid_quote(q,t): return None
    mid=(q['bid']+q['ask'])/2
    if (q['ask']-q['bid'])/mid>.0006 or abs(mid/f['p']-1)>.003: return None
    entry=(q['ask'] if side==1 else q['bid'])*(1+side*SLIP)
    dist=max(1.6*f['atr'],entry*.0035); stop=entry-side*dist; target=entry+side*2*dist
    if min(stop,target)<=0: return None
    stopfill=stop*(1-side*SLIP); targetfill=target*(1-side*SLIP)
    unit=side*(entry-stopfill)+FEE*(entry+stopfill)
    reward=side*(targetfill-entry)-FEE*(entry+targetfill)
    if unit<=0 or reward/unit<1.2 or (unit-dist)/dist>.4: return None
    return dict(side=side,entry=entry,stop=stop,target=target,unit=unit,opened=t,deadline=t+INTERVALS[iv]*12,funding=0.,gap=False,last=t)

def exit_value(p,q): return (q['bid'] if p['side']==1 else q['ask'])*(1-p['side']*SLIP)
def net(p,price): return p['qty']*(p['side']*(price-p['entry'])-FEE*(price+p['entry']))+p['funding']
def reason(p,q,t):
    px=q['bid'] if p['side']==1 else q['ask']; s=p['side']
    if s*(px-p['stop'])<=0: return 'stop'
    if s*(px-p['target'])>=0: return 'target'
    if t>=p['deadline']: return 'timeout'
    return None

def metrics(rows):
    r=[x['r'] for x in rows if not x['gap']]; w=sum(x>0 for x in r); gain=sum(max(0,x) for x in r); loss=sum(max(0,-x) for x in r)
    return dict(n=len(r),win=w/len(r) if r else None,mean=sum(r)/len(r) if r else None,pf=gain/loss if loss else None)

def eligible(rows):
    # Fixed chronological two-block gate; forward paper results are a separate cohort.
    r=[x for x in rows if not x['gap']][-120:]
    if len(r)<60: return False
    a,b=metrics(r[:-20]),metrics(r[-20:])
    return all(x['mean']>.08 and x['pf'] is not None and x['pf']>=1.15 for x in (a,b))

class PublicMarket:
    def __init__(self): self.lock=threading.Lock(); self.until=0
    def get(self,path,**params):
        with self.lock:
            if time.monotonic()<self.until: raise RuntimeError('Binance rate limit: пауза')
        req=urllib.request.Request(BASE+path+'?'+urllib.parse.urlencode(params),headers={'User-Agent':'ScalpAI-paper/0.1'})
        try:
            with urllib.request.urlopen(req,timeout=8) as response: return json.load(response)
        except urllib.error.HTTPError as e:
            if e.code in (418,429):
                try: delay=max(120,int(e.headers.get('Retry-After','120')))
                except ValueError: delay=120
                with self.lock: self.until=max(self.until,time.monotonic()+delay)
            raise RuntimeError(f'Binance HTTP {e.code}') from e
    def quotes(self):
        rows=self.get('/fapi/v1/ticker/bookTicker'); t=now(); out={}
        for r in rows:
            if r['symbol'] not in SYMBOLS: continue
            q=dict(bid=float(r['bidPrice']),ask=float(r['askPrice']),ts=int(r['time']))
            if valid_quote(q,t): out[r['symbol']]=q
        return out
    def funding(self):
        rows=self.get('/fapi/v1/premiumIndex'); return {r['symbol']:dict(rate=float(r['lastFundingRate']),next=int(r['nextFundingTime']),mark=float(r['markPrice']),ts=int(r['time'])) for r in rows if r['symbol'] in SYMBOLS}
    def candles(self,sym,iv): return self.get('/fapi/v1/klines',symbol=sym,interval=iv,limit=120)

def initial(): return dict(balance=100.,equity=100.,peak=100.,day=day(now()),day_start=100.,halt=False,day_halt=False,running=False,positions={},shadow={},seen={},decisions={},curve=[],logs=[],last_quote=0,last_scan=0,quote_status='Ожидание',scan_status='Ожидание',fund_status='Ожидание')

class Lab:
    def __init__(self,path,market=None):
        self.lock=threading.RLock(); self.market=market or PublicMarket(); self.quotes={}; self.funds={}; self.db=sqlite3.connect(path,check_same_thread=False); self.db.execute('PRAGMA journal_mode=WAL'); self.db.execute('CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY, data TEXT NOT NULL)'); self.db.execute('CREATE TABLE IF NOT EXISTS trades (id INTEGER PRIMARY KEY, cohort TEXT, grp TEXT, data TEXT NOT NULL)'); self.db.execute('CREATE INDEX IF NOT EXISTS trades_group ON trades(cohort,grp,id)'); old=self.db.execute('SELECT data FROM state WHERE id=1').fetchone(); self.s=json.loads(old[0]) if old else initial(); self.s['quote_status']='Перезапуск: ожидание котировок'; self.s['last_quote']=0; self.save()
    def save(self):
        self.db.execute('INSERT OR REPLACE INTO state VALUES(1,?)',(json.dumps(self.s,ensure_ascii=False,allow_nan=False),)); self.db.commit()
    def log(self,msg):
        self.s['logs']=(self.s['logs']+[dict(ts=now(),msg=msg)])[-100:]
    def rows(self,cohort,grp=None,limit=120):
        if grp is None: rows=self.db.execute('SELECT data FROM trades WHERE cohort=? ORDER BY id DESC LIMIT ?',(cohort,limit))
        else: rows=self.db.execute('SELECT data FROM trades WHERE cohort=? AND grp=? ORDER BY id DESC LIMIT ?',(cohort,grp,limit))
        return [json.loads(r[0]) for r in rows][::-1]
    def close(self,p,q,t,why,cohort):
        price=exit_value(p,q); pnl=net(p,price); row={**p,'exit':price,'closed':t,'pnl':pnl,'r':pnl/(p['qty']*p['unit']),'reason':why}
        self.db.execute('INSERT INTO trades(cohort,grp,data) VALUES(?,?,?)',(cohort,p['grp'],json.dumps(row,allow_nan=False))); 
        if cohort=='paper': self.s['balance']+=pnl; self.log(f"{p['symbol']} {why}: {pnl:+.3f} USDT")
    def monitor(self,quotes,t):
        s=self.s; self.quotes=quotes; fresh=True
        for field,cohort in [('positions','paper'),('shadow','shadow')]:
            for k,p in list(s[field].items()):
                q=quotes.get(p['symbol'])
                if not valid_quote(q,t):
                    if field=='positions': fresh=False
                    if t-p['last']>15000: p['gap']=True
                    continue
                if t-p['last']>15000: p['gap']=True
                # Funding is a pre-settlement estimate, not the exchange's actual ledger.
                if p['next_funding'] and t>=p['next_funding']:
                    p['funding']-=p['side']*p['qty']*p['fund_mark']*p['fund_rate']; p['gap']=True # excluded from promotion: funding approximate
                    f=self.funds.get(p['symbol']); p['next_funding']=f['next'] if f and f['next']>t else 0
                f=self.funds.get(p['symbol'])
                if f and f['next']>t and (not p['next_funding'] or f['next']==p['next_funding']): p.update(next_funding=f['next'],fund_rate=f['rate'],fund_mark=f['mark'])
                p['last']=t; p['mark']=exit_value(p,q); why=reason(p,q,t)
                if why: self.close(p,q,t,why,cohort); del s[field][k]
        s['equity']=s['balance']+sum(net(p,p['mark']) for p in s['positions'].values()); s['peak']=max(s['peak'],s['equity'])
        if day(t)!=s['day'] and fresh: s['day']=day(t); s['day_start']=s['equity']; s['day_halt']=False
        if s['equity']<=s['day_start']*.98: s['day_halt']=True
        if s['equity']<=s['peak']*.92: s['halt']=True
        if not s['curve'] or t-s['curve'][-1][0]>=60000: s['curve']=(s['curve']+[[t,s['equity']]])[-10080:]
        s['last_quote']=t if quotes else 0; s['quote_status']=f'{len(quotes)}/{len(SYMBOLS)} котировок; '+('OK' if fresh else 'позиции без свежих данных'); self.save()
    def consider(self,sym,iv,f,ctx,t):
        s=self.s; key=sym+':'+iv
        if not s['running'] or s['seen'].get(key)==f['ts'] or not 0<t-f['ts']<120000: return
        q=self.quotes.get(sym); fund=self.funds.get(sym)
        if not valid_quote(q,t) or not fund or not 0<=t-fund['ts']<120000 or fund['next']<=t or not all(math.isfinite(fund[k]) for k in ('rate','mark')) or fund['mark']<=0: s['decisions'][key]='Нет свежих котировок/funding'; return
        s['seen'][key]=f['ts']; notes=[]
        for strategy,side in candidates(f,ctx):
            grp=f'{strategy}:{iv}:{ctx}'; sk=sym+':'+grp; p=plan(q,f,side,iv,t)
            if not p: notes.append(strategy+': издержки/цена'); continue
            # Avoid scheduled funding crossing; late exit/outage can still cross.
            if p['deadline']+60000>=fund['next']: notes.append(strategy+': близко funding'); continue
            p.update(symbol=sym,grp=grp,strategy=strategy,iv=iv,regime=ctx,next_funding=fund['next'],fund_rate=fund['rate'],fund_mark=fund['mark']); p['mark']=exit_value(p,q)
            if sk not in s['shadow']: s['shadow'][sk]={**p,'qty':1/p['unit']}
            if not eligible(self.rows('shadow',grp)): notes.append(strategy+': тень'); continue
            if s['halt'] or s['day_halt'] or len(s['positions'])>=MAX_POS or sym in s['positions'] or any(not valid_quote(self.quotes.get(x['symbol']),t) for x in s['positions'].values()): notes.append(strategy+': лимит'); continue
            equity=s['equity']; used=sum(x['entry']*x['qty'] for x in s['positions'].values()); qty=max(0,min(equity*RISK/p['unit'],(equity*MAX_LEVERAGE-used)/p['entry'],equity*1.5/p['entry']))
            if qty*p['entry']<MIN_NOTIONAL: notes.append(strategy+': малая позиция'); continue
            s['positions'][sym]={**p,'qty':qty}; s['equity']=s['balance']+sum(net(x,x['mark']) for x in s['positions'].values()); notes.append(strategy+': PAPER'); self.log(f'{sym} {strategy} PAPER {"LONG" if side==1 else "SHORT"}')
        s['decisions'][key]='; '.join(notes) or 'Нет сетапа'; self.save()
    def quote_loop(self):
        while True:
            try:
                q=self.market.quotes()
                with self.lock: self.monitor(q,now())
            except Exception as e:
                with self.lock: self.quotes={}; self.s['last_quote']=0; self.s['quote_status']=str(e); self.save()
            time.sleep(3)
    def fund_loop(self):
        while True:
            try:
                f=self.market.funding()
                with self.lock: self.funds=f; self.s['fund_status']='OK'; self.save()
            except Exception as e:
                with self.lock: self.s['fund_status']=str(e); self.save()
            time.sleep(45)
    def scan_loop(self):
        done={}
        while True:
            for iv in ('5m','15m'):
                t=now(); slot=t//INTERVALS[iv]
                with self.lock: running=self.s['running']
                if not running or done.get(iv)==slot or t%INTERVALS[iv]>90000: continue
                done[iv]=slot
                for sym in SYMBOLS:
                    try:
                        # Hourly context from already-closed bars, independent of entry timeframe.
                        raw=self.market.candles(sym,'1h'); ctx=regime(features(raw,'1h',now(),3600000+10000))
                        f=features(self.market.candles(sym,iv),iv,now())
                        with self.lock: self.consider(sym,iv,f,ctx,now()); self.s['scan_status']='OK'; self.s['last_scan']=now(); self.save()
                    except Exception as e:
                        with self.lock: self.s['decisions'][sym+':'+iv]=str(e); self.s['scan_status']=str(e); self.save()
            time.sleep(5)
    def snapshot(self):
        with self.lock:
            s=json.loads(json.dumps(self.s)); s['paper']=self.rows('paper',limit=100); s['shadow_recent']=self.rows('shadow',limit=100); s['counts']={k:self.db.execute('SELECT count(*) FROM trades WHERE cohort=?',(k,)).fetchone()[0] for k in ('paper','shadow')}; s['groups']={}
            for (grp,) in self.db.execute('SELECT DISTINCT grp FROM trades WHERE cohort="shadow"').fetchall():
                rows=self.rows('shadow',grp); s['groups'][grp]={**metrics(rows),'eligible':eligible(rows)}
            s['ai_cost']=0; s['fresh']=now()-s['last_quote']<12000; return s

class Handler(BaseHTTPRequestHandler):
    def authorized(self):
        pw=os.getenv('SCALP_PASSWORD','')
        if not pw: return True
        val='Basic '+base64.b64encode(('admin:'+pw).encode()).decode(); got=self.headers.get('Authorization','')
        if hmac.compare_digest(val,got): return True
        self.send_response(401); self.send_header('WWW-Authenticate','Basic realm="Scalp AI"'); self.end_headers(); return False
    def send(self,data,typ='application/json',code=200):
        self.send_response(code); self.send_header('Content-Type',typ); self.send_header('Cache-Control','no-store'); self.send_header('X-Content-Type-Options','nosniff'); self.send_header('X-Frame-Options','DENY'); self.end_headers(); self.wfile.write(data)
    def do_GET(self):
        if not self.authorized(): return
        if self.path=='/': self.send(HTML.encode('utf-8'),'text/html; charset=utf-8')
        elif self.path=='/api/state': self.send(json.dumps(lab.snapshot(),ensure_ascii=False).encode())
        else: self.send(b'Not found','text/plain',404)
    def do_POST(self):
        if not self.authorized(): return
        if self.headers.get('X-Scalp-Action')!='1' or self.path not in ('/api/start','/api/stop'): self.send(b'Forbidden','text/plain',403); return
        with lab.lock: lab.s['running']=self.path.endswith('/start'); lab.log('Новые входы '+('включены' if lab.s['running'] else 'остановлены')); lab.save()
        self.send(b'{}')
    def log_message(self,*args): pass

if __name__=='__main__':
    lab=Lab(os.getenv('SCALP_DB',str(ROOT/'scalp.sqlite')))
    for target in (lab.quote_loop,lab.fund_loop,lab.scan_loop): threading.Thread(target=target,daemon=True).start()
    port=int(os.getenv('SCALP_PORT',os.getenv('PORT','8080')))
    print(f'Scalp AI PAPER ONLY — 127.0.0.1:{port}',flush=True)
    ThreadingHTTPServer(('127.0.0.1',port),Handler).serve_forever()
