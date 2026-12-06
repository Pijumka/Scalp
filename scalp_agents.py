#!/usr/bin/env python3
"""
Бот с ИИ-агентами для Binance Futures. ВИРТУАЛЬНАЯ торговля по реальным ценам (деньги не тратятся).

Запуск:
  python3 -m venv v && v/bin/pip install requests anthropic
  export ANTHROPIC_API_KEY=sk-ant-...   # ключ из platform.claude.com
  export BOT_PASSWORD=придумайте_пароль # защита кнопок Старт/Стоп
  v/bin/python scalp_agents.py
Дальше откройте в браузере http://АДРЕС_СЕРВЕРА:8080, введите пароль, нажмите «Старт».

Как работает: Python сам собирает данные Binance и считает показатели (бесплатно).
Агент-аналитик (дешёвая модель) выбирает сделку, агент-риск-менеджер (модель посильнее) может её отклонить.
Стопы, тейки, лимиты просадки и бюджет токенов проверяются кодом, а не ИИ.
Не является инвестиционной рекомендацией и не гарантирует прибыль.
"""
import os, json, time, re, csv, threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import requests

CFG = dict(
    token_budget=int(os.getenv("TOKEN_BUDGET", 1_000_000)),  # общий лимит токенов, потом авто-стоп
    cycle_sec=int(os.getenv("CYCLE_SEC", 300)),              # как часто думают агенты
    monitor_sec=10,                                          # как часто проверяются стопы/тейки (без ИИ)
    model_analyst=os.getenv("MODEL_ANALYST", "claude-haiku-5-5"),
    model_risk=os.getenv("MODEL_RISK", "claude-sonnet-5-5"),
    equity=float(os.getenv("START_EQUITY", 100)),            # виртуальный депозит, USDT
    risk_pct=1.0, max_positions=2, max_drawdown_pct=5.0, daily_loss_pct=3.0, max_hold_min=60,
    min_rr=1.5, fee=0.0005, slip=0.0002, min_volume=50e6, candidates=4, max_leverage=10,
)
PASSWORD = os.getenv("BOT_PASSWORD", "")
F = "https://fapi.binance.com"
LOCK, STOP = threading.Lock(), threading.Event()
CLIENT = None


class BudgetExceeded(Exception):
    pass


def new_state():
    e = CFG["equity"]
    return dict(running=False, tokens_in=0, tokens_out=0, equity=e, start_equity=e, day_start=e,
                day=datetime.now(timezone.utc).date().isoformat(), pos=[], closed=[], log=[], cycles=0, error=None)


S = new_state()


def log(msg):
    S["log"].append(time.strftime("%H:%M:%S ") + msg)
    S["log"] = S["log"][-60:]
    print(msg, flush=True)


def api(path, **p):
    r = requests.get(F + path, params=p, timeout=10)
    r.raise_for_status()
    return r.json()


# ---------- индикаторы ----------
def ema(v, n):
    k, e = 2 / (n + 1), v[0]
    for x in v[1:]:
        e = x * k + e * (1 - k)
    return e


def rsi(c, n=14):
    g = l = 0.0
    for i in range(1, n + 1):
        d = c[i] - c[i - 1]
        g, l = (g + d, l) if d > 0 else (g, l - d)
    g, l = g / n, l / n
    for i in range(n + 1, len(c)):
        d = c[i] - c[i - 1]
        g = (g * (n - 1) + max(d, 0)) / n
        l = (l * (n - 1) + max(-d, 0)) / n
    return 100.0 if l == 0 else 100 - 100 / (1 + g / l)


def atr(K, n=14):
    t = [max(K[i][1] - K[i][2], abs(K[i][1] - K[i - 1][3]), abs(K[i][2] - K[i - 1][3])) for i in range(1, len(K))]
    a = sum(t[:n]) / n
    for x in t[n:]:
        a = (a * (n - 1) + x) / n
    return a


def kl(sym, iv, limit):  # строки: (open, high, low, close, volume)
    return [(float(x[1]), float(x[2]), float(x[3]), float(x[4]), float(x[5]))
            for x in api("/fapi/v1/klines", symbol=sym, interval=iv, limit=limit)]


# ---------- сбор данных (без ИИ) ----------
def candidates():
    t = api("/fapi/v1/ticker/24hr")
    c = [x for x in t if x["symbol"].endswith("USDT") and "_" not in x["symbol"] and float(x["quoteVolume"]) >= CFG["min_volume"]]
    c.sort(key=lambda x: float(x["quoteVolume"]) * (1 + abs(float(x["priceChangePercent"])) / 5), reverse=True)
    busy = {p["symbol"] for p in S["pos"]}
    return [x["symbol"] for x in c if x["symbol"] not in busy][:CFG["candidates"]]


def features(sym):
    k5, k1 = kl(sym, "5m", 80), kl(sym, "1h", 60)
    d, pi = api("/fapi/v1/depth", symbol=sym, limit=20), api("/fapi/v1/premiumIndex", symbol=sym)
    c5, c1, price = [x[3] for x in k5], [x[3] for x in k1], float(pi["markPrice"])
    a = atr(k5)
    b, s = sum(float(x[1]) for x in d["bids"][:10]), sum(float(x[1]) for x in d["asks"][:10])
    bid, ask = float(d["bids"][0][0]), float(d["asks"][0][0])
    return dict(symbol=sym, price=price, atr=a, atr_pct=round(a / price * 100, 3), rsi5=round(rsi(c5), 1),
                ema7_vs_25_5m="выше" if ema(c5, 7) > ema(c5, 25) else "ниже",
                trend_1h="вверх" if ema(c1, 20) > ema(c1, 50) else "вниз",
                chg_1h_pct=round((price / c5[-13] - 1) * 100, 2), obi=round((b - s) / ((b + s) or 1), 2),
                spread_pct=round((ask - bid) / price * 100, 3), funding_pct=round(float(pi["lastFundingRate"]) * 100, 4),
                hi_4h=max(x[1] for x in k5[-48:]), lo_4h=min(x[2] for x in k5[-48:]))


# ---------- ИИ-агенты ----------
ANALYST = ("Ты скальпинг-аналитик крипто-фьючерсов. Тебе дают признаки по нескольким монетам. Выбери максимум ОДНУ сделку или откажись. "
           "Входи только при явном перевесе: тренд 1ч и EMA в одну сторону, стакан не против, RSI не перегрет, спред и funding приемлемы. "
           "Стоп ставь за ближайшим уровнем (hi_4h для шорта, lo_4h для лонга) и не ближе 1 ATR (atr_pct от цены), R:R не меньше 1.5. "
           'Ответ ТОЛЬКО JSON: {"decision":"LONG|SHORT|NONE","symbol":"...","sl":число,"tp":число,"confidence":0-100,"reason":"до 20 слов"}. Сомневаешься: NONE.')
RISK = ("Ты риск-менеджер. Получаешь предложение сделки, признаки и состояние счёта. Можешь только одобрить или отклонить. "
        "Отклоняй при противоречии признаков, перегреве, серии убытков, узком стопе, низкой ликвидности или уверенности ниже 60. "
        'Ответ ТОЛЬКО JSON: {"approve":true|false,"reason":"до 20 слов"}')


def llm(model, system, user, max_tokens=800):
    if S["tokens_in"] + S["tokens_out"] >= CFG["token_budget"]:
        raise BudgetExceeded()
    r = CLIENT.messages.create(model=model, max_tokens=max_tokens, system=system, messages=[{"role": "user", "content": user}])
    S["tokens_in"] += r.usage.input_tokens
    S["tokens_out"] += r.usage.output_tokens
    S["stop"] = getattr(r, "stop_reason", "")
    return "".join(b.text for b in r.content if getattr(b, "type", "") == "text")


def jparse(t):
    m = re.search(r"\{.*\}", t, re.S)
    try:
        return json.loads(m.group(0)) if m else {}
    except ValueError:
        return {}


def pub(f):
    return {k: v for k, v in f.items() if k != "atr"}


def validate(p, feats):  # жёсткая проверка кодом: ИИ не может обойти правила
    f, side = feats.get(p.get("symbol")), p.get("decision")
    if side not in ("LONG", "SHORT") or not f:
        return None
    try:
        e, sl, tp = f["price"], float(p["sl"]), float(p["tp"])
    except (KeyError, TypeError, ValueError):
        return None
    d = 1 if side == "LONG" else -1
    if d * (e - sl) <= 0 or d * (tp - e) <= 0:
        return None
    risk = abs(e - sl)
    rr = abs(tp - e) / risk
    if rr < CFG["min_rr"] or not (0.8 * f["atr"] <= risk <= 3 * f["atr"]):
        return None
    return dict(symbol=f["symbol"], d=d, sl=sl, tp=tp, rr=round(rr, 2), conf=int(p.get("confidence", 0) or 0), reason=str(p.get("reason", ""))[:120])


# ---------- виртуальное исполнение ----------
def open_pos(pr, f):
    e = f["price"] * (1 + pr["d"] * CFG["slip"])
    qty = S["equity"] * CFG["risk_pct"] / 100 / abs(e - pr["sl"])
    qty = min(qty, S["equity"] * CFG["max_leverage"] / e)
    fee = qty * e * CFG["fee"]
    S["equity"] -= fee
    S["pos"].append(dict(symbol=pr["symbol"], d=pr["d"], e=e, qty=qty, sl=pr["sl"], tp=pr["tp"], t=int(time.time() * 1000), fee_in=fee, reason=pr["reason"]))
    log(f"ОТКРЫТО {'ЛОНГ' if pr['d'] > 0 else 'ШОРТ'} {pr['symbol']} вход {e:.6g} стоп {pr['sl']:.6g} тейк {pr['tp']:.6g} R:R {pr['rr']}")


def close_pos(p, px, why):
    px = px * (1 - p["d"] * CFG["slip"])
    pnl = (px - p["e"]) * p["d"] * p["qty"] - px * p["qty"] * CFG["fee"]
    S["equity"] += pnl
    net = pnl - p["fee_in"]
    S["pos"].remove(p)
    row = dict(time=time.strftime("%Y-%m-%d %H:%M"), symbol=p["symbol"], side="LONG" if p["d"] > 0 else "SHORT", entry=round(p["e"], 6), exit=round(px, 6), pnl=round(net, 3), why=why)
    S["closed"].append(row)
    new = not os.path.exists("trades.csv")
    with open("trades.csv", "a", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)
    log(f"ЗАКРЫТО {p['symbol']} ({why}) результат {net:+.2f} USDT")


def check(p):
    start = (p["t"] // 60000 + 1) * 60000
    for x in api("/fapi/v1/klines", symbol=p["symbol"], interval="1m", startTime=start, limit=1000):
        h, l = float(x[2]), float(x[3])
        if (l <= p["sl"]) if p["d"] > 0 else (h >= p["sl"]):  # при одновременном касании считаем стоп
            return p["sl"], "стоп"
        if (h >= p["tp"]) if p["d"] > 0 else (l <= p["tp"]):
            return p["tp"], "тейк"
    if time.time() * 1000 - p["t"] > CFG["max_hold_min"] * 60000:
        return float(api("/fapi/v1/premiumIndex", symbol=p["symbol"])["markPrice"]), "таймаут"
    return None


def monitor():
    for p in list(S["pos"]):
        r = check(p)
        if r:
            close_pos(p, *r)


def cycle():
    today = datetime.now(timezone.utc).date().isoformat()
    if today != S["day"]:
        S["day"], S["day_start"] = today, S["equity"]
    if (S["start_equity"] - S["equity"]) / S["start_equity"] * 100 >= CFG["max_drawdown_pct"]:
        log("Просадка достигла лимита: авто-стоп")
        STOP.set()
        return
    if (S["day_start"] - S["equity"]) / S["day_start"] * 100 >= CFG["daily_loss_pct"]:
        log("Дневной лимит убытка: новые сделки не открываю")
        return
    if len(S["pos"]) >= CFG["max_positions"]:
        log("Лимит позиций, жду")
        return
    feats = {}
    for s in candidates():
        try:
            feats[s] = features(s)
        except Exception as e:
            log(f"{s}: нет данных ({e})")
    if not feats:
        return
    txt = llm(CFG["model_analyst"], ANALYST, json.dumps({k: pub(v) for k, v in feats.items()}, ensure_ascii=False))
    prop = jparse(txt)
    if not prop:
        log(f"Ответ аналитика не распознан ({S.get('stop')}): {txt[:200]!r}")
    pr = validate(prop, feats)
    log(f"Аналитик: {prop.get('decision', '?')} {prop.get('symbol', '')} {prop.get('reason', '')}"[:160])
    if not pr:
        return
    acc = dict(equity=round(S["equity"], 2), open_positions=len(S["pos"]), last_results=[c["pnl"] for c in S["closed"][-5:]],
               day_pnl_pct=round((S["equity"] - S["day_start"]) / S["day_start"] * 100, 2))
    txt = llm(CFG["model_risk"], RISK, json.dumps(dict(proposal=pr, features=pub(feats[pr["symbol"]]), account=acc), ensure_ascii=False))
    rv = jparse(txt)
    if not rv:
        log(f"Ответ риск-менеджера не распознан ({S.get('stop')}): {txt[:200]!r}")
    log(f"Риск-менеджер: {'одобрил' if rv.get('approve') is True else 'отклонил'} {rv.get('reason', '')}"[:160])
    if rv.get("approve") is True and pr["conf"] >= 60:
        open_pos(pr, feats[pr["symbol"]])


def worker():
    last, errs = 0.0, 0
    while not STOP.is_set():
        try:
            monitor()
            if time.time() - last >= CFG["cycle_sec"]:
                last = time.time()
                S["cycles"] += 1
                cycle()
            errs, S["error"] = 0, None
        except BudgetExceeded:
            log("Бюджет токенов исчерпан: авто-стоп")
            break
        except Exception as e:
            errs += 1
            S["error"] = str(e)
            log(f"Ошибка: {e}")
            if errs >= 5:
                log("Слишком много ошибок подряд: авто-стоп")
                break
        STOP.wait(CFG["monitor_sec"])
    for p in list(S["pos"]):  # при остановке виртуальные позиции закрываются по рынку
        try:
            close_pos(p, float(api("/fapi/v1/premiumIndex", symbol=p["symbol"])["markPrice"]), "остановка")
        except Exception:
            pass
    S["running"] = False
    log("Остановлен")


def start():
    with LOCK:
        if S["running"]:
            return
        STOP.clear()
        S["running"] = True
        S["error"] = None
        log("Запуск")
        threading.Thread(target=worker, daemon=True).start()


# ---------- веб-панель со Стартом и Стопом ----------
PAGE = """<!doctype html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Бот-агенты</title><style>body{background:#0b0e11;color:#eaecef;font:14px -apple-system,Arial;margin:0;padding:12px;max-width:480px;margin:auto}
.c{background:#161a1e;border-radius:10px;padding:12px;margin-bottom:10px}button,input{font:inherit;border-radius:8px;border:1px solid #2b3139;background:#1e2329;color:#eaecef;padding:10px}
.g{background:#0ecb81;color:#000;border:0;font-weight:700}.r{background:#f6465d;color:#fff;border:0;font-weight:700}.m{color:#848e9c;font-size:12px}
.row{display:flex;justify-content:space-between;gap:8px;padding:4px 0}pre{white-space:pre-wrap;font-size:12px;margin:0}.bar{height:6px;background:#2b3139;border-radius:3px}.bar i{display:block;height:100%;background:#f0b90b;border-radius:3px}</style></head><body>
<div class="c"><b>Бот с ИИ-агентами</b> <span class="m">виртуальная торговля, реальные цены</span><br><br><input id="k" type="password" placeholder="Пароль" style="width:100%;box-sizing:border-box">
<div style="display:flex;gap:8px;margin-top:8px"><button class="g" style="flex:1" onclick="go('start')">▶ Старт</button><button class="r" style="flex:1" onclick="go('stop')">■ Стоп</button></div></div>
<div class="c" id="s">Введите пароль</div><div class="c"><b>Позиции</b><div id="p" class="m">нет</div></div><div class="c"><b>Последние сделки</b><div id="h" class="m">нет</div></div><div class="c"><b>Журнал</b><pre id="l"></pre></div>
<div class="m">Не является инвестиционной рекомендацией. Результат на бумаге не гарантирует прибыль в реальности.</div>
<script>const k=document.getElementById('k');k.value=localStorage.getItem('k')||'';
async function go(a){localStorage.setItem('k',k.value);await fetch('/'+a,{method:'POST',headers:{'X-Key':k.value}});load()}
async function load(){const r=await fetch('/state',{headers:{'X-Key':k.value}});if(!r.ok){document.getElementById('s').textContent='Неверный пароль';return}
const d=await r.json(),u=d.tokens_in+d.tokens_out,p=d.equity-d.start_equity;
document.getElementById('s').innerHTML=`<div class="row"><span>Статус</span><b>${d.running?'🟢 Работает':'⚪ Остановлен'}</b></div><div class="row"><span>Депозит (вирт.)</span><b>${d.equity.toFixed(2)} USDT (${p>=0?'+':''}${p.toFixed(2)})</b></div>
<div class="row"><span>Токены</span><b>${u.toLocaleString('ru')} / ${d.budget.toLocaleString('ru')}</b></div><div class="bar"><i style="width:${Math.min(100,u/d.budget*100)}%"></i></div><div class="m">Циклов: ${d.cycles}${d.error?' · Ошибка: '+d.error:''}</div>`;
document.getElementById('p').innerHTML=d.pos.map(x=>`${x.d>0?'ЛОНГ':'ШОРТ'} ${x.symbol} вход ${x.e.toPrecision(6)} стоп ${x.sl} тейк ${x.tp}`).join('<br>')||'нет';
document.getElementById('h').innerHTML=d.closed.slice(-8).reverse().map(x=>`${x.time} ${x.side} ${x.symbol} ${x.pnl>=0?'+':''}${x.pnl} (${x.why})`).join('<br>')||'нет';
document.getElementById('l').textContent=d.log.slice(-25).join('\\n')}
setInterval(load,3000);load()</script></body></html>"""


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def send(self, code, body, ct="application/json"):
        b = body.encode() if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type", ct + "; charset=utf-8")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def ok(self):
        return self.headers.get("X-Key") == PASSWORD

    def do_GET(self):
        if self.path == "/":
            return self.send(200, PAGE, "text/html")
        if self.path == "/state" and self.ok():
            return self.send(200, json.dumps(dict(S, budget=CFG["token_budget"])))
        self.send(401, "{}")

    def do_POST(self):
        if not self.ok():
            return self.send(401, "{}")
        if self.path == "/start":
            start()
        elif self.path == "/stop":
            STOP.set()
        self.send(200, "{}")


if __name__ == "__main__":
    if not PASSWORD or not os.getenv("ANTHROPIC_API_KEY"):
        raise SystemExit("Задайте переменные BOT_PASSWORD и ANTHROPIC_API_KEY (см. начало файла).")
    import anthropic
    CLIENT = anthropic.Anthropic()
    print("Панель: http://0.0.0.0:%s" % os.getenv("PORT", 8080))
    ThreadingHTTPServer(("0.0.0.0", int(os.getenv("PORT", 8080))), H).serve_forever()
