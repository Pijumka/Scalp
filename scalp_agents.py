#!/usr/bin/env python3
"""
Бот с ИИ-агентами для Binance Futures, версия 3 (скальпинг на 1м/5м). ВИРТУАЛЬНАЯ торговля по реальным ценам.

Запуск:
  export ANTHROPIC_API_KEY='sk-ant-...'
  export BOT_PASSWORD='пароль_латиницей'
  v/bin/python scalp_agents.py     # затем http://АДРЕС:8080 -> Старт / Стоп

Как работает:
  1. Сканер (без ИИ) каждые ~15 с смотрит десятки активных монет и ищет события на минутных свечах:
     рывок цены, всплеск объёма, пробой максимума/минимума последнего часа.
  2. КОД строит сигнал: направление события, подтверждение лентой сделок и стаканом, RSI, спред, ATR 5м,
     стоп и цель от ATR 5м. Сигналы появляются регулярно.
  3. Агент-аналитик (Haiku) видит готовые сигналы и выбирает TAKE или SKIP (SKIP только при явной причине).
  4. Агент-риск-менеджер (Sonnet) может отклонить сделку только при явной причине.
  5. Отклонённые сигналы НЕ пропадают: они ведутся как «теневые» сделки. Панель сравнивает результат
     одобренных и отклонённых: так видно, помогает ли ИИ-фильтр или просто отрезает хорошие сделки.
  Сделки живут до 20 минут. Режим обучения (LEARN=1, по умолчанию) мягче; LEARN=0 строже.
Не является инвестиционной рекомендацией и не гарантирует прибыль.
"""
import os, json, time, re, csv, threading
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import requests

LEARN = os.getenv("LEARN", "1") == "1"
CFG = dict(
    token_budget=int(os.getenv("TOKEN_BUDGET", 1_000_000)),
    scan_sec=int(os.getenv("SCAN_SEC", 15)),
    universe=int(os.getenv("UNIVERSE", 40)), universe_sec=600,
    max_calls_hour=int(os.getenv("MAX_CALLS_HOUR", 40)), min_call_gap=20, max_cand=4,
    model_analyst=os.getenv("MODEL_ANALYST", "claude-haiku-5-5"),
    model_risk=os.getenv("MODEL_RISK", "claude-sonnet-5-5"),
    equity=float(os.getenv("START_EQUITY", 100)),
    risk_pct=1.0, max_positions=2, max_drawdown_pct=5.0, daily_loss_pct=3.0, max_hold_min=20,
    fee=0.0005, slip=0.0002, min_volume=50e6, max_leverage=10, max_shadow=40,
    # пороги: режим обучения мягче
    move_z=2.5 if LEARN else 3.0, vol_ratio=2.5 if LEARN else 3.0, min_delta=0.05 if LEARN else 0.15,
    obi_floor=-0.25 if LEARN else 0.0, rr=1.5 if LEARN else 1.8, min_atr_pct=0.15 if LEARN else 0.20,
    max_spread=0.06 if LEARN else 0.04, min_conf=50 if LEARN else 65, cooldown_sec=300 if LEARN else 600,
)
PASSWORD = os.getenv("BOT_PASSWORD", "")
F = "https://fapi.binance.com"
LOCK, STOP = threading.Lock(), threading.Event()
CLIENT = None
U, COOL, CALLS = {}, {}, deque()


class BudgetExceeded(Exception):
    pass


def new_state():
    e = CFG["equity"]
    return dict(running=False, tokens_in=0, tokens_out=0, equity=e, start_equity=e, day_start=e,
                day=datetime.now(timezone.utc).date().isoformat(), pos=[], shadow=[], closed=[], log=[], scans=0,
                watch=0, last_call=0.0, note="", error=None, filtered={}, signals=0)


S = new_state()


def log(msg):
    S["log"].append(time.strftime("%H:%M:%S ") + msg)
    S["log"] = S["log"][-70:]
    print(msg, flush=True)


def note(msg):
    if S["note"] != msg:
        S["note"] = msg
        log(msg)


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


# ---------- список монет (раз в 10 минут) ----------
def refresh_universe():
    t = api("/fapi/v1/ticker/24hr")
    c = [x for x in t if x["symbol"].endswith("USDT") and "_" not in x["symbol"] and float(x["quoteVolume"]) >= CFG["min_volume"]]
    c.sort(key=lambda x: float(x["quoteVolume"]) * (1 + abs(float(x["priceChangePercent"])) / 5), reverse=True)

    def one(s):
        try:
            k = kl(s, "5m", 60)
            return s, dict(atr_pct=atr(k) / k[-1][3] * 100)
        except Exception:
            return None
    with ThreadPoolExecutor(8) as ex:
        res = [r for r in ex.map(one, [x["symbol"] for x in c[:CFG["universe"]]]) if r]
    U.clear()
    U.update(dict(res))
    S["watch"] = len(U)
    log(f"Список обновлён: слежу за {len(U)} монетами")


# ---------- сканер событий и построение сигнала (без ИИ) ----------
def probe(s):
    try:
        k = kl(s, "1m", 62)
    except Exception:
        return None
    cl, price = k[:-1], k[-1][3]
    rng = sum(x[1] - x[2] for x in cl[-20:]) / 20 or 1e-12
    z = (price - cl[-3][3]) / rng
    vr = cl[-1][4] / ((sum(x[4] for x in cl[-21:-1]) / 20) or 1e-12)
    body = abs(cl[-1][3] - cl[-1][0]) / rng
    hi, lo = max(x[1] for x in cl[-60:-2]), min(x[2] for x in cl[-60:-2])
    ev, dirs, score = [], [], 0.0
    if abs(z) >= CFG["move_z"]:
        ev.append(("рывок " + ("вверх" if z > 0 else "вниз") + f" {abs(z):.1f} свечи/3м"))
        dirs.append(1 if z > 0 else -1)
        score += abs(z) / CFG["move_z"]
    if vr >= CFG["vol_ratio"] and body >= 0.8:
        up = cl[-1][3] > cl[-1][0]
        ev.append(f"объём x{vr:.1f} " + ("на росте" if up else "на падении"))
        dirs.append(1 if up else -1)
        score += vr / CFG["vol_ratio"]
    if price > hi * 1.0002 and cl[-2][3] <= hi:
        ev.append("пробой максимума часа")
        dirs.append(1)
        score += 1.5
    if price < lo * 0.9998 and cl[-2][3] >= lo:
        ev.append("пробой минимума часа")
        dirs.append(-1)
        score += 1.5
    if not ev or len(set(dirs)) > 1:  # нет события или события противоречат друг другу
        return None
    return dict(symbol=s, price=price, dir=dirs[0], events=ev, score=score, k1=k, hi60=hi, lo60=lo)


def build_signal(e):
    """Возвращает (сигнал, '') или (None, причина отсева кодом)."""
    s, d, price = e["symbol"], e["dir"], e["price"]
    k5 = kl(s, "5m", 60)
    a5, c5 = atr(k5), [x[3] for x in k5]
    atr_pct = a5 / price * 100
    if atr_pct < CFG["min_atr_pct"]:
        return None, "ATR мал для комиссий"
    tr = api("/fapi/v1/aggTrades", symbol=s, limit=500)
    t_end, buy, sell = tr[-1]["T"], 0.0, 0.0
    for x in tr:
        if x["T"] >= t_end - 90000:
            v = float(x["q"]) * float(x["p"])
            if x["m"]:
                sell += v
            else:
                buy += v
    delta = (buy - sell) / ((buy + sell) or 1)
    dep = api("/fapi/v1/depth", symbol=s, limit=20)
    b, a = sum(float(x[1]) for x in dep["bids"][:10]), sum(float(x[1]) for x in dep["asks"][:10])
    obi = (b - a) / ((b + a) or 1)
    spread = (float(dep["asks"][0][0]) - float(dep["bids"][0][0])) / price * 100
    fund = float(api("/fapi/v1/premiumIndex", symbol=s)["lastFundingRate"]) * 100
    c1 = [x[3] for x in e["k1"]]
    rs5, r1 = rsi(c5), rsi(c1)
    if spread > CFG["max_spread"]:
        return None, "спред широкий"
    if d * delta < CFG["min_delta"]:
        return None, "лента против"
    if d * obi < CFG["obi_floor"]:
        return None, "стакан против"
    if (d > 0 and rs5 > 78) or (d < 0 and rs5 < 22):
        return None, "RSI5 перегрет"
    if abs(price - ema(c5, 25)) / a5 > 3.5:
        return None, "поздно: цена далеко от EMA"
    dist = max(a5, price * 0.0015)
    ahead = (e["hi60"] - price) / a5 if d > 0 and e["hi60"] > price else (price - e["lo60"]) / a5 if d < 0 and e["lo60"] < price else 9.9
    w30 = e["k1"][-31:-1]
    vwap = sum((x[1] + x[2] + x[3]) / 3 * x[4] for x in w30) / (sum(x[4] for x in w30) or 1)
    c1h = [x[3] for x in kl(s, "1h", 55)]
    tr1h = "вверх" if ema(c1h, 20) > ema(c1h, 50) else "вниз"
    return dict(symbol=s, d=d, side="LONG" if d > 0 else "SHORT", price=price, sl=price - d * dist, tp=price + d * dist * CFG["rr"],
                stop_dist=dist, events=e["events"], stop_pct=round(dist / price * 100, 3), target_pct=round(dist * CFG["rr"] / price * 100, 3),
                atr5_pct=round(atr_pct, 3), rsi1=round(r1, 1), rsi5=round(rs5, 1),
                ema7_vs_25_5m="выше" if ema(c5, 7) > ema(c5, 25) else "ниже", vs_vwap_30m="выше" if price > vwap else "ниже",
                tape_delta_90s=round(delta, 2), obi=round(obi, 2), spread_pct=round(spread, 3), funding_pct=round(fund, 4),
                trend_1h=tr1h, ctx_1h="по тренду" if (d > 0) == (tr1h == "вверх") else "контртренд", to_level_ahead_atr=round(ahead, 1)), ""


# ---------- ИИ-агенты ----------
ANALYST = ("Ты скальпинг-аналитик крипто-фьючерсов. Сделки живут 5-20 минут. Тебе дают сигналы, которые УЖЕ прошли проверки кода "
           "(лента и стакан не против, RSI не перегрет, спред и ATR приемлемы) вместе с планом стопа и цели. "
           "Для каждого сигнала реши TAKE или SKIP. SKIP только при явной причине: уровень прямо перед входом (to_level_ahead_atr меньше 0.7), "
           "рывок выглядит разовым без поддержки ленты, перегрев, широкий спред. Тренд 1ч и funding это только справка, "
           "контртренд сам по себе не причина для SKIP. Режим обучения: если явной причины против нет, выбирай TAKE. "
           'Ответ ТОЛЬКО JSON: {"decisions":[{"symbol":"...","action":"TAKE|SKIP","confidence":0-100,"reason":"до 15 слов"}]}')
RISK = ("Ты риск-менеджер. Получаешь сделки, одобренные аналитиком, и состояние счёта. Отклоняй ТОЛЬКО при явной причине: "
        "3 и больше убытков подряд, дневной минус больше 2%, сильно коррелированные позиции, противоречия в данных. Иначе одобряй. "
        'Ответ ТОЛЬКО JSON: {"decisions":[{"symbol":"...","approve":true|false,"reason":"до 15 слов"}]}')


def llm(model, system, user, max_tokens=4000):
    if S["tokens_in"] + S["tokens_out"] >= CFG["token_budget"]:
        raise BudgetExceeded()
    import anthropic
    kw = dict(model=model, max_tokens=max_tokens, system=system, messages=[{"role": "user", "content": user}])
    try:  # низкий уровень усилий: модель думает меньше, и размышления не съедают ответ
        r = CLIENT.messages.create(**kw, extra_body={"output_config": {"effort": os.getenv("EFFORT", "low")}})
    except anthropic.BadRequestError:
        r = CLIENT.messages.create(**kw)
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


def decisions(j):
    out = {}
    for x in (j.get("decisions") or []):
        if isinstance(x, dict) and x.get("symbol"):
            try:
                conf = int(x.get("confidence", 0) or 0)
            except (TypeError, ValueError):
                conf = 0
            out[str(x["symbol"])] = dict(action=str(x.get("action", "")).upper(), conf=conf, approve=x.get("approve") is True, reason=str(x.get("reason", ""))[:100])
    return out


# ---------- виртуальное исполнение ----------
def open_pos(sg):
    d, e = sg["d"], sg["price"] * (1 + sg["d"] * CFG["slip"])
    qty = min(S["equity"] * CFG["risk_pct"] / 100 / sg["stop_dist"], S["equity"] * CFG["max_leverage"] / e)
    fee = qty * e * CFG["fee"]
    S["equity"] -= fee
    S["pos"].append(dict(symbol=sg["symbol"], d=d, e=e, qty=qty, sl=sg["sl"], tp=sg["tp"], t=int(time.time() * 1000), fee_in=fee, stop_dist=sg["stop_dist"], src="одобрен"))
    log(f"ОТКРЫТО {sg['side']} {sg['symbol']} вход {e:.6g} стоп {sg['sl']:.6g} тейк {sg['tp']:.6g}")


def add_shadow(sg, src, reason=""):
    if len(S["shadow"]) >= CFG["max_shadow"]:
        return
    S["shadow"].append(dict(symbol=sg["symbol"], d=sg["d"], e=sg["price"] * (1 + sg["d"] * CFG["slip"]), sl=sg["sl"], tp=sg["tp"],
                            t=int(time.time() * 1000), stop_dist=sg["stop_dist"], src=src, reason=reason))


def close_pos(p, px, why, kind):
    d = p["d"]
    px = px * (1 - d * CFG["slip"])
    gross = (px - p["e"]) * d
    net_unit = gross - px * CFG["fee"] - p["e"] * CFG["fee"]  # результат на единицу с обеими комиссиями
    if kind == "real":
        qty = p["qty"]
        S["equity"] += qty * (gross - px * CFG["fee"])  # комиссия входа списана при открытии
        S["pos"].remove(p)
    else:
        qty = min(S["equity"] * CFG["risk_pct"] / 100 / p["stop_dist"], S["equity"] * CFG["max_leverage"] / p["e"])
        S["shadow"].remove(p)
    row = dict(time=time.strftime("%Y-%m-%d %H:%M"), symbol=p["symbol"], side="LONG" if d > 0 else "SHORT", entry=round(p["e"], 6), exit=round(px, 6),
               pnl=round(qty * net_unit, 3), R=round(net_unit / p["stop_dist"], 2), why=why, kind=kind, src=p["src"])
    S["closed"].append(row)
    S["closed"] = S["closed"][-500:]
    new = not os.path.exists("trades.csv")
    with open("trades.csv", "a", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)
    if kind == "real":
        log(f"ЗАКРЫТО {p['symbol']} ({why}) {row['pnl']:+.2f} USDT, {row['R']:+.2f}R")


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
    for kind, lst in (("real", S["pos"]), ("shadow", S["shadow"])):
        for p in list(lst):
            try:
                r = check(p)
            except Exception:
                continue
            if r:
                close_pos(p, *r, kind)


def stats():
    out = {}
    for name, kind in (("approved", "real"), ("rejected", "shadow")):
        rows = [c for c in S["closed"] if c["kind"] == kind]
        n = len(rows)
        out[name] = dict(n=n, win=round(sum(1 for c in rows if c["R"] > 0) / n * 100) if n else None,
                         avg_r=round(sum(c["R"] for c in rows) / n, 2) if n else None, total_r=round(sum(c["R"] for c in rows), 2))
    return out


def can_open():
    today = datetime.now(timezone.utc).date().isoformat()
    if today != S["day"]:
        S["day"], S["day_start"] = today, S["equity"]
    if (S["start_equity"] - S["equity"]) / S["start_equity"] * 100 >= CFG["max_drawdown_pct"]:
        log("Просадка достигла лимита: авто-стоп")
        STOP.set()
        return False
    if (S["day_start"] - S["equity"]) / S["day_start"] * 100 >= CFG["daily_loss_pct"]:
        note("Дневной лимит убытка: новые сделки не открываю")
        return False
    return len(S["pos"]) < CFG["max_positions"]


def decide(sigs):
    now = time.time()
    while CALLS and now - CALLS[0] > 3600:
        CALLS.popleft()
    if len(CALLS) >= CFG["max_calls_hour"] or now - S["last_call"] < CFG["min_call_gap"]:
        for sg in sigs:
            add_shadow(sg, "лимит ИИ")
        note("Лимит вызовов ИИ: сигналы идут только в теневые")
        return
    S["note"] = ""
    CALLS.append(now)
    S["last_call"] = now
    brief = {sg["symbol"]: {k: v for k, v in sg.items() if k not in ("sl", "tp", "stop_dist", "d", "price")} for sg in sigs}
    txt = llm(CFG["model_analyst"], ANALYST, json.dumps(brief, ensure_ascii=False))
    dec = decisions(jparse(txt))
    if not dec:
        log(f"Ответ аналитика не распознан ({S.get('stop')}): {txt[:200]!r}")
    take = []
    for sg in sigs:
        a = dec.get(sg["symbol"])
        if a:
            log(f"ИИ: {sg['symbol']} {a['action']} {a['conf']}% {a['reason']}"[:170])
        if a and a["action"] == "TAKE" and a["conf"] >= CFG["min_conf"]:
            take.append((a["conf"], sg))
        else:
            add_shadow(sg, "отклонён ИИ", a["reason"] if a else "нет ответа")
    take.sort(key=lambda x: -x[0])
    slots = CFG["max_positions"] - len(S["pos"])
    for _, sg in take[slots:]:
        add_shadow(sg, "нет свободных слотов")
    take = take[:max(slots, 0)]
    if not take:
        return
    acc = dict(equity=round(S["equity"], 2), open_positions=[p["symbol"] for p in S["pos"]],
               last_results_R=[c["R"] for c in S["closed"] if c["kind"] == "real"][-5:],
               day_pnl_pct=round((S["equity"] - S["day_start"]) / S["day_start"] * 100, 2))
    txt = llm(CFG["model_risk"], RISK, json.dumps(dict(trades={sg["symbol"]: brief[sg["symbol"]] for _, sg in take}, account=acc), ensure_ascii=False))
    rv = decisions(jparse(txt))
    if not rv:
        log(f"Ответ риск-менеджера не распознан ({S.get('stop')}): {txt[:200]!r}")
    for _, sg in take:
        r = rv.get(sg["symbol"])
        log(f"Риск: {sg['symbol']} {'одобрил' if r and r['approve'] else 'отклонил'} {r['reason'] if r else 'нет ответа'}"[:170])
        if r and r["approve"]:
            open_pos(sg)
        else:
            add_shadow(sg, "отклонён риском", r["reason"] if r else "нет ответа")


def scan():
    S["scans"] += 1
    now = time.time()
    busy = {p["symbol"] for p in S["pos"] + S["shadow"]}
    syms = [s for s, v in U.items() if s not in busy and now - COOL.get(s, 0) > CFG["cooldown_sec"] and v["atr_pct"] >= CFG["min_atr_pct"]]
    with ThreadPoolExecutor(8) as ex:
        evs = [r for r in ex.map(probe, syms) if r]
    if not evs:
        return
    evs.sort(key=lambda e: e["score"], reverse=True)
    sigs, cut = [], []
    for e in evs[:CFG["max_cand"]]:
        COOL[e["symbol"]] = now
        try:
            sg, why = build_signal(e)
        except Exception as ex:
            log(f"{e['symbol']}: нет данных ({ex})")
            continue
        if sg:
            sigs.append(sg)
            S["signals"] += 1
        else:
            S["filtered"][why] = S["filtered"].get(why, 0) + 1
            cut.append(f"{e['symbol'].replace('USDT', '')} ({why})")
    if cut:
        log("Кодом отсеяно: " + ", ".join(cut))
    if sigs:
        log("Сигналы: " + "; ".join(f"{s['side']} {s['symbol']} {', '.join(s['events'])}" for s in sigs)[:190])
        decide(sigs)


def worker():
    last_uni, errs = 0.0, 0
    while not STOP.is_set():
        try:
            monitor()
            if time.time() - last_uni >= CFG["universe_sec"] or not U:
                refresh_universe()
                last_uni = time.time()
            if can_open():
                scan()
            errs, S["error"] = 0, None
        except BudgetExceeded:
            log("Бюджет токенов исчерпан: авто-стоп")
            break
        except Exception as e:
            S["error"] = str(e)
            log(f"Ошибка: {e}")
            if "429" in str(e) or "418" in str(e):
                STOP.wait(60)
                continue
            errs += 1
            if errs >= 5:
                log("Слишком много ошибок подряд: авто-стоп")
                break
        STOP.wait(CFG["scan_sec"])
    for p in list(S["pos"]):  # при остановке виртуальные позиции закрываются по рынку
        try:
            close_pos(p, float(api("/fapi/v1/premiumIndex", symbol=p["symbol"])["markPrice"]), "остановка", "real")
        except Exception:
            pass
    S["shadow"].clear()
    S["running"] = False
    log("Остановлен")


def start():
    with LOCK:
        if S["running"]:
            return
        STOP.clear()
        S["running"] = True
        S["error"] = None
        log("Запуск" + (" (режим обучения)" if LEARN else " (строгий режим)"))
        threading.Thread(target=worker, daemon=True).start()


# ---------- веб-панель со Стартом и Стопом ----------
PAGE = """<!doctype html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Бот-агенты</title><style>body{background:#0b0e11;color:#eaecef;font:14px -apple-system,Arial;margin:0;padding:12px;max-width:480px;margin:auto}
.c{background:#161a1e;border-radius:10px;padding:12px;margin-bottom:10px}button,input{font:inherit;border-radius:8px;border:1px solid #2b3139;background:#1e2329;color:#eaecef;padding:10px}
.g{background:#0ecb81;color:#000;border:0;font-weight:700}.r{background:#f6465d;color:#fff;border:0;font-weight:700}.m{color:#848e9c;font-size:12px}
.row{display:flex;justify-content:space-between;gap:8px;padding:4px 0}pre{white-space:pre-wrap;font-size:12px;margin:0}.bar{height:6px;background:#2b3139;border-radius:3px}.bar i{display:block;height:100%;background:#f0b90b;border-radius:3px}</style></head><body>
<div class="c"><b>Бот с ИИ-агентами</b> <span class="m">виртуальная торговля, реальные цены</span><br><br><input id="k" type="password" placeholder="Пароль" style="width:100%;box-sizing:border-box">
<div style="display:flex;gap:8px;margin-top:8px"><button class="g" style="flex:1" onclick="go('start')">▶ Старт</button><button class="r" style="flex:1" onclick="go('stop')">■ Стоп</button></div></div>
<div class="c" id="s">Введите пароль</div><div class="c"><b>Сравнение: помогает ли ИИ-фильтр</b><div id="t" class="m"></div></div>
<div class="c"><b>Позиции</b><div id="p" class="m">нет</div></div><div class="c"><b>Последние сделки</b> <span class="m">● настоящие, ○ теневые</span><div id="h" class="m">нет</div></div><div class="c"><b>Журнал</b><pre id="l"></pre></div>
<div class="m">Не является инвестиционной рекомендацией. Результат на бумаге не гарантирует прибыль в реальности.</div>
<script>const k=document.getElementById('k');k.value=localStorage.getItem('k')||'';
async function go(a){localStorage.setItem('k',k.value);await fetch('/'+a,{method:'POST',headers:{'X-Key':k.value}});load()}
const fs=(a)=>a.n?`${a.n} сделок · плюс ${a.win}% · средний ${a.avg_r>=0?'+':''}${a.avg_r}R · сумма ${a.total_r>=0?'+':''}${a.total_r}R`:'пока нет закрытых';
async function load(){const r=await fetch('/state',{headers:{'X-Key':k.value}});if(!r.ok){document.getElementById('s').textContent='Неверный пароль';return}
const d=await r.json(),u=d.tokens_in+d.tokens_out,p=d.equity-d.start_equity,fl=Object.values(d.filtered).reduce((x,y)=>x+y,0);
document.getElementById('s').innerHTML=`<div class="row"><span>Статус</span><b>${d.running?'🟢 Работает':'⚪ Остановлен'} · ${d.learn?'обучение':'строгий'}</b></div><div class="row"><span>Депозит (вирт.)</span><b>${d.equity.toFixed(2)} USDT (${p>=0?'+':''}${p.toFixed(2)})</b></div>
<div class="row"><span>Токены</span><b>${u.toLocaleString('ru')} / ${d.budget.toLocaleString('ru')}</b></div><div class="bar"><i style="width:${Math.min(100,u/d.budget*100)}%"></i></div>
<div class="m">Монет: ${d.watch} · проверок: ${d.scans} · вызовов ИИ за час: ${d.calls_hour}/${d.max_calls}${d.error?' · Ошибка: '+d.error:''}</div>`;
document.getElementById('t').innerHTML=`Сигналов от кода: ${d.signals} · отсеяно кодом: ${fl}<br>Одобрено ИИ: ${fs(d.stats.approved)}<br>Отклонено (теневые): ${fs(d.stats.rejected)}<br>Теневых сейчас в работе: ${d.shadow.length}<br>R: результат в долях риска (стоп = −1R, цель ≈ +${d.rr}R) с учётом комиссий.`;
document.getElementById('p').innerHTML=d.pos.map(x=>`${x.d>0?'ЛОНГ':'ШОРТ'} ${x.symbol} вход ${x.e.toPrecision(6)} стоп ${x.sl.toPrecision(6)} тейк ${x.tp.toPrecision(6)}`).join('<br>')||'нет';
document.getElementById('h').innerHTML=d.closed.slice(-10).reverse().map(x=>`${x.kind=='real'?'●':'○'} ${x.time} ${x.side} ${x.symbol} ${x.R>=0?'+':''}${x.R}R (${x.why})`).join('<br>')||'нет';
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
            ch = sum(1 for t in list(CALLS) if time.time() - t < 3600)
            return self.send(200, json.dumps(dict(S, budget=CFG["token_budget"], calls_hour=ch, max_calls=CFG["max_calls_hour"], stats=stats(), learn=LEARN, rr=CFG["rr"])))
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
