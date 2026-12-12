'use strict';
const $ = id => document.getElementById(id);
const esc = v => String(v ?? '—').replace(/[&<>"']/g, c =>
  ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const num = (v, d=2) => Number.isFinite(v) ? v.toFixed(d).replace('.',',') : '—';
const pct = v => v == null ? '—' : num(v*100,1)+'%';
const signed = (v, d=2) => (v>0?'+':'')+num(v,d);
const tone = v => v>0?'pos':v<0?'neg':'';
const price = v => Number.isFinite(v) ? Number(v.toPrecision(9)).toString() : '—';
const date = v => v ? new Date(v).toISOString().slice(0,19).replace('T',' ')+' UTC' : '—';
const sec = ms => ms==null ? '—' : ms<60000 ? num(ms/1000,1)+' с' :
  (ms>=3600000?Math.floor(ms/3600000)+' ч ':'')+Math.floor(ms/60000)%60+' мин';
const mb = bytes => bytes==null?'—':num(bytes/1048576,1)+' МиБ';
const titles = {home:'Обзор',trades:'Теневые сделки',signals:'Сигналы',stats:'Анализ',health:'Система',legacy:'Legacy v0.1'};
const components = {clock:'Часы биржи',storage:'Запись SQLite',quotes:'Котировки',funding:'Funding',
  scanner:'Сканер',risk:'Риск-контроль',statistics:'Статистика',disk:'Накопитель',process:'Ресурсы',
  http:'Панель',backup:'Резервная копия',execution:'Обработка событий',watchdog:'Watchdog',incidents:'Журнал инцидентов'};
const codes = {clean:'Чистая',excluded:'Исключена',unknown:'Неопределённая',OPEN:'Открыта',
  WAIT_QUOTE:'Ждём цену',REJECTED:'Отказ',EXPIRED:'Истёк',CANCELLED:'Отменён',CLOSED_OBSERVED:'Закрыта',
  CLOSED_UNCERTAIN:'Неопределённая',STOP:'Стоп',TARGET:'Цель',TIMEOUT:'По времени',
  FROZEN_VALIDATION:'Допуск PAPER заморожен',FIRST_CAUSAL_QUOTE:'Первая допустимая котировка',
  SPREAD_LIMIT:'Превышен спред',PRICE_DRIFT:'Отклонение цены',FUNDING_NEAR:'Близко funding',
  NO_CAUSAL_QUOTE:'Нет допустимой цены',FUNDING_STALE:'Устарел funding',SHADOW_OCCUPIED:'Уже открыта',
  PRE_SIGNAL_QUOTE:'Цена до сигнала',REQUEST_BEFORE_READY:'Запрос до готовности',STALE_QUOTE:'Старая цена',
  DATA_GAP:'Разрыв данных',SLOW_SAMPLE:'Редкие наблюдения',PAUSED:'Пауза',OK:'В норме',
  BLOCKED:'Блокировка',DEGRADED:'Проблема',STARTING:'Запуск',RECOVERING:'Восстановление',UNKNOWN:'Не проверено'};
const label = key => Object.hasOwn(codes,key)?codes[key]:key;
const reason = xs => (xs||[]).map(label).join(' · ');
const card = (name,val,hint='',style='') =>
  '<div class="card"><small>'+esc(name)+'</small><strong class="'+style+'">'+esc(val)+'</strong><div class="small">'+esc(hint)+'</div></div>';
const line = (k,v,c='') => '<div class="line"><span>'+esc(k)+'</span><b class="'+c+'">'+esc(v)+'</b></div>';
const lines = obj => Object.entries(obj).map(([k,v])=>line(k,v)).join('');
const empty = text => '<div class="empty">'+esc(text)+'</div>';
const panel = (name,body,aside='') => '<section class="panel"><div class="split"><h2>'+esc(name)+'</h2>'+aside+'</div>'+body+'</section>';
const pf = m => m.pf_status==='FINITE'?num(m.pf):({ALL_FLAT:'Все нули',NO_LOSSES:'Нет убытков',NO_DATA:'Нет данных'}[m.pf_status]||'—');
const refusalOptions=['FUNDING_STALE','FUNDING_NEAR','PRICE_DRIFT','SPREAD_LIMIT','SHADOW_OCCUPIED','NO_CAUSAL_QUOTE','SIGNAL_EXPIRED','PAUSED','SOURCE_RECOVERING','HEALTH_HALT'];
for(const code of refusalOptions)$('rejection').add(new Option(label(code),code));
const filterNames = ['strategy','symbol','iv','side','regime','quality','reason','period','rejection'];
for (const sym of ['BTC','ETH','SOL','BNB','XRP','ADA','LINK','DOGE']) $('symbol').add(new Option(sym,sym+'USDT'));
let tab='home', mode='', lite=localStorage.getItem('lite')!=='0', statusData, token;
let timer, controller, loading=false, delay=0, openRev=-1, stats, reasons, revision, items=[], cursor, series, from;
let opened = new Map(), pendingCommand, showGraph=false;
const cache = new Map();
async function request(path,signal) {
  const saved=cache.get(path);
  const headers=saved?{'If-None-Match':saved.tag}:{};
  const r=await fetch('/api/v1/'+path,{headers,signal,cache:'no-store'});
  if(path==='status') token=r.headers.get('X-Scalp-Token')||token;
  if(r.status===304 && saved) return saved.data;
  if(!r.ok) throw Error('HTTP '+r.status);
  const data=await r.json();
  if(r.status===200) {
    if(cache.size>=20) cache.delete(cache.keys().next().value);
    cache.set(path,{data,tag:r.headers.get('ETag')});
  }
  return data;
}
function chart(points) {
  if(!points.length) return empty('Чистых наблюдений для графика пока нет');
  const vals=points.map(p=>p[1]), lo=Math.min(...vals), hi=Math.max(...vals), last=vals.at(-1);
  const maxX=points.at(-1)[0]||1, y=v=>14+124*(hi-v)/(hi-lo||1);
  const path=points.map(([i,v],n)=>(n?'L':'M')+(i/maxX*398+6).toFixed(2)+' '+y(v).toFixed(2)).join(' ');
  const color=last<0?'#ff8790':'#44dfbd';
  return '<div class="tagline"><span>Макс. '+signed(hi)+' R</span><span>Мин. '+signed(lo)+' R</span></div>'+
    '<svg class="plot" viewBox="0 0 410 154" role="img" aria-label="Накопленный R по порядку закрытия теневых сделок">'+
    '<defs><linearGradient id="wash" x1="0" x2="0" y1="0" y2="1"><stop stop-color="'+color+'" stop-opacity=".22"/><stop offset="1" stop-color="'+color+'" stop-opacity=".01"/></linearGradient></defs>'+
    [14,45,76,107,138].map(v=>'<path d="M6 '+v+'H404" stroke="#293644"/>').join('')+
    '<path d="M6 '+y(0)+'H404" stroke="#77889b" stroke-dasharray="4 5"/>'+
    '<path d="'+path+' L404 138 L6 138Z" fill="url(#wash)"/>'+
    '<path d="'+path+'" stroke="'+color+'" stroke-width="2.4" fill="none" stroke-linejoin="round"/>'+
    '<circle cx="404" cy="'+y(last)+'" r="4" fill="'+color+'"/></svg>'+
    '<div class="tagline"><span>0</span><span>По порядку закрытия</span><span>'+maxX+'</span></div>';
}
function headline(m) {
  return '<div class="cards">'+card('Суммарный R',signed(m.sum_r)+' R','Только SHADOW',tone(m.sum_r))+
    card('Ожидание',signed(m.mean_r,3)+' R','На сделку',tone(m.mean_r))+
    card('Win Rate',pct(m.win_rate),m.wins+' из '+m.n)+card('Profit Factor',pf(m),'По чистому R')+'</div>';
}
function plot(s) {
  const button = lite && !showGraph ? '<button data-graph>Загрузить график</button>' : '';
  return panel('Накопленный R',button || chart(s.curve||[]),'<small>SHADOW · без капитала PAPER</small>');
}
function groupList(s) {
  return Object.entries(s.groups).map(([k,v])=>{
    const name=s.group==='side'?(k==='1'?'LONG':'SHORT'):k;
    return '<details><summary>'+esc(name)+' · '+v.n+' · <span class="'+tone(v.sum_r)+'">'+signed(v.sum_r)+' R</span></summary>'+
      measureLines(v)+line('Закрыто всего',v.total_closed)+line('Неопределённых',v.unknown_count)+'</details>';
  }).join('')||empty('Нет сделок в выбранном срезе');
}
function measureLines(m) {
  return lines({'Win Rate':pct(m.win_rate),'Profit Factor':pf(m),'Победы / убытки / нули':[m.wins,m.losses,m.flat].join(' / '),
    'Средний R':signed(m.mean_r,3),'Медиана R':signed(m.median_r,3),'Средняя прибыль':signed(m.mean_win,3),
    'Средний убыток':signed(m.mean_loss,3),'Комиссии, сумма / среднее':num(m.fee.total,4)+' / '+num(m.fee.mean,4),
    'Funding, сумма / среднее':signed(m.funding.total,4)+' / '+signed(m.funding.mean,4),
    'Срок, средний / медиана':sec(m.duration.mean)+' / '+sec(m.duration.median),
    ['MFE, среднее / медиана · '+m.mfe.n]:num(m.mfe.mean,3)+' / '+num(m.mfe.median,3),
    ['MAE, среднее / медиана · '+m.mae.n]:num(m.mae.mean,3)+' / '+num(m.mae.median,3),
    'Эпизоды 15m':m.episodes,'Среднее R по эпизодам':signed(m.episode_mean,3),
    'Крупнейший эпизод':pct(m.max_episode_share),'Дней UTC':m.days,
    'Пересекались':m.overlapping+' · '+pct(m.overlap_share)})+
    Object.entries(m.exits).map(([k,v])=>line(label(k),v)).join('');
}
function analysis(s) {
  const m=s[s.scope];
  const compare=['clean','known','excluded','window'].map((k,i)=>line(
    ['Чистые','Все известные','Исключённые','Окно чистых'][i],s[k].n+' · '+signed(s[k].mean_r,3)+' R')).join('');
  return headline(m)+plot(s)+'<div class="grid">'+panel('Выбранная выборка',measureLines(m))+
    '<div>'+panel('Качество · '+s.total,compare+line('Неопределённые',s.unknown.n)+
    line('Доля вне чистой',pct(s.excluded_share))+line('Δ средних, известные − чистые',signed(s.known_minus_clean,3))+
    (s.unknown.n?'<details><summary>Неполные наблюдения</summary>'+line('Эпизодов',s.unknown.episodes)+
    line('Средний срок',sec(s.unknown.mean_duration))+line('Наблюдаемые комиссии',num(s.unknown.fee_observed,4))+
    lines(s.unknown.exits)+'</details>':'')+lines(s.quality_reasons)+(s.window_cut_episode?'<p class="warn">Граница окна делит эпизод</p>':'')+
    '<p class="small">Число · средний R. Причины могут пересекаться. Эпизоды не гарантируют независимости.</p>')+
    panel('Группы',groupList(s))+'</div></div><p class="small">Комиссии и funding в USDT для нормированных теневых проб. Окно 120 применяется после отбора отдельно в каждой группе.</p>';
}
function rows(data,kind) {
  return data.map((x,i)=>{
    const sig=kind==='signals', legacy=kind==='legacy', active=kind==='open';
    if(kind==='slots') return line(x.symbol+' '+x.iv,date(x.ts)+' · '+x.status);
    const dir=x.side===1?'LONG':x.side===-1?'SHORT':'—';
    const caption=x.grp||[x.strategy,x.iv,x.regime].filter(Boolean).join(' · ');
    const title=sig?label(x.stage):signed(x.r,3)+' R';
    const subtitle=sig?reason(x.reasons):active?sec(Date.now()-x.ts)+' назад':
      legacy?label(x.reason):label(x.reason)+' · '+label(x.quality);
    const attr=legacy?'data-archive="'+i+'"':'data-signal="'+(x.signal||x.id)+'"';
    return '<button class="row" '+attr+'><div class="left"><b>'+esc(x.symbol)+'</b> <span class="badge '+(x.side===1?'pos':'neg')+'">'+dir+'</span><small>'+esc(caption)+'</small><small>'+date(x.opened||x.ts)+'</small></div>'+
      '<div class="middle">'+(sig?'#'+x.id:price(x.entry)+' → '+price(active?x.mark:x.exit))+'</div>'+
      '<div class="right"><span class="'+tone(x.r)+'">'+esc(title)+'</span><small>'+esc(subtitle)+'</small></div></button>';
  }).join('')||empty(kind==='open'?'Нет открытых теневых сделок':'Нет записей');
}
function renderHome() {
  const s=statusData;
  const summary=panel('Наблюдения',line('Открыто',s.opened)+line('Ждут цены',s.waiting)+line('Закрыто',s.closed_rev)+
    line('Котировки',label(s.states.quotes))+line('Хранилище',label(s.states.storage)));
  $('view').innerHTML=(stats?headline(stats.clean):'')+'<div class="grid">'+
    (stats?plot(stats):panel('Накопленный R',empty('Идёт расчёт…')))+summary+'</div>'+
    panel('Открытые тени',rows([...opened.values()],'open'),'<button data-go="trades">Все сделки</button>')+
    (stats?panel('Стратегии · чистые результаты',groupList(stats)):'');
}
function showHealth(h) {
  const x=h.resources;
  const tag=v=>v==='OK'?'pos':v==='BLOCKED'?'neg':'warn';
  const parts=Object.entries(h.components).map(([k,v])=>'<details><summary><span class="'+tag(v.state)+'">●</span> '+
    esc(components[k]||k)+' · '+esc(label(v.state))+'</summary>'+line('Причина',v.code||'—')+
    line('В состоянии',sec(v.since_ms))+line('Последний успех',sec(v.success_age_ms))+
    line('Ошибок подряд',v.errors)+'</details>').join('');
  const quotes=Object.entries(h.quotes).map(([k,v])=>line(k,sec(v?.[0])+' / '+sec(h.funding[k]?.[0]),
    !v||v[0]>10000?'neg':'')).join('');
  return '<div class="cards">'+card('Работа',sec(h.uptime_s*1000))+card('CPU',num(x.cpu_pct,1)+'%','Одно ядро')+
    card('RAM',mb(x.rss_bytes),'RSS')+card('SQLite',mb(x.db_bytes),'WAL '+mb(x.wal_bytes))+'</div>'+
    '<div class="grid">'+panel('Компоненты',parts)+'<div>'+panel('Возраст данных',quotes,'<small>Цена / funding</small>')+
    panel('Ресурсы',line('Свободно',mb(x.free_bytes))+line('Повтор REST через',h.retry_after+' с')+line('Ревизия',h.revision))+
    '</div></div>'+panel('Инциденты и восстановление',h.incidents.slice().reverse().map(([t,k,s,c])=>line(date(t*1000),[components[k]||k,label(s),c].join(' '))).join('') || empty('Нет записей'))+
    panel('Переходы с запуска',h.changes.slice().reverse().map(([t,k,s,c])=>line(date(t*1000),[components[k]||k,label(s),c].join(' '))).join(''));
}
function showList() {
  let html='';
  if(reasons && tab==='signals' && mode==='signals'){
    html=panel('Разбор решений',line('Сигналы / эпизоды',reasons.signals+' / '+reasons.episodes)+
      Object.entries(reasons.reasons).map(([k,o])=>'<details><summary>'+esc(k)+'</summary>'+
        Object.entries(o).map(([r,n])=>line(label(r),n)).join('')+'</details>').join(''));
  }
  $('view').innerHTML=html+panel(tab==='legacy'?'Архив · '+mode.toUpperCase():
    mode==='signals'?'Кандидаты':mode==='slots'?'Пропущенные сканы':'Закрытые SHADOW',
    rows(items,tab==='legacy'?'legacy':mode)+(cursor?'<button data-more>Ещё 20</button>':''));
}
function showDetail(x) {
  const p=x.position, scan=x.scan, sig=x.signal;
  let html=line('Стратегия',[sig.strategy,sig.regime,scan.iv].join(' · '))+line('Свеча',date(scan.bar))+
    line('Эпизод',sig.episode)+line('Серия',x.series.id.slice(0,12));
  if(p?.entry) {
    const current=p.pnl===undefined ? opened.get(sig.id)?.pnl : p.pnl;
    html+=lines({'Вход':price(p.entry),'Открытие':date(p.opened),'Стоп / цель':price(p.stop)+' / '+price(p.target),
      'Количество':price(p.qty),'Риск R₀':num(p.r0,4),'Срок до':date(p.deadline),'Текущая оценка':price(p.mark),
      'Выход':price(p.exit),'Закрытие':date(p.closed),'Причина':label(p.reason),
      'Длительность':sec(p.duration_ms??p.last_ms-p.opened),'Валовой PNL':signed(p.gross,4),
      'Комиссия':num(p.fee??p.entry_fee,5),'Проскальзывание в ценах':num(p.slippage,5),
      'Funding':p.flags.includes('FUNDING_UNKNOWN')?'Неизвестен':signed(p.funding,5),'Чистый PNL':signed(current,4),
      'Итог R':signed(p.r,4),'MFE · R / USDT':num(p.mfe,3)+' / '+num(p.mfe_usdt,4),
      'Время MFE':date(p.mfe_ms),'MAE · R / USDT':num(p.mae,3)+' / '+num(p.mae_usdt,4),
      'Время MAE':date(p.mae_ms),'Снимки / макс. разрыв':p.samples+' / '+sec(p.max_gap_ms),
      'Последняя цена':date(p.last_ts),'Качество':reason(p.flags)||'REST_SAMPLED'})+
      '<p class="small">Экстремумы по REST-снимкам. Между ними возможны пропуски.</p>';
  }
  html+='<h3>Решения</h3>'+x.decisions.map(d=>line(d.cohort+' · '+label(d.stage),reason(d.reasons))).join('');
  html+='<details><summary>Признаки и время</summary>'+lines(scan.features)+line('EMA20 · 1h',price(scan.hour.fast))+
    line('EMA50 · 1h',price(scan.hour.slow))+'</details><details><summary>Полная запись</summary><pre>'+esc(JSON.stringify(x,null,2))+'</pre></details>';
  $('detailTitle').textContent=scan.symbol+' · '+(sig.side===1?'LONG':'SHORT')+' #'+sig.id;
  $('body').innerHTML=html;
}
function filters() {
  const p=new URLSearchParams();
  if(tab==='home'||tab==='legacy'||mode==='slots'||mode==='open') return p;
  for(const id of filterNames) {
    if(!$(id).hidden && $(id).value && id!=='period') p.set(id,$(id).value);
  }
  if(from)p.set('from',from);
  return p;
}
function updateBar(s) {
  $('link').textContent='На связи'; $('link').className='ok';
  document.body.classList.remove('offline');
  $('running').textContent=s.enabled?(s.ready?'Сбор активен':'Сбор · проверка данных'):'Пауза входов';
  $('running').className='status '+(s.ready?'ok':'warn');
  $('series').textContent=tab==='legacy'?'АРХИВ · ТОЛЬКО ЧТЕНИЕ':'SHADOW · '+s.series.slice(0,8).toUpperCase();
  $('control').textContent=s.enabled?'Пауза':'Запустить';
  $('control').disabled=!token||!!pendingCommand||!s.alive;
  $('control').className=s.enabled?'pause':'';
  $('stamp').textContent=date(Date.now()).slice(11);
  const problems=Object.entries(s.states).filter(([,v])=>['BLOCKED','RECOVERING','DEGRADED'].includes(v));
  $('warning').hidden=!problems.length && !s.pending;
  $('warning').textContent=(s.pending?'Ожидает подтверждения запись. ':'')+
    problems.map(([k,v])=>(components[k]||k)+' · '+label(v)).join(' / ');
}
function reset() {
  controller?.abort();
  clearTimeout(timer);
  revision=undefined; stats=null; reasons=null; cursor=null; items=[]; opened.clear(); openRev=-1;
  $('new').replaceChildren();
  $('view').innerHTML=empty('Загрузка…');
  from=$('period').value ? Date.now()-Number($('period').value)*86400000 : null;
}
function select(next,section) {
  reset();
  tab=next;
  const segments={trades:{open:'Открытые',closed:'Закрытые'},signals:{signals:'Решения',slots:'Пропуски'},legacy:{shadow:'Shadow',paper:'PAPER'}}[tab]||{};
  mode=section||Object.keys(segments)[0]||'';
  $('title').textContent=titles[tab];
  $('segment').innerHTML=Object.entries(segments).map(([k,v])=>'<button data-mode="'+k+'" class="'+(k===mode?'active':'')+'">'+v+'</button>').join('');
  for(const b of document.querySelectorAll('nav button')) b.classList.toggle('active',b.dataset.tab===tab);
  $('filters').hidden=!(tab==='stats'||mode==='closed'||mode==='signals');
  $('quality').hidden=$('reason').hidden=mode!=='closed';
  $('rejection').hidden=mode!=='signals';
  $('scopeBar').hidden=tab!=='stats';
  $('control').hidden=tab==='legacy';
  window.scrollTo(0,0);
  refresh(true);
}
function schedule(ms) {
  clearTimeout(timer);
  if(!document.hidden) timer=setTimeout(()=>refresh(),ms);
}
async function refresh(force=false,more=false) {
  if(document.hidden || (loading&&!force))return;
  clearTimeout(timer);controller?.abort();
  const local=new AbortController(), {signal}=local;
  controller=local; loading=true;
  const timeout=setTimeout(()=>local.abort(),20000);
  let again=false;
  try {
    const s=await request('status',signal);
    if(series&&series!==s.series){cache.clear();series=s.series;select(tab,mode);return;}
    series=s.series;statusData=s;updateBar(s);
    if(tab==='home'||mode==='open'){
      const d=await request('shadow/open?since_rev='+openRev,signal);
      if(d.reset)opened.clear();
      for(const row of d.changed)opened.set(row.id,row);
      for(const id of d.removed_ids)opened.delete(id);
      openRev=d.rev;
      if(mode==='open')$('view').innerHTML=panel('Активные позиции',rows([...opened.values()],'open'));
    }
    if(tab==='home'||tab==='stats') {
      if(!stats||stats.revision!==s.closed_rev||force||((showGraph||!lite)&&stats[stats.scope].n&&!stats.curve.length)){
        const p=filters();
        if(tab==='stats'){p.set('group',$('group').value);p.set('scope',$('scope').value);}
        if(lite&&!showGraph)p.set('chart','0');
        const res=await request('statistics?'+p,signal);
        if(res.computing)again=true;
        else stats=res;
      }
      if(tab==='home')renderHome();
      else if(stats)$('view').innerHTML=analysis(stats);
      if(again)$('new').textContent='Идёт пересчёт…';
      else $('new').replaceChildren();
    } else if(tab==='health') {
      const shown=[...document.querySelectorAll('#view details')].map(x=>x.open);
      $('view').innerHTML=showHealth(await request('health',signal));
      document.querySelectorAll('#view details').forEach((el,i)=>el.open=!!shown[i]);
    } else if(mode!=='open') {
      const latest=tab==='legacy'?0:mode==='closed'?s.closed_rev:mode==='slots'?s.rev:s.decision_rev;
      if(mode==='signals' && (!reasons||reasons.revision!==latest)){
        const res=await request('reasons?'+filters(),signal);
        if(res.computing)again=true;
        else reasons=res;
      }
      if(revision===undefined||more){
        const p=filters();
        if(more && cursor)p.set('cursor',cursor);
        if(tab==='legacy')p.set('cohort',mode);
        const resource=tab==='legacy'?'legacy':mode==='closed'?'shadow/closed':mode;
        const page=await request(resource+'?'+p,signal);
        items=more?items.concat(page.items):page.items;
        cursor=page.cursor;
        if(!more)revision=latest;
      }
      if(revision!==latest)$('new').innerHTML='<button data-reload>Есть изменения · обновить список</button>';
      showList();
    }
    delay=0;
  } catch(e) {
    if(controller!==local||document.hidden)return;
    $('link').textContent='Нет связи';$('link').className='bad';
    document.body.classList.add('offline');
    $('control').disabled=true;$('warning').hidden=false;
    $('warning').textContent='Данные могут быть устаревшими. '+e.message;
    delay=Math.min(120000,delay?delay*2:10000);
  } finally {
    clearTimeout(timeout);
    if(controller===local) {
      loading=false;
      schedule(delay||(again?2000:lite?30000:mode==='open'?10000:15000));
    }
  }
}
$('refresh').onclick=()=>{if(['closed','signals','slots'].includes(mode))reset();refresh(true);};
$('lite').setAttribute('aria-pressed',String(lite));
$('lite').onclick=()=>{
  lite=!lite;showGraph=false;localStorage.setItem('lite',lite?'1':'0');
  $('lite').setAttribute('aria-pressed',String(lite));refresh(true);
};
$('control').onclick=async()=>{
  if(pendingCommand)return;
  const action=statusData.enabled?'pause':'start';
  pendingCommand=crypto.randomUUID();
  $('control').disabled=true;
  let error;
  try {
    const resp=await fetch('/api/v1/research/'+action,{method:'POST',
      headers:{'X-Scalp-Token':token,'Idempotency-Key':pendingCommand},signal:AbortSignal.timeout(15000)});
    if(!resp.ok)error='Команда не подтверждена · HTTP '+resp.status;
  }catch{error='Нет подтверждения команды. Сверьте состояние.';}
  finally{pendingCommand=null;await refresh(true);}
  if(error){$('warning').hidden=false;$('warning').textContent=error;}
};
$('close').onclick=()=>$('detail').close();
let detailRequest;
document.addEventListener('click',async e=>{
  const btn=e.target.closest('button');
  if(!btn)return;
  const a=btn.dataset;
  if(a.tab)select(a.tab);
  if(a.mode)select(tab,a.mode);
  if(a.go)select(a.go);
  if('graph' in a){showGraph=true;stats=null;refresh(true);}
  if('reload' in a)select(tab,mode);
  if('more' in a && !loading)refresh(true,true);
  if('archive' in a){
    const row=items[Number(a.archive)];
    $('detailTitle').textContent='Legacy · '+row.cohort+' #'+row.id;
    $('body').innerHTML=lines(row)+'<p class="small">Показатели v0.1 хранятся отдельно. MFE и MAE не записывались.</p>';
    $('detail').showModal();
    try {
      const record=await request('legacy/'+row.id);
      if($('detail').open && $('detailTitle').textContent==='Legacy · '+row.cohort+' #'+row.id)
        $('body').insertAdjacentHTML('beforeend','<details><summary>Исходная запись</summary><pre>'+esc(JSON.stringify(record.trade,null,2))+'</pre></details>');
    } catch { $('body').insertAdjacentText('beforeend','Не удалось получить исходную запись'); }
  }
  if(a.signal){
    detailRequest?.abort();
    detailRequest=new AbortController();
    $('detailTitle').textContent='Сигнал #'+a.signal;
    $('body').textContent='Загрузка…';$('detail').showModal();
    try{showDetail(await request('signals/'+a.signal,detailRequest.signal));}
    catch{$('body').textContent='Не удалось загрузить запись';}
  }
});
for(const k of [...filterNames,'group','scope'])$(k).onchange=()=>{reset();refresh(true);};
document.addEventListener('visibilitychange',()=>{
  if(document.hidden){clearTimeout(timer);controller?.abort();detailRequest?.abort();}
  else refresh(true);
});
select('home');
