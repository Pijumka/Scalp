"""Local-only browser lab. See tests/link_f.sh for isolated TCP loss."""
from contextlib import closing
from pathlib import Path
import secrets
import statistics
import tempfile
import threading
import time

from playwright.sync_api import sync_playwright
from scalp_v011.health import Health
from scalp_v011.rules import SYMBOLS
from scalp_v011.runner import Session
from scalp_v011.storage import initialize
from scalp_v011.web import Dashboard
from .helpers import FakeClock, signal, tick
from .de_data import populate


def produce(path, health, ready, stop, times):
    clock = FakeClock()
    with closing(Session(path,clock,monitor=health)) as session:
        session.send('start')
        health.note('risk','OK')
        health.progress(session.store.state(),clock.stamp(),0)
        # Read fixture only. No replay claims for this database.
        populate(session.store.db,[dict(r=1)]*60,split=True)
        for symbol in SYMBOLS:
            signal(session,symbol)
        i = 1
        while not stop.is_set():
            t = time.monotonic()
            tick(session,i*3000,100+i%7*.01,symbols=SYMBOLS)
            times.append(round((time.monotonic()-t)*1000,3))
            health.progress(session.store.state(),clock.stamp(),0)
            assert session.store.db.execute('SELECT count(*) FROM active').fetchone()[0]==8
            ready.set()
            i += 1
            stop.wait(3)


def profile(browser, origin, password, n):
    pages, cold, errors, transfers = [], [], [], []
    for _ in range(n):
        page = browser.new_page(viewport=dict(width=390,height=844),is_mobile=True,
                                http_credentials=dict(username='admin',password=password))
        page.on('pageerror',lambda err:errors.append(str(err)))
        cdp = page.context.new_cdp_session(page)
        cdp.send('Network.enable')
        cdp.on('Network.loadingFinished',lambda ev:transfers.append(ev['encodedDataLength']))
        cdp.send('Network.emulateNetworkConditions', dict(offline=False,latency=400,
                 downloadThroughput=32000,uploadThroughput=8000))
        page.set_default_timeout(20000)
        pages.append((page,cdp))
    for page,_ in pages:
        page.goto(origin,wait_until='commit')
    for page,_ in pages:
        page.locator('#link.ok').wait_for()
        cold.append(round(page.evaluate("performance.now()")/1000,3))
        assert page.locator('#lite').get_attribute('aria-pressed')=='true'
    print('clients',n,'cold_status_s',cold,flush=True)
    for selector in ('[data-tab=trades]','[data-mode=closed]','[data-more]'):
        for page,_ in pages:
            page.locator(selector).click()
    for page,_ in pages:
        page.locator('#view .row').nth(39).wait_for()
        assert page.locator('#view .row').count()==40
    print('pages_ok',n,'encoded_bytes_total',sum(transfers),flush=True)
    start=time.monotonic()
    for page,cdp in pages:
        cdp.send('Network.emulateNetworkConditions',dict(offline=True,latency=0,downloadThroughput=0,uploadThroughput=0))
        page.locator('#refresh').click()
        page.locator('body.offline').wait_for()
        assert page.locator('#control').is_disabled()
    pages[0][0].wait_for_timeout(max(0,60000-(time.monotonic()-start)*1000))
    now=time.monotonic()
    for page,cdp in pages:
        cdp.send('Network.emulateNetworkConditions',dict(offline=False,latency=400,downloadThroughput=32000,uploadThroughput=8000))
    pages[0][0].locator('#refresh').click()
    for i,(page,_) in enumerate(pages):
        page.locator('body:not(.offline)').wait_for(timeout=130000)
        print('manual' if not i else 'auto','restored_s',round(time.monotonic()-now,3),flush=True)
        page.locator('#view .row').nth(19).wait_for()
        assert page.locator('#view .row').count()==20
    assert not errors,errors
    for page,_ in pages:
        page.close()


def main():
    with tempfile.TemporaryDirectory() as tmp,sync_playwright() as pw:
        path=Path(tmp)/'link.sqlite'
        initialize(path)
        health=Health(path)
        password=secrets.token_hex(18)
        times=[]
        ready,stop=threading.Event(),threading.Event()
        th=threading.Thread(target=produce,args=(path,health,ready,stop,times),daemon=True)
        th.start()
        assert ready.wait(8)
        try:
            with closing(Dashboard(path,health,password,port=0)) as app:
                app.start()
                browser=pw.chromium.launch(executable_path='/usr/bin/chromium',headless=True,
                                           args=['--no-sandbox','--disable-background-networking'])
                for n in (1,3):
                    ix=len(times)
                    profile(browser,app.origin,password,n)
                    assert th.is_alive()
                    print('books',len(times)-ix,'p95_ms',
                          statistics.quantiles(times[ix:],n=20,method='inclusive')[-1],
                          'max_ms',max(times[ix:]),flush=True)
                browser.close()
        finally:
            stop.set()
            th.join(5)


if __name__=='__main__':
    main()
