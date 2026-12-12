"""Optional headless smoke test. Playwright and Chromium only on the test stand."""
from contextlib import closing
from pathlib import Path
import secrets
import tempfile

from playwright.sync_api import sync_playwright
from scalp_v011.health import Health
from scalp_v011.runner import Session
from scalp_v011.storage import initialize
from scalp_v011.web import Dashboard
from .helpers import FakeClock, signal, tick, T
from .de_data import populate


def main():
    with tempfile.TemporaryDirectory() as tmp, sync_playwright() as pw:
        path=Path(tmp)/'panel.sqlite'
        initialize(path)
        clock=FakeClock()
        with closing(Session(path,clock)) as session:
            session.send('start')
            signal(session)
            tick(session,3000)
            tick(session,6000,100.8)
            populate(session.store.db,(dict(r=[-.7,1.3,1.1,-.9,.45,-1,.12][i%7],ts=T+i*50000,
                                           opened=T+i*50000-30000) for i in range(120)),start=2,split=True)
            health=Health(path)
            health.progress(session.store.state(),clock.stamp(),0)
            health.note('storage','OK')
            health.note('risk','OK')
            health.poll()
            password=secrets.token_hex(18)
            with closing(Dashboard(path,health,password,port=0)) as app:
                app.start()
                browser=pw.chromium.launch(executable_path='/usr/bin/chromium',headless=True,
                                           args=['--no-sandbox','--disable-background-networking'])
                for width,height in [(390,844),(360,780),(1366,900)]:
                    page=browser.new_page(viewport=dict(width=width,height=height),
                                          is_mobile=width<500,has_touch=width<500,
                                          http_credentials=dict(username='admin',password=password))
                    errors=[]
                    page.on('pageerror',lambda e: errors.append(str(e)))
                    page.goto(app.origin)
                    page.set_default_timeout(8000)
                    page.locator('[data-graph]').wait_for(timeout=7000)
                    page.locator('[data-graph]').click()
                    page.locator('.plot').wait_for(timeout=7000)
                    page.screenshot(path='/tmp/de-home-'+str(width)+'.png')
                    for tab in ('trades','signals','stats','health','legacy'):
                        page.locator('[data-tab='+tab+']').click()
                        if tab=='trades':
                            page.locator('[data-mode=closed]').click()
                            page.locator('[data-more]').click()
                            page.locator('#view .row').nth(39).wait_for()
                        if tab=='signals':
                            page.locator('#symbol').select_option('BTCUSDT')
                            page.locator('[data-signal="1"]').click()
                            page.locator('#body h3').wait_for()
                            page.locator('#close').click()
                        page.locator('#view .panel').first.wait_for(timeout=8000)
                        assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth'),tab
                    assert not errors,errors
                    print('viewport',width,'OK')
                    page.close()
                browser.close()


if __name__=='__main__':
    main()
