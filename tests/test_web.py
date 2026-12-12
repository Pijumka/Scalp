"""Local-only HTTP integration with a temporary password and a synthetic writer."""
import base64
from concurrent.futures import ThreadPoolExecutor
import gzip
from http.client import HTTPConnection
import json
import secrets
import time
from uuid import uuid4

from scalp_v011.health import Health
from scalp_v011.web import Dashboard
from .helpers import Research, signal, tick


class HTTP(Research):
    def setUp(self):
        super().setUp()
        password = secrets.token_hex(16)
        self.auth = 'Basic '+base64.b64encode(('admin:'+password).encode()).decode()
        self.health = Health(self.path)
        self.app = Dashboard(self.path,self.health,password,port=0)
        self.app.start()
        self.addCleanup(self.app.close)

    def call(self,path='status',post=False,**headers):
        conn = HTTPConnection('127.0.0.1',self.app.server.server_port,timeout=10)
        try:
            conn.request('POST' if post else 'GET',path if path.startswith('/') else '/api/v1/'+path,
                         headers={'Authorization':self.auth,**headers})
            r = conn.getresponse()
            raw = r.read()
            self.last_bytes=len(raw)
            if r.getheader('Content-Encoding')=='gzip':
                raw = gzip.decompress(raw)
            return r.status,r.headers,raw
        finally:
            conn.close()

    def test_auth_and_no_unapproved_controls(self):
        self.assertEqual(self.call(Authorization='')[0],401)
        self.assertEqual(self.call('health',Authorization='')[0],401)
        self.assertEqual(self.call('status',Host='invalid.example')[0],403)
        self.assertEqual(self.call('/api/state')[0],410)
        self.assertEqual(self.call('research/start',True)[0],403)
        self.assertEqual(self.call('research/paper',True)[0],403)
        self.assertEqual(self.call('research/pause',True,Origin=self.app.origin)[0],403)
        self.assertEqual(self.call('shadow/closed?limit=51')[0],400)
        self.assertEqual(self.call('shadow/closed?cursor=unknown')[0],400)
        with self.assertRaises(ValueError):
            Dashboard(self.path,self.health,'',port=0)
        with self.assertRaises(ValueError):
            Dashboard(self.path,self.health,'x',port=0,origin='http://invalid.example')

    def test_cache_pages_and_no_cross_series(self):
        for path in ['/','/app.js','/app.css']:
            code,h,_=self.call(path,**{'Accept-Encoding':'gzip'})
            self.assertEqual(code,200)
            self.assertEqual(h['Content-Encoding'],'gzip')
            self.assertEqual(h['X-Frame-Options'],'DENY')
            self.assertIn("default-src 'self'",h['Content-Security-Policy'])
            code,_,body=self.call(path,**{'If-None-Match':h['ETag'],'Accept-Encoding':'gzip'})
            self.assertEqual((code,body),(304,b''))
        signal(self.s)
        tick(self.s,3000)
        v=json.loads(self.call('shadow/open')[2])
        self.assertTrue(v['reset'])
        tick(self.s,6000,100.8)
        d=json.loads(self.call('shadow/open?since_rev='+str(v['rev']))[2])
        self.assertEqual(d['removed_ids'],[1])
        self.assertEqual(json.loads(self.call('legacy')[2])['items'],[])
        item=json.loads(self.call('trades/1')[2])
        self.assertEqual(item['position']['reason'],'TARGET')
        self.assertNotIn('closed',json.loads(self.call()[2]))
        for _ in range(30):
            code,h,body=self.call('statistics')
            if code!=202:
                break
            time.sleep(.02)
        self.assertEqual(code,200)
        self.assertEqual(json.loads(body)['clean']['n'],1)

    def test_same_origin_and_idempotent_commands(self):
        headers={'Origin':self.app.origin,'Idempotency-Key':str(uuid4()),
                 'X-Scalp-Token':self.call()[1]['X-Scalp-Token']}
        bad={**headers,'Origin':'https://different.example'}
        self.assertEqual(self.call('research/pause',True,**bad)[0],403)
        def command(kind):
            with ThreadPoolExecutor(max_workers=1) as pool:
                future=pool.submit(self.call,'research/'+kind,True,**headers)
                for _ in range(500):
                    if future.done():
                        return future.result()
                    self.app.process(self.s)
                    time.sleep(.002)
                self.fail('command timeout')
        signal(self.s)
        before=self.s.store.state()['applied']
        for _ in range(2):
            self.assertEqual(command('pause')[0],200)
        self.assertEqual(before+1,self.s.store.state()['applied'])
        self.assertFalse(self.rows('active'))
        self.assertEqual(command('start')[0],409)
        headers['Idempotency-Key']=str(uuid4())
        self.assertEqual(command('start')[0],200)
        self.assertTrue(self.s.store.state()['running'])
        self.assertFalse(self.rows('fills'))
