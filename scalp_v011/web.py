"""Loopback HTTP behind HTTPS termination. All mutations run on the writer."""
import base64
from concurrent.futures import Future, TimeoutError
import gzip
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from queue import Empty, Full, Queue
import secrets
import sqlite3
import threading
import time
from urllib.parse import parse_qsl, urlsplit
from uuid import UUID

from .api import API
from .execution import clock_ok
from .storage import sha

ASSETS = {'/': ('index.html','text/html'), '/app.css': ('app.css','text/css'),
          '/app.js': ('app.js','application/javascript')}


class Dashboard:
    def __init__(self,path,health,password,port=8080,origin=None):
        if not password:
            raise ValueError('SCALP_PASSWORD is required for --web')
        if origin:
            url = urlsplit(origin)
            if (url.scheme!='https' or not url.hostname or url.username or
                    origin != 'https://'+url.netloc):
                raise ValueError('SCALP_ORIGIN must be the exact HTTPS origin without a path')
        port = int(port)
        if not 0 <= port <= 65535:
            raise ValueError('invalid port')
        self.password = b'Basic '+base64.b64encode(('admin:'+password).encode())
        self.token = secrets.token_urlsafe(32)
        self.api = API(path,health)
        self.health = health
        self.commands = Queue(maxsize=8)
        self.readers = threading.BoundedSemaphore(2)
        self.server = Server(('127.0.0.1',port), Handler)
        self.origin = origin or 'http://127.0.0.1:'+str(self.server.server_port)
        self.host = urlsplit(self.origin).netloc
        self.server.app = self

    def start(self):
        self.health.note('http','OK')
        threading.Thread(target=self.server.serve_forever,daemon=True,name='dashboard').start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.api.close()

    def process(self, session):
        try:
            kind, uid, future = self.commands.get_nowait()
        except Empty:
            return
        if not future.set_running_or_notify_cancel():
            return
        try:
            row = session.store.db.execute('SELECT seq,kind FROM events WHERE uid=?',
                                           (uid,)).fetchone()
            if row:
                if row['kind'] != kind:
                    future.set_result((409,dict(error='COMMAND_CONFLICT')))
                    return
                seq = row['seq']
            else:
                if kind=='start' and (not clock_ok(session.clock.stamp()) or self.health.blocked()):
                    future.set_result((409,dict(error='NOT_READY')))
                    return
                seq = session.send(kind,uid=uid)
                if seq is None:
                    future.set_result((409,dict(error='NOT_READY')))
                    return
            future.set_result((200,dict(rev=seq,enabled=bool(session.store.state()['running']))))
        except BaseException:
            future.set_result((503,dict(error='WRITER_UNAVAILABLE')))
            raise


class Server(ThreadingHTTPServer):
    daemon_threads = True
    def __init__(self,*args):
        self.slots = threading.BoundedSemaphore(8)
        super().__init__(*args)

    def process_request(self,request,address):
        if not self.slots.acquire(False):
            self.shutdown_request(request)
            return
        request.settimeout(8)
        try:
            super().process_request(request,address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self,request,address):
        try:
            super().process_request_thread(request,address)
        finally:
            self.slots.release()


class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args):
        pass

    @property
    def app(self):
        return self.server.app

    def reply(self,status,data,mime='application/json'):
        raw = data if isinstance(data,bytes) else json.dumps(
            data,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()
        compress = len(raw)>512 and 'gzip' in self.headers.get('Accept-Encoding','')
        if compress:
            raw = gzip.compress(raw,compresslevel=3,mtime=0)
        etag = '"'+sha(raw)+'"'
        if status==200 and self.command=='GET' and etag==self.headers.get('If-None-Match'):
            status,raw = 304,b''
        self.send_response(status)
        self.send_header('Content-Type',mime+'; charset=utf-8')
        self.send_header('Cache-Control','private, no-store')
        self.send_header('Vary','Accept-Encoding, Authorization')
        self.send_header('Content-Security-Policy',
                         "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
        self.send_header('X-Content-Type-Options','nosniff')
        self.send_header('Referrer-Policy','no-referrer')
        self.send_header('X-Frame-Options','DENY')
        if status==401:
            self.send_header('WWW-Authenticate','Basic realm="Scalp Research", charset="UTF-8"')
        if status in (200,304) and self.command=='GET':
            self.send_header('ETag',etag)
            if self.path=='/api/v1/status':
                self.send_header('X-Scalp-Token', self.app.token)
        if status in (202,503):
            self.send_header('Retry-After','2')
        if compress and status!=304:
            self.send_header('Content-Encoding','gzip')
        if status!=304:
            self.send_header('Content-Length',str(len(raw)))
        self.end_headers()
        if raw:
            self.wfile.write(raw)
        self.app.health.http(status,time.monotonic()-self.begin)

    def authorized(self):
        self.begin = time.monotonic()
        if self.headers.get('Host','').lower()!=self.app.host.lower():
            self.reply(403,dict(error='HOST'))
            return False
        if not hmac.compare_digest(self.app.password,self.headers.get('Authorization','').encode()):
            self.reply(401,dict(error='AUTH'))
            return False
        return True

    def do_GET(self):
        if not self.authorized():
            return
        route = urlsplit(self.path)
        if route.path in ASSETS:
            name,mime = ASSETS[route.path]
            return self.reply(200,(Path(__file__).parent/'static'/name).read_bytes(),mime)
        if not route.path.startswith('/api/v1/'):
            return self.reply(410 if route.path=='/api/state' else 404,{})
        if not self.app.readers.acquire(False):
            return self.reply(503,dict(error='WAIT'))
        try:
            params = dict(parse_qsl(route.query,max_num_fields=16))
            data = self.app.api.get(route.path[8:],params)
        except KeyError:
            return self.reply(404,dict(error='NOT_FOUND'))
        except (ValueError,TypeError,OverflowError):
            return self.reply(400,dict(error='INVALID_REQUEST'))
        except sqlite3.Error:
            return self.reply(503,dict(error='STORAGE_UNAVAILABLE'))
        finally:
            self.app.readers.release()
        self.reply(503 if data.get('unavailable') else 202 if data.get('computing') else 200,data)

    def do_POST(self):
        if not self.authorized():
            return
        if (self.path not in ('/api/v1/research/start','/api/v1/research/pause')
                or self.headers.get('Origin') != self.app.origin
                or self.headers.get('Content-Length','0')!='0'
                or 'Transfer-Encoding' in self.headers
                or not hmac.compare_digest(self.headers.get('X-Scalp-Token','').encode(),
                                           self.app.token.encode())):
            return self.reply(403,dict(error='FORBIDDEN'))
        try:
            uid = 'web:'+UUID(self.headers.get('Idempotency-Key','')).hex
        except ValueError:
            return self.reply(400,dict(error='COMMAND_ID'))
        future = Future()
        try:
            self.app.commands.put_nowait((self.path.split('/')[-1],uid,future))
            code, result = future.result(timeout=5)
        except (TimeoutError,Full):
            future.cancel()
            return self.reply(503,dict(error='RECHECK_STATUS'))
        self.reply(code,result)
