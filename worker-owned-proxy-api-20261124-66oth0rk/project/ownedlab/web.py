"""Loopback-only controls for real per-worker SOCKS5 -> Baidu tests."""
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import secrets
import threading
import time
from urllib.parse import urlsplit

from .proxy_bench import run_benchmark


class ProxyRun:
    def __init__(self, root):
        self.root = Path(root)
        self.lock = threading.Lock()
        self.cancel = threading.Event()
        self.finished = threading.Event()
        self.finished.set()
        self.thread = None
        self.value = {'phase': 'idle', 'workers': 4, 'total': 0, 'completed': 0,
                      'ok': 0, 'failed': 0, 'current_cpu_percent_one_core': None}

    def snapshot(self):
        with self.lock:
            value = dict(self.value)
        value['proxy_configured'] = (self.root / 'proxy-settings.json').is_file()
        return value

    def update(self, value):
        with self.lock:
            self.value = dict(value)

    def start(self, data):
        # The HTTP handler serializes starts/stops; reject before saving credentials.
        if not self.finished.is_set():
            raise RuntimeError('A proxy test is already running')
        workers = data.get('workers', 4)
        timeout = data.get('timeout', 10)
        interval = data.get('sample_interval', .2)
        pool_size = data.get('pool_size', 0)
        pool_refresh_interval = data.get('pool_refresh_interval', 30)
        pool_warmup_timeout = data.get('pool_warmup_timeout', 30)
        if type(pool_size) is not int or pool_size < 0:
            raise ValueError('批量数 0 表示跟随线程数；正整数不设固定上限')
        for value, low, high in ((pool_refresh_interval, .05, 300), (pool_warmup_timeout, .1, 120)):
            if type(value) not in (int, float) or not math.isfinite(value) or not low <= value <= high:
                raise ValueError('补池间隔或预热超时无效')
        if type(workers) is not int or not 1 <= workers <= 1000:
            raise ValueError('线程数必须是 1–1000 的整数')
        for value, low, high in ((timeout, .1, 30), (interval, .1, 2)):
            if type(value) not in (int, float) or not math.isfinite(value) or not low <= value <= high:
                raise ValueError('超时为 0.1–30 秒；CPU 采样间隔为 0.1–2 秒')
        settings = self.root / 'proxy-settings.json'
        api_url = data.get('api_url', '')
        if not isinstance(api_url, str):
            raise ValueError('代理 API 必须是 URL')
        api_url = api_url.strip()
        if not api_url:
            if not settings.exists():
                raise ValueError('请先填写代理提取 API')
            api_url = json.loads(settings.read_text(encoding='utf-8'))['api_url']
        parsed = urlsplit(api_url)
        if (parsed.scheme not in ('http', 'https') or not parsed.hostname
                or parsed.username or parsed.password or parsed.fragment):
            raise ValueError('代理 API 必须为 http/https URL')
        # Atomic replacement, no GET endpoint ever returns the private URL.
        temporary = settings.with_name('.proxy-settings-' + secrets.token_hex(8))
        try:
            fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, 'w', encoding='utf-8') as output:
                json.dump({'api_url': api_url}, output)
                output.write('\n')
            os.replace(temporary, settings)
        finally:
            temporary.unlink(missing_ok=True)
        self.cancel = threading.Event()
        self.finished.clear()
        self.update({'phase': 'starting', 'workers': workers, 'total': workers,
                     'completed': 0, 'ok': 0, 'failed': 0,
                     'timeout': timeout, 'sample_interval': interval,
                     'pool_size': pool_size, 'pool_batch_size': pool_size or workers,
                     'pool_refresh_interval': pool_refresh_interval, 'pool_warmup_timeout': pool_warmup_timeout,
                     'current_cpu_percent_one_core': None})

        def execute():
            try:
                result = run_benchmark(api_url, workers, timeout,
                                       sample_interval=interval, on_update=self.update,
                                       cancel_event=self.cancel, pool_size=pool_size,
                                       pool_refresh_interval=pool_refresh_interval,
                                       pool_warmup_timeout=pool_warmup_timeout)
                reports = self.root / 'reports'
                reports.mkdir(parents=True, exist_ok=True)
                report = reports / f'proxy-ui-{time.time_ns()}.json'
                report.write_text(json.dumps(result, ensure_ascii=False, indent=2)+'\n', encoding='utf-8')
                with self.lock:
                    self.value['report_path'] = str(report)
            except Exception as error:
                with self.lock:
                    self.value.update(phase='failed', error=type(error).__name__,
                                      current_cpu_percent_one_core=None, in_flight=0)
            finally:
                self.finished.set()

        self.thread = threading.Thread(target=execute, name='proxy-ui-supervisor')
        try:
            self.thread.start()
        except Exception:
            self.finished.set()
            self.update({'phase': 'failed', 'error': 'ThreadCreationFailed'})
            raise

    def stop(self):
        if not self.finished.is_set():
            self.cancel.set()
            with self.lock:
                self.value['phase'] = 'stopping'

    def close(self):
        self.stop()
        if self.thread:
            self.thread.join()


def create_server(root, port=18090):
    root = Path(root)
    state = ProxyRun(root)
    token = secrets.token_urlsafe(24)
    control_lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def send(self, status, value, content_type='application/json; charset=utf-8'):
            raw = value.encode('utf-8') if isinstance(value, str) else json.dumps(value, ensure_ascii=False).encode('utf-8')
            self.send_response(status)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(raw)))
            self.send_header('Cache-Control', 'no-store')
            self.send_header('X-Content-Type-Options', 'nosniff')
            self.send_header('X-Frame-Options', 'DENY')
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if self.path == '/':
                html = (root / 'ownedlab/dashboard.html').read_text(encoding='utf-8')
                self.send(200, html.replace('__TOKEN__', token), 'text/html; charset=utf-8')
            elif self.path == '/api/status':
                self.send(200, state.snapshot())
            else:
                self.send(404, {'error': 'not_found'})

        def do_POST(self):
            if not hmac.compare_digest(self.headers.get('X-Lab-Token', ''), token):
                self.send(403, {'error': '请刷新本机页面'})
                return
            actual_port = self.server.server_address[1]
            origin = self.headers.get('Origin')
            if origin and origin not in (f'http://127.0.0.1:{actual_port}', f'http://localhost:{actual_port}'):
                self.send(403, {'error': 'origin_rejected'})
                return
            try:
                length = int(self.headers.get('Content-Length', '0'))
                if not 0 <= length <= 4096:
                    raise ValueError('请求过大')
                data = json.loads(self.rfile.read(length) or b'{}')
                if not isinstance(data, dict):
                    raise ValueError('请求必须是对象')
                with control_lock:
                    if self.path == '/api/run':
                        state.start(data)
                        self.send(202, {'phase': 'starting'})
                    elif self.path == '/api/stop':
                        state.stop()
                        self.send(200, {'stop_requested': True})
                    else:
                        self.send(404, {'error': 'not_found'})
            except RuntimeError:
                self.send(409, {'error': '已有测试正在运行，请等待结束'})
            except (ValueError, TypeError, OSError, KeyError):
                # No URL/credential-bearing exception text is returned.
                self.send(400, {'error': '参数无效：线程数 1–1000，超时 0.1–30 秒，采样 0.1–2 秒；批量数 0 为自动、正整数不设固定上限，补池间隔 0.05–300 秒，预热 0.1–120 秒；请检查代理 API 配置'})

    server = ThreadingHTTPServer(('127.0.0.1', port), Handler)
    server.daemon_threads = True
    server.proxy_state = state
    return server


def serve(root, port=18090):
    server = create_server(root, port)
    print(f'SOCKS5 CPU panel: http://127.0.0.1:{server.server_address[1]}/', flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.proxy_state.close()
        server.server_close()
