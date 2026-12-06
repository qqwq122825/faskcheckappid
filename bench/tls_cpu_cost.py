"""量「每次新建 TLS」到底吃多少 CPU：这是 1000 并发下 CPU 98% 的头号嫌疑。

对照组：
  A 复用 Session（keep-alive）
  B 每次新建 Session（等价于 workers.py:125 里 `if True: return None` 的效果）
同一台 TLS 服务器、同一份 5KB 报文、同样 300 次请求，只比 CPU 秒。
"""
import http.server
import os
import ssl
import statistics
import subprocess
import sys
import tempfile
import threading
import time

import requests

PORT = 18443
N = 300
BODY = b'x' * 5000


def make_cert(tmp):
    key = os.path.join(tmp, 'k.pem')
    crt = os.path.join(tmp, 'c.pem')
    subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
                    '-keyout', key, '-out', crt, '-days', '1', '-subj', '/CN=localhost'],
                   check=True, capture_output=True)
    return key, crt


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def do_POST(self):
        length = int(self.headers.get('Content-Length') or 0)
        self.rfile.read(length)
        self.send_response(200)
        self.send_header('Content-Type', 'text/plain')
        self.send_header('Content-Length', str(len(BODY)))
        self.end_headers()
        self.wfile.write(BODY)

    def log_message(self, *args):
        pass


def serve(ctx, ready):
    server = http.server.ThreadingHTTPServer(('127.0.0.1', PORT), Handler)
    server.socket = ctx.wrap_socket(server.socket, server_side=True)
    ready.set()
    server.serve_forever()


def client(reuse, n=N):
    session = None
    if reuse:
        session = requests.Session()
        session.trust_env = False
    ok = 0
    started = time.perf_counter()
    cpu0 = time.process_time()
    for _ in range(n):
        if not reuse:
            session = requests.Session()
            session.trust_env = False
        session.post(f'https://127.0.0.1:{PORT}/gservice', data=BODY,
                     verify=False, timeout=10)
        ok += 1
    cpu = time.process_time() - cpu0
    wall = time.perf_counter() - started
    if session is not None:
        session.close()
    return ok, cpu, wall


def main():
    tmp = tempfile.mkdtemp()
    key, crt = make_cert(tmp)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(crt, key)
    ready = threading.Event()
    threading.Thread(target=serve, args=(ctx, ready), daemon=True).start()
    ready.wait(5)
    requests.packages.urllib3.disable_warnings()

    print(f'同一台 TLS 服务器，{N} 次 POST（5KB 上行 / 5KB 下行）')
    print(f'{"模式":<22}{"CPU秒":>8}{"墙钟秒":>9}{"单次CPU":>10}{"单次墙钟":>10}')
    rows = {}
    for label, reuse in (('A 复用 Session', True), ('B 每次新建 Session', False)):
        client(reuse, 20)                        # 预热
        best_cpu = best_wall = None
        for _ in range(3):
            ok, cpu, wall = client(reuse)
            if best_cpu is None or cpu < best_cpu:
                best_cpu, best_wall = cpu, wall
        rows[label] = (best_cpu, best_wall)
        print(f'{label:<22}{best_cpu:>8.3f}{best_wall:>9.2f}'
              f'{best_cpu/N*1000:>9.3f}ms{best_wall/N*1000:>9.3f}ms')
    a = rows['A 复用 Session'][0]
    b = rows['B 每次新建 Session'][0]
    print(f'\n新建连接每多花 {(b-a)/N*1000:.3f} ms CPU/次，是复用模式的 {b/max(a,1e-9):.1f} 倍')
    print(f'按每秒 2000 次请求算：新建 {2000*b/N:.2f} 核，复用 {2000*a/N:.2f} 核')


if __name__ == '__main__':
    main()
