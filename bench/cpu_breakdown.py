"""拆开测：CPU 到底花在 SOCKS 握手、TLS 握手、还是 HTTP 收发上。

本地起一个最小 SOCKS5 服务器 + 一个 HTTPS 服务器，客户端分四段计时，
CPU 用 process_time（不含等待），墙钟用 perf_counter。

  A 直连：TCP + TLS + HTTP
  B 经 SOCKS：仅 SOCKS5 握手（不含 TLS）
  C 经 SOCKS：SOCKS5 + TLS
  D 经 SOCKS：SOCKS5 + TLS + HTTP（完整一次）
  E 经 SOCKS 复用连接：只发 HTTP（握手都在上一次）
"""
import http.server
import os
import socket
import ssl
import struct
import subprocess
import tempfile
import threading
import time

import requests

SOCKS_PORT = 19080
HTTPS_PORT = 19443
N = 40
BODY = b'x' * 4096


# ---------------------------------------------------------------- SOCKS5 服务
def _relay(a, b):
    try:
        while True:
            data = a.recv(65536)
            if not data:
                break
            b.sendall(data)
    except OSError:
        pass
    finally:
        for s in (a, b):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def _handle(client):
    try:
        head = client.recv(2)
        if not head or head[0] != 5:
            return
        client.recv(head[1])
        client.sendall(b'\x05\x00')
        req = client.recv(4)
        if len(req) < 4:
            return
        atyp = req[3]
        if atyp == 1:
            host = socket.inet_ntoa(client.recv(4))
        elif atyp == 3:
            length = client.recv(1)[0]
            host = client.recv(length).decode()
        else:
            return
        port = struct.unpack('!H', client.recv(2))[0]
        remote = socket.create_connection((host, port), timeout=10)
        client.sendall(b'\x05\x00\x00\x01' + socket.inet_aton('0.0.0.0') + b'\x00\x00')
        threading.Thread(target=_relay, args=(client, remote), daemon=True).start()
        threading.Thread(target=_relay, args=(remote, client), daemon=True).start()
    except OSError:
        try:
            client.close()
        except OSError:
            pass


def socks_server(ready):
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(('127.0.0.1', SOCKS_PORT))
    s.listen(256)
    ready.set()
    while True:
        client, _ = s.accept()
        threading.Thread(target=_handle, args=(client,), daemon=True).start()


# ---------------------------------------------------------------- HTTPS 服务
class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def do_POST(self):
        self.rfile.read(int(self.headers.get('Content-Length') or 0))
        self.send_response(200)
        self.send_header('Content-Length', str(len(BODY)))
        self.end_headers()
        self.wfile.write(BODY)

    def log_message(self, *a):
        pass


def https_server(ctx, ready):
    srv = http.server.ThreadingHTTPServer(('127.0.0.1', HTTPS_PORT), Handler)
    srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
    ready.set()
    srv.serve_forever()


def make_cert(tmp):
    key, crt = os.path.join(tmp, 'k.pem'), os.path.join(tmp, 'c.pem')
    subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
                    '-keyout', key, '-out', crt, '-days', '1', '-subj', '/CN=localhost'],
                   check=True, capture_output=True)
    return key, crt


def cpu_ms(fn, n=N):
    cpu = wall = 0.0
    for _ in range(n):
        c0, w0 = time.process_time(), time.perf_counter()
        fn()
        cpu += time.process_time() - c0
        wall += time.perf_counter() - w0
    return cpu / n * 1000, wall / n * 1000


def main():
    tmp = tempfile.mkdtemp()
    key, crt = make_cert(tmp)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(crt, key)
    ready = threading.Event()
    threading.Thread(target=https_server, args=(ctx, ready), daemon=True).start()
    ready.wait(5)
    ready.clear()
    threading.Thread(target=socks_server, args=(ready,), daemon=True).start()
    ready.wait(5)
    requests.packages.urllib3.disable_warnings()
    url = f'https://127.0.0.1:{HTTPS_PORT}/gservice'
    socks = f'http://127.0.0.1:{SOCKS_PORT}'

    print(f'{"场景":<34}{"CPU":>9}{"墙钟":>9}')
    rows = {}

    # A 直连
    def a():
        r = requests.post(url, data=BODY, verify=False, timeout=10)
        assert r.status_code == 200
    rows['A 直连：TLS+HTTP'] = cpu_ms(a)

    # B 仅 SOCKS 握手（用 requests 的 socks 代理去连一个普通 TCP，然后立刻关）
    def b():
        s = socket.create_connection(('127.0.0.1', SOCKS_PORT), timeout=10)
        s.sendall(b'\x05\x01\x00')
        s.recv(2)
        s.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('!H', HTTPS_PORT))
        s.recv(10)
        s.close()
    rows['B 仅 SOCKS5 握手'] = cpu_ms(b)

    # C SOCKS + TLS（不发 HTTP）
    def c():
        s = socket.create_connection(('127.0.0.1', SOCKS_PORT), timeout=10)
        s.sendall(b'\x05\x01\x00'); s.recv(2)
        s.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('!H', HTTPS_PORT))
        s.recv(10)
        cx = ssl.create_default_context()
        cx.check_hostname = False
        cx.verify_mode = ssl.CERT_NONE
        tls = cx.wrap_socket(s, server_hostname='127.0.0.1')
        tls.close()
    rows['C SOCKS + TLS'] = cpu_ms(c)

    # D SOCKS + TLS + HTTP（每次新建）
    def d():
        r = requests.post(url, data=BODY, verify=False, timeout=10,
                          proxies={'http': socks, 'https': socks})
        assert r.status_code == 200
    rows['D SOCKS+TLS+HTTP（新建）'] = cpu_ms(d)

    # E 经 SOCKS 但复用 Session：第一次建连，之后只发 HTTP
    session = requests.Session()
    session.trust_env = False
    session.post(url, data=BODY, verify=False, timeout=10,
                 proxies={'http': socks, 'https': socks})
    per = []
    for _ in range(10):
        c0, w0 = time.process_time(), time.perf_counter()
        r = session.post(url, data=BODY, verify=False, timeout=10)
        per.append(((time.process_time() - c0) * 1000, (time.perf_counter() - w0) * 1000))
    session.close()
    per.sort()
    rows['E 经SOCKS复用：仅HTTP'] = per[len(per) // 2]

    for label, (cpu, wall) in rows.items():
        print(f'{label:<34}{cpu:>7.2f}ms{wall:>8.2f}ms')

    a_, b_, c_, d_, e_ = (rows[k][0] for k in ('A 直连：TLS+HTTP', 'B 仅 SOCKS5 握手',
                                               'C SOCKS + TLS', 'D SOCKS+TLS+HTTP（新建）',
                                               'E 经SOCKS复用：仅HTTP'))
    print('\nCPU 拆解（每次请求）：')
    print(f'  SOCKS5 握手（PySocks 走一遍）   {b_:>6.2f} ms')
    print(f'  TLS 握手（SOCKS 之上）          {c_ - b_:>6.2f} ms')
    print(f'  HTTP 请求+响应（连接已复用）     {e_:>6.2f} ms')
    print(f'  ── 一次完整新建（D）            {d_:>6.2f} ms')
    print(f'  ── 复用连接后每次（E）          {e_:>6.2f} ms   ← 省 {(d_ - e_) / d_ * 100:.0f}%')
    print(f'  ── 直连对比（A，不含 SOCKS）     {a_:>6.2f} ms')
    print(f'  SOCKS 相比直连多花              {d_ - a_:>6.2f} ms / 次')


if __name__ == '__main__':
    main()
