import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import socketserver
import threading
import time
import unittest
from urllib.parse import parse_qs,urlsplit

from ownedlab.proxy_bench import _recv_exact, fetch_proxy, open_socks5, run_benchmark, ProxyTestError


@contextlib.contextmanager
def fixture(mode='ok'):
    counts = {'supplier': 0, 'socks5': 0, 'get': 0, 'hosts': [], 'num_requested': []}
    lock = threading.Lock()

    class Socks(socketserver.BaseRequestHandler):
        def handle(self):
            sock = self.request
            sock.settimeout(3)
            if _recv_exact(sock, 3) != b'\x05\x01\x00':
                return
            with lock:
                counts['socks5'] += 1
            if mode == 'reject_auth':
                sock.sendall(b'\x05\xff')
                return
            sock.sendall(b'\x05\x00')
            if _recv_exact(sock, 4) != b'\x05\x01\x00\x03':
                return
            host = _recv_exact(sock, _recv_exact(sock, 1)[0]).decode()
            port = int.from_bytes(_recv_exact(sock, 2), 'big')
            with lock:
                counts['hosts'].append([host, port])
            if mode == 'reject_connect':
                sock.sendall(b'\x05\x05\x00\x01\x7f\x00\x00\x01\x00\x00')
                return
            sock.sendall(b'\x05\x00\x00\x01\x7f\x00\x00\x01\x00\x00')
            request = b''
            while b'\r\n\r\n' not in request:
                part = sock.recv(4096)
                if not part:
                    return
                request += part
            with lock:
                counts['get'] += int(request.startswith(b'GET / HTTP/1.1\r\n'))
            time.sleep(.03)
            sock.sendall(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK')

    class Server(socketserver.ThreadingTCPServer):
        daemon_threads = True
        allow_reuse_address = True
        request_queue_size = 2048

    socks = Server(('127.0.0.1', 0), Socks)

    class Supplier(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            with lock:
                counts['supplier'] += 1
                count = int(parse_qs(urlsplit(self.path).query).get('num',['1'])[0])
                counts['num_requested'].append(count)
            if mode == 'bad_supplier':
                raw = b'account password SECRET invalid balance'
            elif mode == 'redirect':
                self.send_response(302)
                self.send_header('Location', '/redirected')
                self.end_headers()
                return
            else:
                raw = (f'127.0.0.1:{socks.server_address[1]}\r\n' * count).encode()
            self.send_response(200)
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    supplier = ThreadingHTTPServer(('127.0.0.1', 0), Supplier)
    threads = [threading.Thread(target=s.serve_forever, kwargs={'poll_interval': .01})
               for s in (supplier, socks)]
    for t in threads:
        t.start()
    try:
        yield f'http://127.0.0.1:{supplier.server_port}/iplist?password=SECRET', counts
    finally:
        for s in (supplier, socks):
            s.shutdown()
            s.server_close()
        for t in threads:
            t.join()


def run_local_check():
    with fixture() as (api, counts):
        result = run_benchmark(api, workers=4, timeout=2,
                               target='http://baidu.fixture.invalid/', sample_interval=.01)
        assert result['ok'] == 4 and result['failed'] == 0, result
        assert counts['supplier'] == 1 and counts['num_requested']==[4] and counts['socks5'] == counts['get'] == 4, counts
        assert len({r['thread_id'] for r in result['rows']}) == 4
        assert counts['hosts'] == [['baidu.fixture.invalid', 80]] * 4, counts
        assert 'SECRET' not in json.dumps(result)
        return {'socks5_baidu_bench': True, 'workers': 4, 'supplier_requests': counts['supplier'],
                'socks5_connections': counts['socks5'], 'http_200': result['ok'],
                'unique_worker_threads': 4, 'retries': result['retries'],
                'direct_fallback': result['direct_fallback']}


class ProxyBenchTests(unittest.TestCase):
    def test_four_independent_workers_remote_dns_and_no_credential_leak(self):
        self.assertEqual(run_local_check()['http_200'], 4)

    def test_auth_rejection_has_no_retry_or_http_fallback(self):
        with fixture('reject_auth') as (api, counts):
            result = run_benchmark(api, 2, 2, 'http://baidu.fixture.invalid/')
            self.assertEqual((result['ok'], result['failed']), (0, 2))
            self.assertEqual((counts['supplier'], counts['socks5'], counts['get']), (1, 2, 0))
            self.assertTrue(all(r['stage'] == 'socks5' and r['error'] == 'socks5_no_auth_rejected'
                                for r in result['rows']))

    def test_connect_error_reported(self):
        with fixture('reject_connect') as (api, counts):
            result = run_benchmark(api, 1, 2, 'http://baidu.fixture.invalid/', pool_warmup_timeout=.1)
            self.assertEqual(result['rows'][0]['error'], 'socks5_connect_reply_5')
            self.assertEqual(counts['get'], 0)

    def test_supplier_error_not_leaked(self):
        with fixture('bad_supplier') as (api, counts):
            result = run_benchmark(api, 1, 2, 'http://baidu.fixture.invalid/', pool_warmup_timeout=.1)
            self.assertEqual(result['failed'], 1)
            self.assertEqual(result['rows'][0]['stage'], 'not_started')
            self.assertNotIn('SECRET', json.dumps(result))
            self.assertEqual(counts['socks5'], 0)

    def test_supplier_does_not_follow_redirects(self):
        with fixture('redirect') as (api, counts):
            result = run_benchmark(api, 1, 2, 'http://baidu.fixture.invalid/', pool_warmup_timeout=.1)
            self.assertEqual(result['failed'], 1)
            self.assertEqual(counts['supplier'], 1)
            self.assertEqual(counts['socks5'], 0)

    def test_validation(self):
        for workers in (0, 1001):
            with self.assertRaises(ValueError):
                run_benchmark('http://127.0.0.1', workers)


if __name__ == '__main__':
    unittest.main()
