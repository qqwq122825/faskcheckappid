from contextlib import contextmanager
from http.client import HTTPConnection
import json
from pathlib import Path
import re
import shutil
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from test_proxy import fixture
from ownedlab.web import create_server
from ownedlab.proxy_bench import run_benchmark


@contextmanager
def panel():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        (root / 'ownedlab').mkdir()
        shutil.copyfile(Path(__file__).resolve().parents[1] / 'ownedlab/dashboard.html',
                        root / 'ownedlab/dashboard.html')
        server = create_server(root, 0)
        thread = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': .01})
        thread.start()
        port = server.server_address[1]
        def request(method, path, body=None, token=None, origin=None):
            connection = HTTPConnection('127.0.0.1', port, timeout=4)
            headers = {'Content-Type': 'application/json'}
            if token:
                headers['X-Lab-Token'] = token
            if origin:
                headers['Origin'] = origin
            connection.request(method, path, json.dumps(body) if body is not None else None, headers)
            response = connection.getresponse()
            result = (response.status, response.read().decode())
            connection.close()
            return result
        try:
            status, html = request('GET', '/')
            assert status == 200
            token = re.search("const token='([^']+)'", html)[1]
            yield root, server, request, token, html
        finally:
            server.proxy_state.close()
            server.shutdown()
            server.server_close()
            thread.join()


def run_panel_check():
    with fixture() as (api, counts), panel() as (root, server, request, token, html):
        from ownedlab.proxy_bench import fetch_proxies as real_fetch
        def delayed_fetch(url, timeout, count):
            time.sleep(.25)
            return real_fetch(url, timeout, count)
        def local_runner(*args, **kwargs):
            kwargs['target'] = 'http://baidu.fixture.invalid/'
            return run_benchmark(*args, **kwargs)
        with patch('ownedlab.proxy_bench.fetch_proxies', delayed_fetch), patch('ownedlab.web.run_benchmark', local_runner):
            status, raw = request('POST', '/api/run', {'workers': 3, 'timeout': 1.5,
                                'sample_interval': .1, 'api_url': api, 'pool_size': 0, 'pool_refresh_interval': 30, 'pool_warmup_timeout': 2}, token)
            assert status == 202, raw
            live = None
            deadline = time.monotonic()+4
            while time.monotonic() < deadline:
                _, raw = request('GET', '/api/status')
                data = json.loads(raw)
                if data.get('phase') in ('running', 'warming_pool') and isinstance(data.get('current_cpu_percent_one_core'), (float, int)):
                    live = data
                if server.proxy_state.finished.is_set():
                    break
                time.sleep(.02)
            assert server.proxy_state.finished.wait(3)
        _, raw = request('GET', '/api/status')
        data = json.loads(raw)
        assert live is not None, data
        assert (data['workers'], data['timeout'], data['sample_interval']) == (3, 1.5, .1), data
        assert (data['pool_size'], data['pool_batch_size'], data['pool_refresh_interval'], data['pool_warmup_timeout']) == (0,3,30,2), data
        assert data['pool_entries'] == 3 and data['pool_unique_addresses'] == 1, data
        assert not data['pool_refill_thread_alive'], data
        assert (data['completed'], data['ok'], data['failed']) == (3, 3, 0), data
        assert data['current_cpu_percent_one_core'] is None
        assert counts['supplier'] == 1 and counts['num_requested']==[3] and counts['socks5'] == counts['get'] == 3
        assert 'SECRET' not in raw and 'SECRET' not in html
        assert (root/'proxy-settings.json').stat().st_mode & 0o777 == 0o600
        assert Path(data['report_path']).exists()
        assert all(f'id="{name}"' in html for name in ('workers','pool_size','pool_refresh_interval','pool_warmup_timeout','timeout','sample_ms','cpu-current'))
        return {'frontend_proxy_controls': True, 'requested_workers': 3, 'observed_supplier_requests': 1,
                'timeout_seconds': 1.5, 'sample_interval_seconds': .1, 'pool_size': 0, 'pool_refresh_interval': 30, 'pool_warmup_timeout': 2,
                'live_cpu_numeric': True, 'http_200': 3, 'credentials_redacted': True}


class ProxyPanelTests(unittest.TestCase):
    def test_parameter_roundtrip_live_cpu_and_credential_redaction(self):
        self.assertEqual(run_panel_check()['http_200'], 3)

    def test_csrf_origin_validation_and_run_conflict(self):
        with panel() as (root, server, request, token, _):
            self.assertEqual(request('POST', '/api/run', {})[0], 403)
            self.assertEqual(request('POST', '/api/run', {}, token, 'https://evil.invalid')[0], 403)
            for body in ({'workers': 0}, {'workers': 1.5}, {'workers': True}, {'sample_interval': 0}, {'timeout': float('nan')}, {'pool_size': -1}, {'pool_refresh_interval': 0}, []):
                self.assertEqual(request('POST', '/api/run', body, token)[0], 400)
            server.proxy_state.finished.clear()
            try:
                self.assertEqual(request('POST', '/api/run', {'workers': 1}, token)[0], 409)
            finally:
                server.proxy_state.finished.set()

    def test_stop_and_pre_cancel_do_not_fetch_proxy(self):
        cancel = threading.Event()
        cancel.set()
        events = []
        with patch('ownedlab.proxy_bench.fetch_proxies') as fetch:
            result = run_benchmark('http://unused.invalid', 2, 1,
                                   cancel_event=cancel, on_update=events.append)
        fetch.assert_not_called()
        self.assertEqual((result['ok'], result['failed'], result['cancelled']), (0, 0, 2))
        self.assertEqual(events[-1]['phase'], 'stopped')
        self.assertIsNone(events[-1]['current_cpu_percent_one_core'])

    def test_stop_route_sets_cancel_event(self):
        with panel() as (root, server, request, token, _):
            server.proxy_state.finished.clear()
            try:
                self.assertEqual(request('POST', '/api/stop', {}, token)[0], 200)
                self.assertTrue(server.proxy_state.cancel.is_set())
                self.assertEqual(server.proxy_state.snapshot()['phase'], 'stopping')
            finally:
                server.proxy_state.finished.set()


if __name__ == '__main__':
    unittest.main()
