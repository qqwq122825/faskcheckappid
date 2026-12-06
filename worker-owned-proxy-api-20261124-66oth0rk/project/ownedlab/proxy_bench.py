"""One refill thread publishes a reusable IP pool; worker sockets remain independent."""
from dataclasses import dataclass
import http.client
import ipaddress
import json
import math
import socket
import ssl
import threading
import time
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from urllib.request import ProxyHandler, Request, build_opener


class ProxyTestError(RuntimeError):
    """A credential-free error suitable for reports."""


@dataclass(frozen=True)
class PoolSnapshot:
    proxies: tuple = ()
    requests: int = 0
    errors: int = 0
    refreshes: int = 0
    in_flight: int = 0
    generation: int = 0
    last_error: str | None = None


class ProxyPool:
    """One batch writer; readers select directly from an immutable snapshot."""
    def __init__(self, api_url, size, timeout, refresh_interval, warmup_timeout):
        self.api_url, self.size, self.timeout = api_url, size, timeout
        self.refresh_interval, self.warmup_timeout = refresh_interval, warmup_timeout
        self.ready = threading.Event()
        self.stop_event = threading.Event()
        self._state = PoolSnapshot()
        self.thread = threading.Thread(target=self._refill, name='proxy-pool-refill')

    def start(self):
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        self.ready.set()

    def close(self):
        self.stop()
        self.thread.join()

    def choose(self, owner):
        state = self._state
        proxies = state.proxies
        if not proxies:
            raise ProxyTestError('pool_empty')
        slot = owner % len(proxies)
        return proxies[slot], slot, state.generation

    def snapshot(self):
        state = self._state
        return {'pool_entries': len(state.proxies), 'pool_unique_addresses': len(set(state.proxies)),
                'pool_requested_count': self.size, 'pool_shortfall': max(0, self.size-len(state.proxies)),
                'supplier_requests': state.requests, 'pool_fetch_errors': state.errors,
                'pool_refreshes': state.refreshes, 'pool_last_error': state.last_error,
                'supplier_in_flight': state.in_flight, 'supplier_thread_name': self.thread.name,
                'pool_generation': state.generation, 'pool_refill_thread_alive': self.thread.is_alive()}

    def _refill(self):
        proxies = ()
        requests = errors = refreshes = generation = 0
        last_error = None
        initial = True

        def publish(in_flight=0):
            self._state = PoolSnapshot(proxies, requests, errors, refreshes,
                                       in_flight, generation, last_error)
        try:
            while not self.stop_event.is_set():
                requests += 1
                publish(1)
                try:
                    request_timeout = min(self.timeout, self.warmup_timeout) if initial else self.timeout
                    batch = fetch_proxies(self.api_url, request_timeout, self.size)
                    if self.stop_event.is_set():
                        break
                    if not batch:
                        raise ProxyTestError('supplier_empty_batch')
                    proxies = tuple(batch)  # Publish every returned item, no pool-size truncation.
                    generation += 1
                    if not initial:
                        refreshes += 1
                    last_error = None
                except Exception as error:
                    errors += 1
                    last_error = str(error) if isinstance(error, ProxyTestError) else type(error).__name__
                publish()
                if initial:
                    initial = False
                    self.ready.set()  # Supervisor waits once; workers have not started yet.
                if self.stop_event.wait(self.refresh_interval):
                    break
        finally:
            publish()
            self.ready.set()


def _recv_exact(sock, length):
    result = bytearray()
    while len(result) < length:
        part = sock.recv(length - len(result))
        if not part:
            raise ProxyTestError('socks5_connection_closed')
        result.extend(part)
    return bytes(result)


def fetch_proxies(api_url, timeout, count):
    """Exactly one num=N GET. Accept a partial batch without N serial fallbacks."""
    from urllib.request import HTTPRedirectHandler

    class NoRedirect(HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            return None

    if type(count) is not int or count < 1:
        raise ValueError('batch count must be a positive integer')
    parsed = urlsplit(api_url)
    if (parsed.scheme not in ('http', 'https') or not parsed.hostname
            or parsed.username or parsed.password or parsed.fragment):
        raise ProxyTestError('invalid_supplier_url')
    try:
        query = [(key, value) for key, value in parse_qsl(parsed.query, keep_blank_values=True) if key != 'num']
        query.append(('num', str(count)))
        url = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(query), ''))
        opener = build_opener(ProxyHandler({}), NoRedirect())
        # Size safety scales with N, not a fixed 4096-byte / 1000-entry pool ceiling.
        limit = 4096 + count * 128
        with opener.open(Request(url, headers={'Accept': 'text/plain'}), timeout=timeout) as response:
            raw = response.read(limit + 1)
        if len(raw) > limit:
            raise ProxyTestError('supplier_response_too_large')
        lines = [line.strip() for line in raw.decode('utf-8-sig').splitlines() if line.strip()]
        if not lines:
            raise ProxyTestError('supplier_empty_batch')
        result = []
        for address in lines:
            proxy = urlsplit(address if '://' in address else 'socks5://' + address)
            if (proxy.scheme != 'socks5' or proxy.username or proxy.password
                    or proxy.path not in ('', '/') or proxy.query or proxy.fragment):
                raise ProxyTestError('supplier_expected_socks5_ip_port')
            ipaddress.ip_address(proxy.hostname)
            port = proxy.port
            if port is None or not 1 <= port <= 65535:
                raise ValueError('port')
            result.append((proxy.hostname, port))
        return tuple(result)
    except ProxyTestError:
        raise
    except Exception as error:
        raise ProxyTestError('supplier_' + type(error).__name__) from None


def fetch_proxy(api_url, timeout):
    """Compatibility helper; batch pool does not use per-IP calls."""
    return fetch_proxies(api_url, timeout, 1)[0]


def open_socks5(proxy, host, port, timeout):
    sock = socket.create_connection(proxy, timeout=timeout)
    try:
        sock.sendall(b'\x05\x01\x00')  # SOCKS5, one method, no authentication.
        if _recv_exact(sock, 2) != b'\x05\x00':
            raise ProxyTestError('socks5_no_auth_rejected')
        encoded = host.encode('idna')
        if not 1 <= len(encoded) <= 255:
            raise ProxyTestError('invalid_target_hostname')
        # Domain-name address type: DNS resolution is done by the proxy.
        sock.sendall(b'\x05\x01\x00\x03' + bytes([len(encoded)]) + encoded + port.to_bytes(2, 'big'))
        version, reply, reserved, address_type = _recv_exact(sock, 4)
        if version != 5 or reserved != 0:
            raise ProxyTestError('invalid_socks5_reply')
        if reply:
            raise ProxyTestError('socks5_connect_reply_' + str(reply))
        if address_type == 1:
            _recv_exact(sock, 4)
        elif address_type == 4:
            _recv_exact(sock, 16)
        elif address_type == 3:
            _recv_exact(sock, _recv_exact(sock, 1)[0])
        else:
            raise ProxyTestError('invalid_socks5_address_type')
        _recv_exact(sock, 2)
        return sock
    except BaseException:
        sock.close()
        raise


def run_benchmark(api_url, workers=4, timeout=10, target='https://www.baidu.com/', sample_interval=.2,
                  on_update=None, cancel_event=None, pool_size=0,
                  pool_refresh_interval=30, pool_warmup_timeout=30):
    """One refill thread, reusable snapshot IPs, independent worker sockets; no task retries."""
    if not 1 <= workers <= 1000 or not .1 <= timeout <= 30 or sample_interval < .01:
        raise ValueError('workers=1..1000, timeout=.1..30, sample_interval>=.01')
    if type(pool_size) is not int or pool_size < 0:
        raise ValueError('pool_size must be 0 (automatic) or a positive integer; no fixed maximum')
    for value, low, high in ((pool_refresh_interval, .05, 300),
                             (pool_warmup_timeout, .1, 120)):
        if type(value) not in (int, float) or not math.isfinite(value) or not low <= value <= high:
            raise ValueError('Invalid pool rate, refresh interval, or warmup timeout')
    pool = ProxyPool(api_url, pool_size or workers, timeout,
                     pool_refresh_interval, pool_warmup_timeout)
    endpoint = urlsplit(target)
    if (endpoint.scheme not in ('http', 'https') or not endpoint.hostname
            or endpoint.username or endpoint.password or endpoint.fragment):
        raise ValueError('invalid target URL')
    port = endpoint.port or (443 if endpoint.scheme == 'https' else 80)
    path = endpoint.path or '/'
    if endpoint.query:
        path += '?' + endpoint.query
    # Validate against control-character/header injection before starting threads.
    if any(ord(c) < 33 or ord(c) > 126 for c in path + endpoint.netloc):
        raise ValueError('target must be an ASCII URL without whitespace')
    cancel_event = cancel_event or threading.Event()
    rows = [None] * workers
    samples = []
    stop = threading.Event()
    wall0, cpu0 = time.monotonic(), time.process_time()

    def publish(current_cpu=None, phase='running'):
        if on_update is None:
            return
        done = [row for row in rows if row is not None]  # Published once per fixed worker slot.
        wall, cpu = time.monotonic()-wall0, time.process_time()-cpu0
        on_update({'phase': 'stopping' if cancel_event.is_set() and phase == 'running' else
                   'warming_pool' if phase == 'running' and not pool.ready.is_set() else phase,
                   'workers': workers, 'timeout': timeout, 'sample_interval': sample_interval,
                   'pool_size': pool_size, 'pool_batch_size': pool_size or workers,
                   'pool_refresh_interval': pool_refresh_interval, 'pool_warmup_timeout': pool_warmup_timeout,
                   **pool.snapshot(),
                   'target': target, 'total': workers, 'completed': len(done),
                   'ok': sum(row['ok'] for row in done),
                   'failed': sum(not row['ok'] and row['stage'] != 'cancelled' for row in done),
                   'cancelled': sum(row['stage'] == 'cancelled' for row in done),
                   'in_flight': workers-len(done) if phase == 'running' and pool.ready.is_set() else 0,
                   'current_cpu_percent_one_core': current_cpu,
                   'average_cpu_percent_one_core': round(100*cpu/wall, 3) if samples and wall else None,
                   'peak_sample_cpu_percent_one_core': max((s['cpu_percent_one_core'] for s in samples), default=None),
                   'elapsed_seconds': round(wall, 3), 'rows': done[-20:]})

    def sample():
        previous_wall, previous_cpu = wall0, cpu0
        while not stop.wait(sample_interval):
            if cancel_event.is_set():
                pool.stop()
            wall, cpu = time.monotonic(), time.process_time()
            samples.append({'elapsed_seconds': round(wall-wall0, 4),
                            'cpu_percent_one_core': round(100*(cpu-previous_cpu)/(wall-previous_wall), 3)})
            previous_wall, previous_cpu = wall, cpu
            publish(samples[-1]['cpu_percent_one_core'])

    def check_cancel():
        if cancel_event.is_set():
            raise ProxyTestError('cancelled')

    def worker(owner):
        begun, thread_cpu = time.monotonic(), time.thread_time()
        row = {'worker_id': owner, 'thread_id': threading.get_ident(), 'ok': False,
               'stage': 'pool_read', 'supplier_attempts': 0, 'http_status': None,
               'response_bytes': 0}
        sock, response, network_begun = None, None, None
        try:
            check_cancel()
            proxy, row['pool_slot'], row['pool_generation'] = pool.choose(owner)
            network_begun = time.monotonic()
            row['pool_read_seconds'] = round(network_begun-begun, 7)
            row['stage'] = 'socks5'
            sock = open_socks5(proxy, endpoint.hostname, port, timeout)
            check_cancel()
            if endpoint.scheme == 'https':
                row['stage'] = 'tls'
                sock = ssl.create_default_context().wrap_socket(sock, server_hostname=endpoint.hostname)
            check_cancel()
            row['stage'] = 'http'
            request = (f'GET {path} HTTP/1.1\r\nHost: {endpoint.netloc}\r\n'
                       'User-Agent: WorkerOwnedProxyBench/1.0\r\nAccept: */*\r\n'
                       'Connection: close\r\n\r\n').encode('ascii')
            sock.sendall(request)
            response = http.client.HTTPResponse(sock)
            response.begin()
            row['http_status'] = response.status
            # Bounded memory and bounded bytes. No response body is persisted.
            while row['response_bytes'] <= 4*1024*1024:
                check_cancel()
                remaining = timeout*4 - (time.monotonic()-network_begun)
                if remaining <= 0:
                    raise ProxyTestError('worker_deadline_exceeded')
                sock.settimeout(min(timeout, remaining))
                chunk = response.read1(min(65536, 4*1024*1024+1-row['response_bytes']))
                if not chunk:
                    break
                row['response_bytes'] += len(chunk)
                if time.monotonic()-network_begun > timeout*4:
                    raise ProxyTestError('worker_deadline_exceeded')
            if row['response_bytes'] > 4*1024*1024:
                raise ProxyTestError('http_body_too_large')
            if not 200 <= response.status < 300:
                raise ProxyTestError('http_status_' + str(response.status))
            row.update(ok=True, stage='done')
        except Exception as error:
            if isinstance(error, ProxyTestError) and str(error) == 'cancelled':
                row['stage'] = 'cancelled'
            row['error'] = str(error) if isinstance(error, ProxyTestError) else type(error).__name__
        finally:
            if response is not None:
                response.close()
            if sock is not None:
                sock.close()
            row.update(wall_seconds=round(time.monotonic()-begun, 4),
                       supplier_wait_seconds=0,
                       network_wall_seconds=round(time.monotonic()-network_begun, 4) if network_begun else 0,
                       thread_cpu_seconds=round(time.thread_time()-thread_cpu, 6))
            rows[owner] = row  # One writer for this slot; never mutate after publication.

    sampler = threading.Thread(target=sample, name='proxy-cpu-sampler')
    threads = [threading.Thread(target=worker, args=(i,), name=f'proxy-worker-{i:04d}') for i in range(workers)]
    publish()
    sampler.start()
    launched = []
    try:
        if cancel_event.is_set():
            pool.stop()
        pool.start()
        pool.ready.wait()  # One supervisor startup dependency; zero worker IP waiters.
        if cancel_event.is_set() or not pool._state.proxies:
            for owner in range(workers):
                cancelled = cancel_event.is_set()
                rows[owner] = {'worker_id': owner, 'thread_id': None, 'ok': False,
                               'stage': 'cancelled' if cancelled else 'not_started',
                               'error': 'cancelled' if cancelled else 'pool_empty',
                               'supplier_attempts': 0, 'http_status': None, 'response_bytes': 0,
                               'wall_seconds': 0, 'supplier_wait_seconds': 0,
                               'network_wall_seconds': 0, 'thread_cpu_seconds': 0}
        else:
            for thread in threads:
                thread.start()  # The complete initial snapshot already exists.
                launched.append(thread)
    except BaseException:
        cancel_event.set()
        pool.stop()
        raise
    finally:
        for thread in launched:
            thread.join()
        if pool.thread.ident is not None:
            pool.close()
        stop.set()
        sampler.join()
    publish(phase='stopped' if cancel_event.is_set() else 'completed' if launched else 'failed')
    elapsed, cpu = time.monotonic()-wall0, time.process_time()-cpu0
    return {'model': 'one refill thread -> immutable reusable IP pool -> independent worker SOCKS5 -> target GET',
            'target': target, 'workers': workers, 'requests_per_worker': 1,
            'pool_size': pool_size, 'pool_batch_size': pool_size or workers, 'pool_refresh_interval': pool_refresh_interval,
            'pool_warmup_timeout': pool_warmup_timeout, **pool.snapshot(),
            'pool_reuse_allowed': True, 'worker_pool_read_uses_application_lock': False,
            'worker_ip_waits': 0, 'launched_workers': len(launched),
            'ok': sum(row['ok'] for row in rows),
            'failed': sum(not row['ok'] and row['stage'] != 'cancelled' for row in rows),
            'cancelled': sum(row['stage'] == 'cancelled' for row in rows),
            'elapsed_seconds': round(elapsed, 4), 'process_cpu_seconds': round(cpu, 6),
            'average_cpu_percent_one_core': round(100*cpu/elapsed, 3),
            'peak_sample_cpu_percent_one_core': max((s['cpu_percent_one_core'] for s in samples), default=None),
            'cpu_scope': 'this process, one core = 100%; not whole-machine CPU',
            'retries': 0, 'direct_fallback': False, 'rows': rows, 'samples': samples}


def run_cli(args, root):
    config = json.loads((root / 'proxy-settings.json').read_text(encoding='utf-8'))
    result = run_benchmark(config['api_url'], args.workers, args.timeout,
                           pool_size=args.pool_size,
                           pool_refresh_interval=args.pool_refresh_interval,
                           pool_warmup_timeout=args.pool_warmup_timeout)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(result, ensure_ascii=False, indent=2)+'\n', encoding='utf-8')
    summary = {k: v for k, v in result.items() if k not in ('rows', 'samples')}
    summary['errors'] = [{k: r[k] for k in ('worker_id', 'stage', 'error') if k in r}
                         for r in result['rows'] if not r['ok']]
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    return 0 if not result['failed'] else 1
