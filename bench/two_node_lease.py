"""2 节点 × 4 进程 × 250 线程跑新版设备租约池（调度层真实，网络层仿真）。

真的起 8 个进程、每进程 250 个线程、真的走 DeviceLeasePool 的独占/9 次/自注册，
只把两件本机拿不到的东西换成仿真：
  · anisette 注册往返（info 首次 1.8s、fetch_headers 1.5s，之后命中缓存 0.02s）
  · GSA 口令证明耗时（3-10s，10% 走 20s 超时）

用法：
  python3 two_node_lease.py --capacity 250 --rows 2500      # 一台设备一个线程
  python3 two_node_lease.py --capacity 10  --rows 120       # 旧预设的 10 台设备
"""
import argparse
import multiprocessing as mp
import os
import random
import statistics
import sys
import tempfile
import threading
import time
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, 'cluster-lab'))

import clusterlab.executor as ex                                     # noqa: E402

_INFO_CACHE = {}
_INFO_LOCK = threading.Lock()


class MockDevicePool:
    """只仿真耗时与状态，接口与 fastcheck.devices.DevicePool 对齐。"""

    def __init__(self, root, origin, *, max_devices=8, **kwargs):
        self.root = Path(root)
        self.max_devices = max_devices
        self.root.mkdir(parents=True, exist_ok=True)

    def slot_directory(self, slot):
        path = self.root / f'{slot:03d}'
        path.mkdir(parents=True, exist_ok=True)
        return path

    def info(self, timeout=60, *, proxy=None, diagnostics=None, provider_direct=False, refresh=False):
        with _INFO_LOCK:
            hit = _INFO_CACHE.get('info')
            if hit and not refresh:
                time.sleep(0.02)
                return dict(hit)
        time.sleep(1.8)
        value = {'X-Apple-I-MD-M': 'mock-machine-id', 'origin': 'mock'}
        with _INFO_LOCK:
            _INFO_CACHE['info'] = dict(value)
        return value

    def inspect(self, slot):
        return {'slot': slot, 'state': 'ready', 'device_id': f'mock-{slot:04d}'}

    def fetch_headers(self, slot, info, timeout, *, registered=True, proxy=None,
                      diagnostics=None, provider_direct=False):
        time.sleep(1.5)
        return dict(info, **{'X-Apple-I-MD': f'otp-{slot}-{time.monotonic():.3f}',
                             'slot': slot})

    def health(self):
        return {'devices': {}, 'events': [], 'provider_until': 0}


def mock_result_bucket(result):
    status = result.get('status')
    if status in ('need_2fa', 'valid'):
        return 'need_2fa'
    http = result.get('http')
    if http in (0, None):
        return 'timeout'
    return result.get('bucket') or 'invalid'


LATENCY = {'mean': 6.5, 'lo': 3.0, 'hi': 10.0, 'timeout': 20.0, 'timeout_ratio': 0.10}


def mock_gsa(account, password, proxy, timeout=20, retries=0, cancel=None, identity=None):
    rng = random.Random(f'{account}|{proxy}')
    if rng.random() < LATENCY['timeout_ratio']:
        time.sleep(LATENCY['timeout'] * rng.uniform(0.9, 1.1))
        return {'status': 'error', 'kind': 'timeout', 'http': 0, 'stage': 'complete'}
    value = rng.gauss(LATENCY['mean'], (LATENCY['hi'] - LATENCY['lo']) / 4.0)
    time.sleep(min(LATENCY['hi'], max(LATENCY['lo'], value)))
    if rng.random() < 0.60:
        return {'status': 'invalid', 'kind': 'protocol', 'http': 401, 'stage': 'init',
                'bucket': 'invalid', 'apple_ec': -20101}
    return {'status': 'invalid', 'kind': 'protocol', 'http': 200, 'stage': 'complete',
            'bucket': 'wrong_password', 'apple_ec': None}


def _load_mock():
    return MockDevicePool, mock_gsa, mock_result_bucket


ex._load_fastcheck = _load_mock


def child(args):
    index, threads, rows, capacity, device_root, directory, latency = args
    LATENCY.update(latency)
    os.makedirs(directory, exist_ok=True)
    lines = [f'user{index * 100000 + i}@163.com----Pass{index * 100000 + i}'
             for i in range(rows)]
    Path(directory, 'input.part').write_text('\n'.join(lines) + '\n', encoding='utf-8')
    import multiprocessing as _mp
    stop = _mp.get_context('spawn').Event()
    descriptor = {'threads': threads, 'rows': rows, 'first_row': 1, 'timeout': 20,
                  'retries': 0, 'device_root': device_root, 'device_mode': 'lease',
                  'device_pool_capacity': capacity, 'device_use_limit': 9,
                  'device_cooldown': 0.0, 'origin': 'https://mock.local',
                  'proxy': 'http://127.0.0.1:1080', 'proxy_api': None}
    started = time.monotonic()
    ex._execute_auth_unit_lease(directory, descriptor, stop, proxy_pool=None)
    return time.monotonic() - started


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--nodes', type=int, default=2)
    ap.add_argument('--procs', type=int, default=4)
    ap.add_argument('--threads', type=int, default=250)
    ap.add_argument('--capacity', type=int, default=250)
    ap.add_argument('--rows', type=int, default=2500, help='每个进程处理多少条')
    ap.add_argument('--mean', type=float, default=6.5, help='单条请求均值秒')
    ap.add_argument('--lo', type=float, default=3.0)
    ap.add_argument('--hi', type=float, default=10.0)
    ap.add_argument('--timeout-s', type=float, default=20.0)
    ap.add_argument('--timeout-ratio', type=float, default=0.10)
    args = ap.parse_args()
    LATENCY.update(mean=args.mean, lo=args.lo, hi=args.hi,
                   timeout=args.timeout_s, timeout_ratio=args.timeout_ratio)

    total = args.nodes * args.procs * args.rows
    root = tempfile.mkdtemp(prefix='lease-bench-')
    print(f'节点 {args.nodes} × 进程 {args.procs} × 线程 {args.threads}'
          f'（共 {args.nodes*args.procs*args.threads} 线程）')
    print(f'每进程设备池容量 {args.capacity}，每进程 {args.rows} 条，合计 {total} 条')
    print(f'单条延迟 均值{args.mean}s [{args.lo},{args.hi}]，'
          f'{args.timeout_ratio*100:.0f}% 走 {args.timeout_s}s 超时')
    print(f'工作量目录 {root}\n')

    ctx = mp.get_context('spawn')
    jobs = []
    for node in range(args.nodes):
        for proc in range(args.procs):
            directory = os.path.join(root, f'n{node}-p{proc}')
            jobs.append((node * 100 + proc, args.threads, args.rows, args.capacity,
                         os.path.join(root, 'devices'), directory,
                         {'mean': args.mean, 'lo': args.lo, 'hi': args.hi,
                          'timeout': args.timeout_s, 'timeout_ratio': args.timeout_ratio}))
    started = time.monotonic()
    with ctx.Pool(processes=len(jobs)) as pool:
        results = pool.map(child, jobs)
    elapsed = time.monotonic() - started

    done = 0
    devices = {}
    for node in range(args.nodes):
        for proc in range(args.procs):
            path = Path(root, f'n{node}-p{proc}', 'done.json')
            if path.exists():
                import json
                value = json.loads(path.read_text())
                done += value.get('processed', 0)
                for key, count in (value.get('devices') or {}).items():
                    if isinstance(count, int):
                        devices[key] = devices.get(key, 0) + count
    rate = done / elapsed
    print(f'完成 {done} 条，用时 {elapsed:.1f}s')
    print(f'吞吐 {rate:.1f} 条/秒 = {rate*3600/10000:.1f} 万条/小时')
    print(f'单进程吞吐 {rate/(args.nodes*args.procs):.2f} 条/秒；'
          f'每线程 {rate/(args.nodes*args.procs*args.threads):.3f} 条/秒')
    print(f'进程耗时 min={min(results):.1f}s max={max(results):.1f}s '
          f'median={statistics.median(results):.1f}s')


if __name__ == '__main__':
    main()
