"""真跑 cluster-lab 的 NodeProxyPool：100 线程抢一个跨进程池，量出代理供给上限。

复刻 _execute_auth_unit 的取用节奏：
  acquire(wait=1.0) -> 验证（sleep V）-> release(healthy = http==200)
supplier 复刻 proxy_supplier_loop：每 1.0s 拉一次，count = min(1000, max(target/ttl, target-fresh))。

用法：
  python3 proxy_pool_bench.py --mode mixed   # 60% 非 200（密码错误），供应商每次给新 IP
  python3 proxy_pool_bench.py --mode replay  # 供应商反复返回同一批 IP（真实供应商常见）
  python3 proxy_pool_bench.py --mode ok      # 全 200，供应商给新 IP（理想上限）
"""
import argparse
import math
import multiprocessing
import multiprocessing as mp
import os
import random
import statistics
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, 'cluster-lab'))

from clusterlab.executor import NodeProxyPool, PROXY_FETCH_LIMIT  # noqa: E402

MODE = 'mixed'
VERIFY = 6.0
TTL = 50.0
CONCURRENCY = 100          # 一个节点：4 进程 x 25 线程
DURATION = 30.0

_supplier_state = {'serial': 0, 'mode': 'mixed'}
SHARED = {}          # 由父进程填充的跨进程参数
_exit_counter = multiprocessing.Value('q', 0)


def mock_fetcher(api_url, count, scheme=None):
    """模拟供应商 API：返回 count 条出口。replay 模式下反复返回同一批。"""
    time.sleep(0.30)                       # 真实供应商 200-800ms
    with _exit_counter.get_lock():
        _exit_counter.value += 1
        serial = _exit_counter.value
    base = 0 if _supplier_state['mode'] == 'replay' else serial * 10000
    return [f'http://10.{base % 250}.{(base // 250 + i) % 250}.{(i % 250) + 1}:{9000 + i % 500}'
            for i in range(count)]


def supplier(pool, stop):
    next_tick = time.monotonic()
    while not stop.is_set():
        if stop.wait(max(0.0, next_tick - time.monotonic())):
            return
        pool.refill.clear()
        need = pool.target - pool.snapshot()['fresh']
        batch = max(1, math.ceil(pool.target / pool.ttl))
        count = min(PROXY_FETCH_LIMIT, max(batch, need))
        t0 = time.monotonic()
        try:
            values = list(mock_fetcher('', count))
            pool.add_fresh(values)
            pool.note_fetch((time.monotonic() - t0) * 1000)
        except Exception:                                       # noqa: BLE001
            pool.note_fetch((time.monotonic() - t0) * 1000, error=True)
        next_tick += 1.0
        now = time.monotonic()
        if next_tick < now:
            next_tick = now


def worker(idx, pool, stop, out, acc, verify_v, mode_v):
    rng = random.Random(idx * 7919)
    done = 0
    empty = 0
    waits = []
    while not stop.is_set():
        t0 = time.monotonic()
        lease = pool.acquire(wait=1.0)
        waited = time.monotonic() - t0
        if lease is None:
            empty += 1
            acc['empty'] += 1
            acc['empty_wait'] += waited
            continue
        waits.append(waited)
        # 真实节奏：GSA 一次口令证明 3-10 秒
        time.sleep(verify_v.value * rng.uniform(0.5, 1.6))
        http = 200
        if mode_v.value == 1:
            # 密码错误/锁定在 GSA 上是业务码 + HTTP 非 200；这里按真实分布给 60% 非 200
            http = 200 if rng.random() < 0.40 else rng.choice((330, 401, 403, 503))
        pool.release(lease, healthy=(http == 200))
        done += 1
        acc['ok'] += 1
    acc['ok'] -= 0
    acc['empty'] += empty
    acc['waits'] += waits


def child(args):
    idx0, workers, pool, stop, sink, verify_v, mode_v = args
    acc = {'ok': 0, 'empty': 0, 'empty_wait': 0.0, 'waits': []}
    for i in range(workers):
        threading.Thread(target=worker, args=(idx0 + i, pool, stop, None, acc, verify_v, mode_v),
                         daemon=True).start()
    while not stop.is_set():
        time.sleep(0.2)
    with sink['ok'].get_lock():
        sink['ok'].value += acc['ok']
    with sink['empty'].get_lock():
        sink['empty'].value += acc['empty']
    with sink['wsum'].get_lock():
        sink['wsum'].value += float(sum(acc['waits']))
    with sink['wn'].get_lock():
        sink['wn'].value += len(acc['waits'])
    with sink['wmax'].get_lock():
        sink['wmax'].value = max(sink['wmax'].value, max(acc['waits'] or [0]))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--mode', default='mixed', choices=('mixed', 'replay', 'ok'))
    ap.add_argument('--duration', type=float, default=DURATION)
    ap.add_argument('--conc', type=int, default=CONCURRENCY)
    ap.add_argument('--verify', type=float, default=6.0)
    ap.add_argument('--target', type=int, default=0, help='覆盖池目标（0=跟随并发）')
    args = ap.parse_args()
    _supplier_state['mode'] = args.mode

    ctx = mp.get_context('spawn')
    SHARED['verify'] = ctx.Value('d', args.verify)
    SHARED['mode'] = ctx.Value('i', {'ok': 0, 'mixed': 1, 'replay': 2}[args.mode])
    stop = ctx.Event()
    target = args.target or args.conc
    pool = NodeProxyPool(ctx, args.conc, ttl=TTL, target=target)
    print(f'mode={args.mode} concurrency={args.conc} pool_target={pool.target} '
          f'low_water={pool.low_water} ttl={TTL}s verify={args.verify}s')

    sink = {'ok': ctx.Value('q', 0), 'empty': ctx.Value('q', 0), 'wsum': ctx.Value('d', 0.0),
            'wn': ctx.Value('q', 0), 'wmax': ctx.Value('d', 0.0)}
    sup = threading.Thread(target=supplier, args=(pool, stop), daemon=True)
    sup.start()
    procs = []
    for p in range(4):
        proc = ctx.Process(target=child, args=((p * (args.conc // 4), args.conc // 4, pool, stop, sink,
                                                SHARED['verify'], SHARED['mode']),))
        proc.start()
        procs.append(proc)

    t_start = time.monotonic()
    samples = []
    while time.monotonic() - t_start < args.duration:
        time.sleep(2.0)
        s = pool.snapshot()
        samples.append(s)
        el = time.monotonic() - t_start
        print(f'  t={el:5.1f}s available={s["available"]:4d} fresh={s["fresh"]:4d} '
              f'reusable={s["reusable"]:4d} fetched={s["fetched"]:6d} dup={s["duplicates"]:5d} '
              f'discarded={s["discarded"]:5d} waits={s["waits"]:5d} '
              f'fetch_ms={s["last_fetch_ms"]:.0f}')
    elapsed = time.monotonic() - t_start
    stop.set()
    for proc in procs:
        proc.join(3)
        if proc.is_alive():
            proc.terminate()
    snap = pool.snapshot()

    total_ok = sink['ok'].value
    total_empty = sink['empty'].value
    wn = sink['wn'].value
    wsum = sink['wsum'].value
    wmax = sink['wmax'].value
    print('\n=== 结果 ===')
    print(f'实际耗时 {elapsed:.1f}s  成功请求 {total_ok}  池空失败 {total_empty}')
    print(f'吞吐 {total_ok/elapsed:.1f} 条/秒  （{total_ok/elapsed*3600:.0f} 条/小时）')
    if wn:
        print(f'acquire 等待 均值={wsum/wn*1000:.1f}ms max={wmax*1000:.0f}ms 样本={wn}')
    print(f'池统计 {snap}')
    print(f'理论天花板 = 池内可用出口 / 单条占用时间 = {snap["available"]}/{VERIFY}s')


if __name__ == '__main__':
    main()
