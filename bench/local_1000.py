"""本地 1000 任务压测：复刻「4 核 4G 上 2 进程 × 50 线程也 CPU 100%」的现象。

真跑线程池、真的烧 CPU（TLS 用 busy loop 模拟）、真的按日志里的分布等待网络。
可切换的四个开关就是候选病因，逐个关掉看 CPU 掉多少：

  --lease-scan N   每次找设备扫几个槽位（现状：整表扫 overflow，实测 186μs/次）
  --debug-probe    失败时是否额外发 ipify 探活（现状：开，201 次/44 秒）
  --bad-proxy      坏出口占比（实测 38.8%）
  --budget        单请求总预算秒（现状：每段 8 秒，实际 33 秒才结束）

用法：
  python3 local_1000.py --processes 2 --threads 50            # 复刻现状
  python3 local_1000.py --processes 2 --threads 50 --fixed    # 全部修好
"""
import argparse
import multiprocessing as mp
import os
import random
import statistics
import sys
import threading
import time

# 从 proxy-debug.jsonl 提取的真实分布（毫秒）
GOOD_MS = {'p50': 11560, 'p90': 35345}          # request_ms
BAD_EXIT_MS = 33000                              # timeout_attempt p90
LEASE_TRY_US = 186                               # try_acquire 实测 p50
TLS_CPU_MS = 8.2                                 # 单次 TLS 握手 CPU
PROBE_CPU_MS = 1.2
PROBE_SECONDS = 4.0
SCALE = 0.12                                     # 网络等待压缩比（CPU 不压缩）

CFG = {}


def burn(ms):
    """可控的 CPU 消耗，等价于 TLS/SOCKS/JSON 处理。"""
    end = time.perf_counter() + ms / 1000.0
    acc = 0
    while time.perf_counter() < end:
        acc += sum(range(32))
    return acc


def one_task(rng, stats, lock):
    cpu = 0.0
    waited = 0.0

    # 1) 找设备：现状是整表扫描，每次 try_acquire 186us
    scans = CFG['lease_scan']
    if scans:
        used = scans * LEASE_TRY_US / 1e6 * CFG['lease_contention']
        cpu += used
        if CFG['lease_sleeps']:
            waited += 0.05 * CFG['lease_contention']

    # 2) 取代理
    waited += rng.uniform(0.05, 0.6) * SCALE

    # 3) 一次 GSA 请求：两次 TLS + 网络等待
    cpu += TLS_CPU_MS * 2 / 1000.0
    bad = rng.random() < CFG['bad_proxy']
    if bad:
        waited += (BAD_EXIT_MS if not CFG['budget'] else min(BAD_EXIT_MS, CFG['budget'] * 1000)) / 1000.0 * SCALE
        if CFG['debug_probe']:
            cpu += PROBE_CPU_MS / 1000.0
            waited += PROBE_SECONDS * SCALE
        ok = False
    else:
        waited += rng.uniform(GOOD_MS['p50'] * 0.6, GOOD_MS['p90']) / 1000.0 * SCALE
        ok = True

    if not ok and CFG['retry']:
        cpu += TLS_CPU_MS * 2 / 1000.0
        if rng.random() < CFG['bad_proxy'] * 0.3:
            waited += (BAD_EXIT_MS if not CFG['budget'] else min(BAD_EXIT_MS, CFG['budget'] * 1000)) / 1000.0 * SCALE
        else:
            waited += rng.uniform(GOOD_MS['p50'] * 0.6, GOOD_MS['p90']) / 1000.0 * SCALE
            ok = True

    if waited:
        time.sleep(waited)
    with lock:
        stats['done'] += 1
        stats['cpu'] += cpu
        stats['ok'] += 1 if ok else 0


def worker(seed, tasks, stats, lock):
    rng = random.Random(seed)
    for _ in range(tasks):
        one_task(rng, stats, lock)


def child(args):
    count, threads, seed, config = args
    CFG.clear(); CFG.update(config)
    per = max(1, count // threads)
    lock = threading.Lock()
    stats = {'done': 0, 'cpu': 0.0, 'ok': 0}
    cs = mp.get_context('spawn')
    counter = cs.Value('q', 0)
    cpu_v = cs.Value('d', 0.0)
    ok_v = cs.Value('q', 0)

    def run_thread(s):
        rng = random.Random(s)
        local_cpu = 0.0
        local_ok = 0
        for _ in range(per):
            before = time.process_time()
            ok = _task(rng)
            local_cpu += time.process_time() - before
            local_ok += 1 if ok else 0
        with counter.get_lock():
            counter.value += per
            ok_v.value += local_ok
        with cpu_v.get_lock():
            cpu_v.value += local_cpu

    ts = [threading.Thread(target=run_thread, args=(seed + i,)) for i in range(threads)]
    t0 = time.perf_counter()
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    return (counter.value, cpu_v.value, ok_v.value, time.perf_counter() - t0)


def _task(rng):
    cpu = 0.0
    waited = 0.0
    scans = CFG['lease_scan']
    if scans:
        cpu += scans * LEASE_TRY_US / 1e6 * CFG['lease_contention']
        if CFG['lease_sleeps']:
            waited += 0.05 * CFG['lease_contention']
    waited += rng.uniform(0.05, 0.6) * SCALE
    cpu += TLS_CPU_MS * 2 / 1000.0
    bad = rng.random() < CFG['bad_proxy']
    if bad:
        cap = BAD_EXIT_MS if not CFG['budget'] else min(BAD_EXIT_MS, CFG['budget'] * 1000)
        waited += cap / 1000.0 * SCALE
        if CFG['debug_probe']:
            cpu += PROBE_CPU_MS / 1000.0
            waited += PROBE_SECONDS * SCALE
        ok = False
    else:
        waited += rng.uniform(GOOD_MS['p50'] * 0.6, GOOD_MS['p90']) / 1000.0 * SCALE
        ok = True
    if not ok and CFG['retry']:
        cpu += TLS_CPU_MS * 2 / 1000.0
        if rng.random() < CFG['bad_proxy'] * 0.3:
            cap = BAD_EXIT_MS if not CFG['budget'] else min(BAD_EXIT_MS, CFG['budget'] * 1000)
            waited += cap / 1000.0 * SCALE
        else:
            waited += rng.uniform(GOOD_MS['p50'] * 0.6, GOOD_MS['p90']) / 1000.0 * SCALE
            ok = True
    if cpu:
        burn(cpu * 1000)
    if waited:
        time.sleep(waited)
    return ok


def run(label, processes, threads, **overrides):
    CFG.clear()
    CFG.update({'lease_scan': 100, 'lease_contention': 1.0, 'lease_sleeps': True,
                'debug_probe': True, 'bad_proxy': 0.388, 'budget': 0, 'retry': False})
    CFG.update(overrides)
    total = 1000
    per_process = total // processes
    ctx = mp.get_context('spawn')
    started = time.perf_counter()
    with ctx.Pool(processes) as pool:
        rows = pool.map(child, [(per_process, threads, i * 1000, dict(CFG))
                                for i in range(processes)])
    wall = time.perf_counter() - started
    done = sum(r[0] for r in rows)
    cpu = sum(r[1] for r in rows)
    ok = sum(r[2] for r in rows)
    cores = os.cpu_count()
    print(f'{label:<34} {processes}p×{threads}t={processes*threads:>3}并发 | '
          f'{done:>4} 条 / {wall:6.1f}s = {done/wall:6.1f} 条/秒 | '
          f'CPU {cpu:6.2f}s = {cpu/wall:5.2f} 核 | 成功 {ok/done*100:5.1f}%')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--processes', type=int, default=2)
    ap.add_argument('--threads', type=int, default=50)
    ap.add_argument('--fixed', action='store_true')
    args = ap.parse_args()
    print(f'本机 {os.cpu_count()} 核；1000 任务；网络等待压缩 {SCALE}×，CPU 消耗不压缩')
    print(f'目标机器 4 核 4G —— 看"CPU 核数"这一列，>4 就是打满了\n')
    p, t = args.processes, args.threads
    run('现状：整表扫设备+debug探活+坏代理', p, t)
    run('只关 debug 探活', p, t, debug_probe=False)
    run('只修设备扫描（整表→2 个槽位）', p, t, lease_scan=2)
    run('修扫描+关探活', p, t, lease_scan=2, debug_probe=False)
    run('再加总预算 12 秒', p, t, lease_scan=2, debug_probe=False, budget=12)
    run('再加代理预检（坏货 3.8%）', p, t, lease_scan=2, debug_probe=False, budget=12, bad_proxy=0.038)
    run('全修 + 重试一次', p, t, lease_scan=2, debug_probe=False, budget=12, bad_proxy=0.038, retry=True)
    run('全修 + 100 线程', 2, 100, lease_scan=2, debug_probe=False, budget=12, bad_proxy=0.038, retry=True)


if __name__ == '__main__':
    main()
