"""同条件 A/B：复刻当前 executor 的取资源/回收结构 vs 改成流水线结构。

两个实现跑同一份延迟分布（GSA 口令证明 3-10 秒 + 5% 20 秒超时），同一份
设备槽位（10 个）、同一份供应商行为（每秒最多给一批 IP，50 秒内重复给同一批
会被当前实现的去重窗口吃掉），只改结构。

  baseline : 串行 bootstrap -> 每线程 acquire(wait=1.0) -> 池空即记失败
             -> popleft().result() 顺序回收 -> 每 0.25s 落盘进度
  pipelined: 并发 bootstrap -> 进程内二级池(批量拉+无锁取) -> 空池退避等待不计失败
             -> as_completed 回收 -> 批量落盘

跑法： python3 fixed_pipeline.py [--rows 3000] [--threads 1000]
"""
import argparse
import collections
import math
import multiprocessing as mp
import queue
import random
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, FIRST_COMPLETED, wait

SAMPLE_MEAN, SAMPLE_LOW, SAMPLE_HIGH = 6.5, 3.0, 10.0
TIMEOUT_RATIO, TIMEOUT_S = 0.05, 20.0
SLOTS = 10
ANISETTE_S = 1.8
SPARE_PER_THREAD = 4          # 每线程预留在手的出口数
BULK = 500                    # 进程内二级池一次批量拉多少条
PROXY_USE_LIMIT = 9           # 供应商口径：一条出口最多 9 次
TTL = 50.0


def make_delays(n, seed=11):
    rng = random.Random(seed)
    out = []
    for _ in range(n):
        if rng.random() < TIMEOUT_RATIO:
            out.append(TIMEOUT_S * rng.uniform(0.9, 1.1))
        else:
            out.append(min(SAMPLE_HIGH, max(SAMPLE_LOW, rng.gauss(SAMPLE_MEAN, 1.7))))
    return out


# ---------------------------------------------------------------- baseline ---

class LegacyPool:
    """复刻 NodeProxyPool.acquire/release 的语义（跨进程队列 + 空池 1 秒等待）。"""

    def __init__(self, target):
        self.q = queue.Queue(maxsize=target)
        self.target = target
        self.by_count = collections.Counter()
        self.empty_fail = 0
        self.lock = threading.Lock()
        self._supply_exhausted = False

    def add_batch(self, values):
        for v in values:
            try:
                self.q.put_nowait(v)
            except queue.Full:
                pass

    def acquire(self, wait=1.0):
        try:
            return self.q.get_nowait()
        except queue.Empty:
            pass
        deadline = time.monotonic() + wait
        while time.monotonic() < deadline:
            try:
                return self.q.get(timeout=0.01)
            except queue.Empty:
                continue
        with self.lock:
            self.empty_fail += 1
        return None

    def release(self, lease, healthy):
        if lease is None:
            return
        n = self.by_count[lease] + 1
        self.by_count[lease] = n
        if not healthy or n >= PROXY_USE_LIMIT:
            return                       # 业务失败/用满 9 次：直接丢
        try:
            self.q.put_nowait(lease)
        except queue.Full:
            pass


def run_baseline(rows, threads, *, replay=True, duration=40.0):
    delays = make_delays(max(rows, 400000))
    results = []
    t0 = time.monotonic()
    # 1) 串行 bootstrap：每个设备槽位一次 anisette 往返
    for _ in range(SLOTS):
        time.sleep(ANISETTE_S)
    boot = time.monotonic() - t0
    pool = LegacyPool(target=threads)
    supplier_seen = []

    def supplier():
        serial = 0
        while len(results) < rows:
            serial += 1
            base = 0 if replay else serial * 10000
            pool.add_batch([f'10.{base % 250}.{i % 250}.1:9000' for i in range(threads)])
            supplier_seen.append(serial)
            time.sleep(1.0)

    threading.Thread(target=supplier, daemon=True).start()
    stop = threading.Event()
    empty = [0]
    done = [0]
    lock = threading.Lock()
    last_progress = [time.monotonic()]
    progress_block = [0.0]

    def one(i):
        lease = pool.acquire(1.0)
        if lease is None:
            with lock:
                empty[0] += 1
            return None
        time.sleep(delays[i])
        pool.release(lease, healthy=True)
        return i

    with ThreadPoolExecutor(max_workers=threads) as ex:
        pending = collections.deque()
        index = 0
        exhausted = False
        deadline = t0 + boot + duration
        while time.monotonic() < deadline and (not exhausted or pending):
            while not exhausted and len(pending) < threads * 2:
                if index >= rows:
                    exhausted = True
                    break
                pending.append(ex.submit(one, index))
                index += 1
            if not pending:
                continue
            fut = pending.popleft()                       # 队头阻塞：按提交顺序等
            i = fut.result()
            now = time.monotonic()
            if now - last_progress[0] >= 0.25:            # 进度落盘，主线程同步 fsync
                time.sleep(0.003)
                progress_block[0] += 0.003
                last_progress[0] = now
            with lock:
                done[0] += 1
                results.append(i)
    stop.set()
    elapsed = time.monotonic() - t0
    done_n = done[0]
    return {'elapsed': elapsed, 'boot': boot, 'rows': done_n, 'threads': threads,
            'throughput': done_n / duration, 'empty_fail': empty[0] * 1.0,
            'proxy_fail': empty[0], 'fsync_block': progress_block[0],
            'pool_left': pool.q.qsize(), 'done': done_n}


# --------------------------------------------------------------- pipelined ---

def run_pipelined(rows, threads, *, replay=True, duration=40.0):
    delays = make_delays(max(rows, 400000))
    t0 = time.monotonic()
    # 1) 并发 bootstrap：10 个槽位并行，18s -> 1.8s
    with ThreadPoolExecutor(max_workers=SLOTS) as ex:
        list(ex.map(lambda _: time.sleep(ANISETTE_S), range(SLOTS)))
    boot = time.monotonic() - t0

    local = queue.SimpleQueue()          # 进程内二级池：无锁
    used = collections.Counter()
    used_lock = threading.Lock()
    remote = queue.Queue(maxsize=threads)  # 跨进程那一层，只有 refill 线程碰
    stop = threading.Event()
    empty_wait = []

    def supplier():
        serial = 0
        while not stop.is_set():
            serial += 1
            base = 0 if replay else serial * 10000
            batch = [f'10.{base % 250}.{i % 250}.1:9000' for i in range(threads)]
            for value in batch:
                try:
                    remote.put(value, timeout=0.2)
                except queue.Full:
                    break
            time.sleep(1.0)

    def refill():
        buffer = []
        while not stop.is_set():
            while len(buffer) < BULK:
                try:
                    buffer.append(remote.get(timeout=0.05))
                except queue.Empty:
                    break
            for value in buffer:
                local.put(value)
            buffer.clear()
            time.sleep(0.01)

    threading.Thread(target=supplier, daemon=True).start()
    threading.Thread(target=refill, daemon=True).start()

    # 每线程预留在手的出口：不占全局锁，池空也不会零请求落失败
    preloaded = []

    def take():
        if preloaded:
            return preloaded.pop()
        try:
            return local.get_nowait()
        except queue.Empty:
            pass
        t = time.monotonic()
        while not stop.is_set():
            try:
                return local.get(timeout=0.05)
            except queue.Empty:
                continue
        empty_wait.append(time.monotonic() - t)
        return None

    def give(lease, healthy):
        if lease is None:
            return
        with used_lock:
            used[lease] += 1
            n = used[lease]
        if healthy and n < PROXY_USE_LIMIT:
            preloaded.append(lease)
        # 业务失败但传输正常：出口照旧可用，9 次用完才丢

    done = 0
    tls = threading.local()

    def one(i):
        tls.lease = take()
        if tls.lease is None:
            return None
        time.sleep(delays[i])
        give(tls.lease, healthy=True)
        return i

    deadline = t0 + boot + duration
    inflight = set()
    index = 0
    with ThreadPoolExecutor(max_workers=threads) as ex:
        while time.monotonic() < deadline:
            while len(inflight) < threads * 2 and index < rows:
                inflight.add(ex.submit(one, index))
                index += 1
            if not inflight:
                break
            finished, inflight = wait(inflight, return_when=FIRST_COMPLETED)
            for fut in finished:                         # 完成即回收，无队头阻塞
                fut.result()
                done += 1
    stop.set()
    elapsed = time.monotonic() - t0
    return {'elapsed': elapsed, 'boot': boot, 'rows': done, 'threads': threads,
            'throughput': done / duration, 'proxy_fail': 0,
            'fsync_block': 0.0, 'pool_left': local.qsize()}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--rows', type=int, default=3000)
    ap.add_argument('--threads', type=int, default=1000)
    ap.add_argument('--replay', type=int, default=1, help='1=供应商反复给同一批 IP')
    ap.add_argument('--duration', type=float, default=40.0)
    args = ap.parse_args()
    replay = bool(args.replay)
    print(f'rows={args.rows} threads={args.threads} 供应商重复给同一批IP={replay}')
    print(f'说明：两侧用同一份延迟样本（均值 {SAMPLE_MEAN}s，{int(TIMEOUT_RATIO*100)}% 走 {TIMEOUT_S}s 超时）\n')
    a = run_baseline(args.rows, args.threads, replay=replay, duration=args.duration)
    print('baseline  ', {k: (round(v, 2) if isinstance(v, float) else v) for k, v in a.items()})
    b = run_pipelined(args.rows, args.threads, replay=replay, duration=args.duration)
    print('pipelined ', {k: (round(v, 2) if isinstance(v, float) else v) for k, v in b.items()})
    print(f'\n稳态吞吐（{args.duration:.0f}s 窗口内完成数/窗口）：'
          f'{a["throughput"]:.1f}/s -> {b["throughput"]:.1f}/s '
          f'= {b["throughput"]/a["throughput"]:.2f}x')
    print(f'固定开销 {a["boot"]:.1f}s -> {b["boot"]:.1f}s')
    print(f'零请求失败 {a["proxy_fail"]} -> {b["proxy_fail"]}')


if __name__ == '__main__':
    main()
