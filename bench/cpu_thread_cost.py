"""测「线程数本身吃多少 CPU」：区分有效计算与调度开销。

三档配置，做同样的活（每轮 sleep 1s + 3ms CPU，约等于一次 GSA 请求的 SRP 成本）：
  250t x 4p = 1000 线程（生产配置）
  100t x 4p =  400 线程
   25t x 4p =  100 线程

输出：实际 CPU 秒 / 可用 CPU 秒（= 有效计算 + 调度开销），以及"理论上只需要多少"。
"""
import multiprocessing as mp
import os
import sys
import threading
import time

DURATION = 20.0
CPU_WORK_MS = 3.0
SLEEP_S = 1.0


def busy(ms):
    """等价于一次 SRP：约 3 ms 的纯计算，持 GIL。"""
    end = time.perf_counter() + ms / 1000.0
    total = 0
    while time.perf_counter() < end:
        total += sum(range(64))
    return total


def worker(stop, counter, lock, work):
    while not stop.is_set():
        if work:
            busy(CPU_WORK_MS)
        time.sleep(SLEEP_S)
        with lock:
            counter.value += 1


def child(threads, work, stop, counter, lock, started_flag):
    threads_list = [threading.Thread(target=worker, args=(stop, counter, lock, work), daemon=True)
                    for _ in range(threads)]
    for thread in threads_list:
        thread.start()
    started_flag.value = 1
    while not stop.is_set():
        time.sleep(0.1)


def main():
    for work in (False, True):
        for threads in (250, 100, 25):
            ctx = mp.get_context('spawn')
            stop = ctx.Event()
            counter = ctx.Value('q', 0)
            lock = ctx.Lock()
            flags = [ctx.Value('i', 0) for _ in range(4)]
            procs = [ctx.Process(target=child, args=(threads, work, stop, counter, lock, flags[i]))
                     for i in range(4)]
            t0 = time.perf_counter()
            for proc in procs:
                proc.start()
            while not all(flag.value == 1 for flag in flags):
                time.sleep(0.01)
            import psutil
            handles = [psutil.Process(proc.pid) for proc in procs]
            time.sleep(DURATION)
            wall = time.perf_counter() - t0
            child_cpu = 0.0
            for handle in handles:
                try:
                    times = handle.cpu_times()
                    child_cpu += times.user + times.system
                except psutil.Error:
                    pass
            stop.set()
            for proc in procs:
                proc.join(3)
                if proc.is_alive():
                    proc.terminate()
            cycles = counter.value
            cores = os.cpu_count()
            avail = DURATION * cores
            need = cycles * (CPU_WORK_MS / 1000.0) if work else 0.0
            print(f'{"有计算" if work else "纯sleep"} {threads:>3}t×4p={threads*4:>4}线程 | '
                  f'轮次 {cycles:>6} | 子进程CPU {child_cpu:6.2f}s / 可用 {avail:.0f}s '
                  f'= {child_cpu/avail*100:5.1f}% | 有效计算只需 {need:5.2f}s '
                  f'({need/avail*100:.2f}%) | 开销倍数 '
                  f'{(child_cpu/need if need else float("inf")):5.1f}×')
    print(f'\n单核基准：一次 {CPU_WORK_MS}ms 计算在 {os.cpu_count()} 核机器上的理论 CPU 占用')


if __name__ == '__main__':
    main()
