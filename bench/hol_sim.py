"""用递推模拟复刻 _execute_auth_unit 的结果回收结构，量化三件事：

1. HOL 队头阻塞：`pending.popleft().result()` 按提交顺序等待，
   窗口固定 2W；一个慢任务让主线程停住，窗口不释放 → worker 空转。
2. 每片固定开销：开头串行 bootstrap 所有设备槽位（每槽一次 anisette 往返）。
3. 片长：rows 越小，固定开销占比越高。

延迟分布按真实 GSA 口令证明：均值 6.5s，中位数 6s，另有 5% 超时 20s。
"""
import heapq
import math
import random
import statistics
from dataclasses import dataclass


@dataclass
class Config:
    threads: int = 25
    rows: int = 250
    window: float = 2.0          # pending 上限 = window * threads
    bootstrap_slots: int = 10
    anisette_s: float = 1.8      # 每槽一次 anisette 往返（首次 2.5s，30s 内命中 0）
    timeout_ratio: float = 0.05
    timeout_s: float = 20.0
    progress_every: float = 0.25
    progress_ms: float = 3.0     # 每次 atomic_json 的 fsync 阻塞主线程
    seed: int = 7


def delays(n, cfg, rng):
    out = []
    for _ in range(n):
        if rng.random() < cfg.timeout_ratio:
            out.append(cfg.timeout_s * rng.uniform(0.9, 1.1))
        else:
            # 3-10s 的右偏分布
            out.append(min(10.0, max(3.0, rng.gauss(6.0, 1.7))))
    return out


def simulate(cfg: Config, *, hol=True, bootstrap=True):
    rng = random.Random(cfg.seed)
    n = cfg.rows
    lat = delays(n, cfg, rng)
    w = cfg.threads
    cap = int(cfg.window * w)

    boot = cfg.bootstrap_slots * cfg.anisette_s if bootstrap else 0.0
    t = boot                      # 主线程时间轴：bootstrap 在派发之前串行完成
    free = [0.0] * w              # 每个 worker 的空闲时间
    submitted = released = 0
    submit_at = [0.0] * n
    finish_at = [0.0] * n
    release_at = [0.0] * n
    last_progress = t
    progress_cost = 0.0

    while released < n:
        # 1) 在窗口与 worker 都允许时继续提交
        while submitted < n and submitted - released < cap:
            k = min(range(w), key=lambda i: free[i])
            start = free[k]
            submit_at[submitted] = start
            finish_at[submitted] = start + lat[submitted]
            free[k] = finish_at[submitted]
            submitted += 1
        # 2) 主线程回收：HOL 模式必须等最早提交的那个
        if hol:
            done = finish_at[released]
        else:
            done = min(finish_at[released:submitted])
        t = max(t, done)
        release_at[released] = t
        released += 1
        # 3) 进度落盘按时间触发，落在主线程上
        if t - last_progress >= cfg.progress_every:
            cost = cfg.progress_ms / 1000.0
            t += cost
            last_progress = t
            progress_cost += cost

    makespan = t
    busy = sum(lat)
    return {
        'makespan': makespan,
        'boot': boot,
        'exec': makespan - boot,
        'throughput': n / makespan,
        'rows_per_s_exec': n / max(1e-9, makespan - boot),
        'util': busy / (w * max(1e-9, makespan - boot)),
        'progress_cost': progress_cost,
        'p50': statistics.median(lat),
        'mean': statistics.fmean(lat),
    }


def table():
    print('== A. HOL 队头阻塞（同参数，只改回收顺序；已扣掉 bootstrap）==')
    print(f'{"线程":>5} {"片长":>6} {"HOL耗时":>9} {"乱序耗时":>9} {"HOL吞吐":>9} {"理想吞吐":>9} {"worker空闲":>9}')
    for threads in (25, 100, 250, 1000):
        for rows in (250, 1000, 10000):
            cfg = Config(threads=threads, rows=rows)
            a = simulate(cfg, hol=True, bootstrap=False)
            b = simulate(cfg, hol=False, bootstrap=False)
            ideal = threads / a['mean']
            print(f'{threads:>5} {rows:>6} {a["makespan"]:>8.1f}s {b["makespan"]:>8.1f}s '
                  f'{a["rows_per_s_exec"]:>8.1f}/s {ideal:>8.1f}/s {(1-a["util"])*100:>8.1f}%')
    print()
    print('== B. 每片固定开销：bootstrap 串行初始化 10 个设备槽位 ==')
    print(f'{"线程":>5} {"片长":>6} {"boot":>7} {"执行":>8} {"总耗时":>8} {"有效吞吐":>9} {"固定开销占比":>12}')
    for threads in (25, 250):
        for rows in (250, 1000, 5000, 10000, 100000):
            cfg = Config(threads=threads, rows=rows)
            r = simulate(cfg, hol=True, bootstrap=True)
            share = r['boot'] / r['makespan'] * 100
            print(f'{threads:>5} {rows:>6} {r["boot"]:>6.1f}s {r["exec"]:>7.1f}s '
                  f'{r["makespan"]:>7.1f}s {r["throughput"]:>8.1f}/s {share:>11.1f}%')
    print()
    print('== C. 与截图对照：2 节点 x 4 进程 x 250 线程，100,046 条，实测 25.5 条/秒 ==')
    cfg = Config(threads=250, rows=10000, bootstrap_slots=10)
    r = simulate(cfg, hol=True, bootstrap=True)
    print(f'  单片 1 万条、250 线程：{r["throughput"]:.1f} 条/秒，bootstrap 占 {r["boot"]/r["makespan"]*100:.1f}%')
    print(f'  8 进程并行、每进程 250 线程 -> 理论 {8*250/r["mean"]:.0f} 条/秒；'
          f'实测 25.5 条/秒 = 理论值的 {25.5/(8*250/r["mean"])*100:.0f}%')


if __name__ == '__main__':
    table()
