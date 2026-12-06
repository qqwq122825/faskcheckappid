#!/usr/bin/env python3
"""Independent loopback demo and per-thread SOCKS5 CPU tests; no legacy imports."""
import argparse
from dataclasses import asdict
import json
from pathlib import Path
import sys
import time

from ownedlab.engine import Config, Engine, prepare_limits
from ownedlab.mock_server import MockServer
from ownedlab.transport import LoopbackBackend

ROOT = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    bench = sub.add_parser("bench")
    bench.add_argument("--workers", type=int, default=1000)
    bench.add_argument("--tasks", type=int, default=4000)
    bench.add_argument("--latency", type=float, default=1)
    bench.add_argument("--rounds", type=int, default=1)
    bench.add_argument("--data", type=Path, default=ROOT / "data")
    bench.add_argument("--report", type=Path, default=ROOT / "reports/benchmark.json")
    serve = sub.add_parser("serve")
    serve.add_argument("--port", type=int, default=18090)
    proxy = sub.add_parser("proxy-bench", help="单线程补可复用 IP 池，工作线程通过 SOCKS5 访问百度并采样 CPU")
    proxy.add_argument("--workers", type=int, default=4)
    proxy.add_argument("--timeout", type=float, default=10)
    proxy.add_argument("--pool-size", type=int, default=0, help="一次提取数量；0 跟随线程数，正整数无固定上限")
    proxy.add_argument("--pool-refresh-interval", type=float, default=30, help="后台整批更新间隔，秒")
    proxy.add_argument("--pool-warmup-timeout", type=float, default=30, help="初次预热最长等待，秒")
    proxy.add_argument("--report", type=Path, default=ROOT / "reports/proxy-baidu-cpu.json")
    args = parser.parse_args()
    if args.command == "proxy-bench":
        from ownedlab.proxy_bench import run_cli
        return run_cli(args, ROOT)
    if args.command == "serve":
        from ownedlab.web import serve as serve_web
        serve_web(ROOT, args.port)
        return 0
    if not 1 <= args.rounds <= 10:
        parser.error("rounds must be 1..10")
    config = Config(workers=args.workers, tasks=args.tasks,
                    init_parallelism=min(32, args.workers), timeout=10)
    reports = []
    prepare_limits(config.workers)  # The loopback child inherits this limit.
    with MockServer(latency=args.latency) as remote:
        for index in range(args.rounds):
            out = args.data / f"run-{time.time_ns()}"
            engine = Engine(config, args.data / "devices", out,
                            lambda owner: LoopbackBackend(remote.endpoint, owner, config.timeout)).start()
            deadline = time.monotonic() + max(60, args.tasks / args.workers * (args.latency + 1) * 3)
            while not engine.wait(.5):
                if time.monotonic() > deadline:
                    engine.stop()
                    engine.wait(30)
                    raise RuntimeError("Benchmark deadline exceeded")
            value = engine.snapshot()
            value.update(round=index + 1, executor_processes=1,
                         mock_server_processes=1, config=asdict(config),
                         results_path=str(out / "results.jsonl"),
                         cpu_scope="executor process only, mock server excluded",
                         real_account_checks=0, external_proxy_requests=0)
            reports.append(value)
            print(json.dumps({key: value[key] for key in (
                "round", "phase", "ready_workers", "completed", "ok", "failed",
                "registered", "reused", "peak_in_flight", "elapsed_seconds",
                "rows_per_second", "average_cpu_cores", "cpu_seconds_per_1000")}), flush=True)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(reports, indent=2) + "\n")
    return 0 if all(x["phase"] == "completed" and x["failed"] == 0
                    and x["ready_workers"] == args.workers for x in reports) else 1


if __name__ == "__main__":
    raise SystemExit(main())

