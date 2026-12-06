#!/usr/bin/env python3
"""Python Requests counterpart to go_local_https3000.go."""

import argparse
import json
import os
import platform
import resource
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


def percentile(values: list[float], fraction: float) -> float:
    return values[round((len(values) - 1) * fraction)]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--urls-file", required=True)
    parser.add_argument("--concurrency", type=int, default=3000)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--payload-bytes", type=int, default=5120)
    args = parser.parse_args()
    urls = json.loads(Path(args.urls_file).read_text())["urls"]
    payload = b"x" * args.payload_bytes
    latencies = [0.0] * args.concurrency
    status_codes = [0] * args.concurrency
    failures = [""] * args.concurrency
    ready = 0
    ready_condition = threading.Condition()
    start_event = threading.Event()

    def request(index: int) -> None:
        nonlocal ready
        with ready_condition:
            ready += 1
            ready_condition.notify_all()
        start_event.wait()
        started = time.perf_counter()
        session = requests.Session()
        session.trust_env = False
        try:
            response = session.post(
                urls[index % len(urls)], data=payload, verify=False,
                headers={"Connection": "close"}, timeout=args.timeout,
            )
            status_codes[index] = response.status_code
            _ = response.content
            response.close()
        except Exception as error:
            message = str(error).lower()
            if "timeout" in message or "timed out" in message:
                failures[index] = "timeout"
            elif "ssl" in message or "tls" in message:
                failures[index] = "TLS failure"
            else:
                failures[index] = "network failure"
        finally:
            session.close()
            latencies[index] = time.perf_counter() - started

    executor = ThreadPoolExecutor(max_workers=args.concurrency, thread_name_prefix="https3000")
    futures = [executor.submit(request, index) for index in range(args.concurrency)]
    with ready_condition:
        ready_condition.wait_for(lambda: ready == args.concurrency)
    before = resource.getrusage(resource.RUSAGE_SELF)
    wall_started = time.perf_counter()
    start_event.set()
    for future in futures:
        future.result()
    wall = time.perf_counter() - wall_started
    after = resource.getrusage(resource.RUSAGE_SELF)
    executor.shutdown(wait=True)

    endpoint_stats = [
        {"index": index + 1, "requests": 0, "successes": 0, "failures": 0}
        for index in range(len(urls))
    ]
    status_counts: dict[str, int] = {}
    failure_counts: dict[str, int] = {}
    successes = 0
    failure_total = 0
    for index, code in enumerate(status_codes):
        stat = endpoint_stats[index % len(urls)]
        stat["requests"] += 1
        if failures[index]:
            failure_total += 1
            stat["failures"] += 1
            failure_counts[failures[index]] = failure_counts.get(failures[index], 0) + 1
        else:
            status_counts[str(code)] = status_counts.get(str(code), 0) + 1
            if code == 200:
                successes += 1
                stat["successes"] += 1
            else:
                failure_total += 1
                stat["failures"] += 1
    latencies.sort()
    user_cpu = after.ru_utime - before.ru_utime
    system_cpu = after.ru_stime - before.ru_stime
    total_cpu = user_cpu + system_cpu
    logical_cpus = os.cpu_count() or 1
    print(json.dumps({
        "runtime": f"CPython {platform.python_version()}",
        "libraries": f"requests {requests.__version__} / urllib3 {urllib3.__version__}",
        "worker_model": "native threads",
        "concurrency": args.concurrency, "listeners": len(urls),
        "request_bytes": args.payload_bytes, "response_bytes": 5120,
        "tls": "TLS 1.3 server / verified disabled for local ephemeral certificate",
        "keep_alive": False,
        "successes": successes, "failures": failure_total,
        "status_counts": status_counts, "failure_counts": failure_counts,
        "endpoint_stats": endpoint_stats,
        "wall_seconds": wall, "user_cpu_seconds": user_cpu,
        "system_cpu_seconds": system_cpu, "total_cpu_seconds": total_cpu,
        "cpu_ms_per_request": total_cpu / args.concurrency * 1000,
        "average_cores_used": total_cpu / wall,
        "host_cpu_capacity_percent": total_cpu / wall / logical_cpus * 100,
        "requests_per_second": args.concurrency / wall,
        "latency_p50_ms": percentile(latencies, .50) * 1000,
        "latency_p95_ms": percentile(latencies, .95) * 1000,
        "latency_p99_ms": percentile(latencies, .99) * 1000,
        "latency_max_ms": latencies[-1] * 1000,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
