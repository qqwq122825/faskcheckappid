#!/usr/bin/env python3
"""100-way HTTPS burst through a SOCKS5 pool, matching google_socks100.go."""

from __future__ import annotations

import argparse
import json
import os
import platform
import resource
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests
import urllib3


def read_proxies(path: str) -> list[str]:
    proxies = [line.strip() for line in Path(path).read_text().splitlines() if line.strip()]
    if not proxies:
        raise ValueError("proxy file is empty")
    for index, proxy in enumerate(proxies, 1):
        host, separator, port = proxy.rpartition(":")
        if not separator or not host or not port.isdigit() or not 1 <= int(port) <= 65535:
            raise ValueError(f"invalid proxy line {index}")
    return proxies


def percentile(sorted_values: list[float], fraction: float) -> float:
    index = round((len(sorted_values) - 1) * fraction)
    return sorted_values[min(index, len(sorted_values) - 1)]


def cpu_usage() -> tuple[float, float]:
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return usage.ru_utime, usage.ru_stime


def classify_error(message: str) -> str:
    lowered = message.lower()
    if "timeout" in lowered or "timed out" in lowered:
        return "timeout"
    if "socks" in lowered:
        return "SOCKS5 handshake/connect failure"
    if "ssl" in lowered or "tls" in lowered:
        return "TLS failure"
    return "network failure"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--proxy-file", required=True)
    parser.add_argument("--target", default="https://www.google.com/generate_204")
    parser.add_argument("--concurrency", type=int, default=100)
    parser.add_argument("--request-timeout", type=float, default=30.0)
    args = parser.parse_args()
    if args.concurrency < 1:
        raise SystemExit("--concurrency must be positive")
    proxies = read_proxies(args.proxy_file)

    latencies = [0.0] * args.concurrency
    status_codes = [0] * args.concurrency
    errors = [""] * args.concurrency
    proxy_indexes = [index % len(proxies) for index in range(args.concurrency)]
    ready = 0
    ready_condition = threading.Condition()
    start_event = threading.Event()

    def request(index: int) -> None:
        nonlocal ready
        proxy_index = proxy_indexes[index]
        with ready_condition:
            ready += 1
            ready_condition.notify_all()
        start_event.wait()
        started = time.perf_counter()
        session = requests.Session()
        session.trust_env = False
        proxy_url = f"socks5h://{proxies[proxy_index]}"
        session.proxies.update({"http": proxy_url, "https": proxy_url})
        try:
            response = session.get(
                args.target,
                headers={"Connection": "close"},
                timeout=(min(15.0, args.request_timeout), args.request_timeout),
            )
            status_codes[index] = response.status_code
            _ = response.content
            response.close()
        except Exception as error:  # requests exposes several transport subclasses.
            errors[index] = classify_error(str(error))
        finally:
            session.close()
            latencies[index] = time.perf_counter() - started

    executor = ThreadPoolExecutor(max_workers=args.concurrency, thread_name_prefix="https")
    futures = [executor.submit(request, index) for index in range(args.concurrency)]
    with ready_condition:
        ready_condition.wait_for(lambda: ready == args.concurrency)
    user_before, system_before = cpu_usage()
    wall_started = time.perf_counter()
    start_event.set()
    for future in futures:
        future.result()
    wall_seconds = time.perf_counter() - wall_started
    user_after, system_after = cpu_usage()
    executor.shutdown(wait=True)

    proxy_stats = [
        {"index": index + 1, "requests": 0, "successes": 0, "failures": 0}
        for index in range(len(proxies))
    ]
    status_counts: dict[str, int] = {}
    successes = 0
    failures = 0
    failure_examples: list[str] = []
    for index, status_code in enumerate(status_codes):
        stat = proxy_stats[proxy_indexes[index]]
        stat["requests"] += 1
        if errors[index]:
            failures += 1
            stat["failures"] += 1
            if len(failure_examples) < 5:
                failure_examples.append(errors[index])
        else:
            status_counts[str(status_code)] = status_counts.get(str(status_code), 0) + 1
            if status_code == 204:
                successes += 1
                stat["successes"] += 1
            else:
                failures += 1
                stat["failures"] += 1

    user_cpu = user_after - user_before
    system_cpu = system_after - system_before
    total_cpu = user_cpu + system_cpu
    sorted_latencies = sorted(latencies)
    logical_cpus = os.cpu_count() or 1
    output = {
        "benchmark": f"{args.concurrency} concurrent HTTPS requests to Google through a SOCKS5 pool",
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "target": args.target,
        "runtime": f"CPython {platform.python_version()}",
        "requests_version": requests.__version__,
        "urllib3_version": urllib3.__version__,
        "platform": platform.platform(),
        "logical_cpus": logical_cpus,
        "concurrency": args.concurrency,
        "worker_model": "100 native threads",
        "proxy_protocol": "SOCKS5 with remote DNS",
        "proxy_count": len(proxies),
        "keep_alive": False,
        "successes": successes,
        "failures": failures,
        "status_counts": status_counts,
        "proxy_stats": proxy_stats,
        "wall_seconds": wall_seconds,
        "user_cpu_seconds": user_cpu,
        "system_cpu_seconds": system_cpu,
        "total_cpu_seconds": total_cpu,
        "cpu_seconds_per_request": total_cpu / args.concurrency,
        "average_cores_used": total_cpu / wall_seconds,
        "host_cpu_capacity_percent": total_cpu / wall_seconds / logical_cpus * 100,
        "requests_per_second": args.concurrency / wall_seconds,
        "latency_p50_ms": percentile(sorted_latencies, 0.50) * 1000,
        "latency_p95_ms": percentile(sorted_latencies, 0.95) * 1000,
        "latency_p99_ms": percentile(sorted_latencies, 0.99) * 1000,
        "latency_max_ms": sorted_latencies[-1] * 1000,
        "failure_examples": failure_examples,
    }
    print(json.dumps(output, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
