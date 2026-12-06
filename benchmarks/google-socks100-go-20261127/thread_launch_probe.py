#!/usr/bin/env python3
"""Safely test how many native Python threads this host can start."""

import argparse
import json
import platform
import resource
import threading
import time


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--threads", type=int, default=3000)
    args = parser.parse_args()
    gate = threading.Event()
    ready_condition = threading.Condition()
    ready = 0
    workers: list[threading.Thread] = []
    launch_error = ""

    def worker() -> None:
        nonlocal ready
        with ready_condition:
            ready += 1
            ready_condition.notify_all()
        gate.wait()

    started = time.perf_counter()
    try:
        for index in range(args.threads):
            thread = threading.Thread(target=worker, name=f"probe-{index}")
            thread.start()
            workers.append(thread)
    except RuntimeError as error:
        launch_error = str(error)

    with ready_condition:
        ready_condition.wait_for(lambda: ready == len(workers), timeout=30)
    all_ready = ready == len(workers)
    held_seconds = time.perf_counter() - started
    usage_while_held = resource.getrusage(resource.RUSAGE_SELF)
    gate.set()
    for thread in workers:
        thread.join()
    total_seconds = time.perf_counter() - started

    print(json.dumps({
        "runtime": f"CPython {platform.python_version()}",
        "requested_threads": args.threads,
        "launched_threads": len(workers),
        "ready_threads": ready,
        "all_launched_threads_ready": all_ready,
        "launch_error": launch_error,
        "threading_stack_size_setting": threading.stack_size(),
        "seconds_to_launch_and_hold": held_seconds,
        "seconds_to_launch_and_join": total_seconds,
        "user_cpu_seconds_while_held": usage_while_held.ru_utime,
        "system_cpu_seconds_while_held": usage_while_held.ru_stime,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
