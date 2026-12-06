"""Blocking worker actors, lifetime device/connection ownership, batched events."""
from collections import Counter, deque
from dataclasses import dataclass
import json
import os
from pathlib import Path
import queue
import resource
import sys
import threading
import time

from .storage import DeviceFile

_END = object()


def prepare_limits(workers):
    """Raise only this process's soft descriptor limit, within the hard limit."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    needed = workers * 4 + 256
    if soft < needed:
        target = needed if hard == resource.RLIM_INFINITY else min(needed, hard)
        resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
        if target < needed:
            raise RuntimeError("File descriptor hard limit is too low for requested workers")


@dataclass(frozen=True)
class Config:
    workers: int = 1000
    tasks: int = 4000
    init_parallelism: int = 32
    timeout: float = 5.0

    def __post_init__(self):
        if not 1 <= self.workers <= 1000 or not 1 <= self.tasks <= 1000000:
            raise ValueError("workers must be 1..1000; tasks must be 1..1000000")
        if not 1 <= self.init_parallelism <= self.workers or not .1 <= self.timeout <= 30:
            raise ValueError("Invalid initialization concurrency or timeout")


class Engine:
    def __init__(self, config, device_directory, output_directory, backend_factory):
        self.config = config
        self.devices, self.output = Path(device_directory), Path(output_directory)
        self.factory = backend_factory
        self.output.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.tasks = queue.Queue(maxsize=config.workers * 2)
        self.events = queue.Queue(maxsize=max(256, config.workers * 4))
        self.cancel = threading.Event()
        self.finished = threading.Event()
        self.writer_dead = threading.Event()
        self.sample_stop = threading.Event()
        self.initialized = threading.Event()
        self.init_lock = threading.Lock()  # Startup only, never in task execution.
        self.init_remaining, self.ready_workers = config.workers, 0
        self.init_gate = threading.BoundedSemaphore(config.init_parallelism)
        self.metrics_lock = threading.Lock()  # One batched collector and snapshot readers.
        self.metrics = dict(phase="idle", requested_workers=config.workers,
                            total=config.tasks, ready_workers=0, live_workers=0,
                            registered=0, reused=0, init_failed=0, completed=0,
                            ok=0, failed=0, in_flight=0, peak_in_flight=0,
                            task_wall_ms=0., task_cpu_ms=0., statuses={})
        self.samples = deque(maxlen=120)
        self.worker_threads = []
        self.manager = None
        self.started_wall = self.started_cpu = None
        self.final_wall = self.final_cpu = None
        self.writer_error = None

    def start(self):
        if self.manager is not None:
            raise RuntimeError("Engine instances are single-use")
        prepare_limits(self.config.workers)
        self.started_wall, self.started_cpu = time.monotonic(), time.process_time()
        self.metrics["phase"] = "starting"
        self.manager = threading.Thread(target=self._manage, name="owner-supervisor")
        self.manager.start()
        return self

    def stop(self):
        self.cancel.set()

    def wait(self, timeout=None):
        return self.finished.wait(timeout)

    def snapshot(self):
        with self.metrics_lock:
            value = dict(self.metrics)
            value["statuses"] = dict(self.metrics["statuses"])
            value["samples"] = list(self.samples)
        elapsed = (self.final_wall or time.monotonic()) - (self.started_wall or time.monotonic())
        cpu = (self.final_cpu or time.process_time()) - (self.started_cpu or time.process_time())
        elapsed, cpu = max(0., elapsed), max(0., cpu)
        done = value["completed"]
        value.update(elapsed_seconds=round(elapsed, 3), cpu_seconds=round(cpu, 4),
                     average_cpu_cores=round(cpu / elapsed, 4) if elapsed else 0.,
                     rows_per_second=round(done / elapsed, 2) if elapsed else 0.,
                     cpu_seconds_per_1000=round(cpu / done * 1000, 3) if done else None,
                     queue_size_approx=self.tasks.qsize(), retries=0,
                     backend="loopback demo; NOT account validation")
        return value

    def _emit(self, event):
        while not self.writer_dead.is_set():
            try:
                self.events.put(event, timeout=.25)
                return
            except queue.Full:
                pass  # put() blocked for .25s; no busy retry.
        raise RuntimeError("Result writer unavailable")

    def _init_finished(self, success):
        with self.init_lock:
            self.ready_workers += int(success)
            self.init_remaining -= 1
            if self.init_remaining == 0:
                self.initialized.set()

    def _worker(self, owner):
        client, startup_reported, ready = None, False, False
        try:
            with DeviceFile(self.devices, owner) as store:
                device = store.load()
                if not self.init_gate.acquire(timeout=self.config.timeout):
                    raise TimeoutError("Initialization admission timed out")
                try:
                    if self.cancel.is_set():
                        raise RuntimeError("Startup cancelled")
                    client = self.factory(owner)
                    client.open()
                    created = device is None
                    if created:
                        device = dict(schema=1, owner=owner,
                                      device_id=client.register_device(), uses=0)
                        store.save(device)
                finally:
                    self.init_gate.release()
                self._emit(("ready", owner, created))
                self._init_finished(True)
                startup_reported, ready = True, True
                try:
                    while not self.cancel.is_set():
                        try:
                            task_id = self.tasks.get(timeout=.25)
                        except queue.Empty:
                            continue  # Blocking read timed out, not a hot poll.
                        if task_id is _END:
                            self.tasks.task_done()
                            break
                        self._emit(("start", owner))
                        wall, cpu = time.monotonic(), time.thread_time()
                        connection_id = None
                        try:
                            status, connection_id = client.execute(task_id, device)
                        except Exception as error:
                            code = getattr(error, "status", None)
                            status = f"http_{code}" if code else type(error).__name__
                            client.close()  # Never replay this task automatically.
                        device["uses"] += 1
                        record = dict(task_id=task_id, worker_id=owner, status=status,
                                      connection_id=connection_id,
                                      wall_ms=round((time.monotonic() - wall) * 1000, 4),
                                      cpu_ms=round((time.thread_time() - cpu) * 1000, 4))
                        self._emit(("result", record))
                        self.tasks.task_done()
                finally:
                    # One exit checkpoint, not a state-file lock/fsync per task.
                    store.save(device)
        except Exception as error:
            try:
                self._emit(("worker_error", owner, type(error).__name__, ready))
            except RuntimeError:
                pass
            if ready:
                self.cancel.set()
        finally:
            if not startup_reported:
                self._init_finished(False)
            if client is not None:
                client.close()
            if ready:
                try:
                    self._emit(("exit", owner))
                except RuntimeError:
                    pass

    def _collector(self):
        statuses = Counter()
        try:
            path = self.output / "results.jsonl"
            with path.open("w", encoding="utf-8", buffering=65536) as output:
                os.chmod(path, 0o600)
                ended = False
                while not ended:
                    batch = [self.events.get()]  # Blocks until an event exists.
                    for _ in range(255):
                        try:
                            batch.append(self.events.get_nowait())
                        except queue.Empty:
                            break
                    lines = []
                    with self.metrics_lock:
                        for event in batch:
                            kind = event[0]
                            if kind == "end":
                                ended = True
                            elif kind == "ready":
                                self.metrics["ready_workers"] += 1
                                self.metrics["live_workers"] += 1
                                self.metrics["registered" if event[2] else "reused"] += 1
                            elif kind == "worker_error":
                                self.metrics["init_failed"] += int(not event[3])
                            elif kind == "exit":
                                self.metrics["live_workers"] -= 1
                            elif kind == "start":
                                self.metrics["in_flight"] += 1
                                self.metrics["peak_in_flight"] = max(
                                    self.metrics["peak_in_flight"], self.metrics["in_flight"])
                            elif kind == "result":
                                row = event[1]
                                self.metrics["in_flight"] -= 1
                                self.metrics["completed"] += 1
                                self.metrics["ok" if row["status"] == "demo_ok" else "failed"] += 1
                                self.metrics["task_wall_ms"] += row["wall_ms"]
                                self.metrics["task_cpu_ms"] += row["cpu_ms"]
                                statuses[row["status"]] += 1
                                lines.append(json.dumps(row, separators=(",", ":")) + "\n")
                        self.metrics["statuses"] = dict(statuses)
                    output.writelines(lines)
                output.flush()
                os.fsync(output.fileno())
        except Exception as error:
            self.writer_error = type(error).__name__
            self.writer_dead.set()
            self.cancel.set()

    def _sample(self):
        previous_wall, previous_cpu = time.monotonic(), time.process_time()
        previous_done = 0
        while not self.sample_stop.wait(1):
            now, cpu = time.monotonic(), time.process_time()
            elapsed = now - previous_wall
            with self.metrics_lock:
                done = self.metrics["completed"]
                peak_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                self.samples.append(dict(phase=self.metrics["phase"],
                    cpu_cores=round((cpu - previous_cpu) / elapsed, 4),
                    rows_per_second=round((done - previous_done) / elapsed, 2),
                    completed=done, in_flight=self.metrics["in_flight"],
                    peak_rss_mb=round(peak_rss / (1048576 if sys.platform == "darwin" else 1024), 2)))
            previous_wall, previous_cpu, previous_done = now, cpu, done

    def _put_task(self, item):
        while not self.cancel.is_set():
            try:
                self.tasks.put(item, timeout=.25)
                return True
            except queue.Full:
                pass
        return False

    def _manage(self):
        writer = threading.Thread(target=self._collector, name="result-collector")
        sampler = threading.Thread(target=self._sample, name="cpu-sampler")
        writer.start()
        sampler.start()
        try:
            for owner in range(self.config.workers):
                worker = threading.Thread(target=self._worker, args=(owner,),
                                          name=f"owner-{owner:04d}")
                try:
                    worker.start()
                except RuntimeError:
                    self._emit(("worker_error", owner, "ThreadCreationFailed", False))
                    self._init_finished(False)
                else:
                    self.worker_threads.append(worker)
            if not self.initialized.wait(self.config.timeout * 3 + 10):
                self.cancel.set()
            if self.ready_workers == 0:
                self.cancel.set()
            with self.metrics_lock:
                self.metrics["phase"] = "running" if not self.cancel.is_set() else "stopping"
            for task_id in range(self.config.tasks):
                if not self._put_task(task_id):
                    break
            for _ in range(self.ready_workers):
                if not self._put_task(_END):
                    break
            for worker in self.worker_threads:
                worker.join()
            self._emit(("end",))
            writer.join()
        except Exception as error:
            self.writer_error = self.writer_error or type(error).__name__
            self.cancel.set()
            for worker in self.worker_threads:
                worker.join()
            if writer.is_alive():
                try:
                    self._emit(("end",))
                except RuntimeError:
                    pass
                writer.join()
        finally:
            self.sample_stop.set()
            sampler.join()
            self.final_wall, self.final_cpu = time.monotonic(), time.process_time()
            with self.metrics_lock:
                self.metrics["phase"] = ("failed" if self.writer_error or not self.ready_workers
                                         else "stopped" if self.cancel.is_set() else "completed")
            result = self.snapshot()
            try:
                (self.output / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
            finally:
                self.finished.set()
