"""设备租约池：一台设备同一时刻只租给一个线程，用完带时间戳回池。

规则（与需求逐条对应）：
  · 线程取设备 → 独占，验证期间别的线程拿不到同一台；
  · 验证结束：本次是这台设备的第 N 次（默认 9 次）→ 直接丢弃，槽位释放；
    否则写入时间戳回池，别的线程按时间戳取"已到点"的设备；
  · 池里没有可用设备 → 取设备的线程自己注册一台，注册完直接自用（不回池），
    下一轮才进池；容量到顶时才退化成等待。

池内全部是内存操作，取设备/还设备不带任何网络调用；
anisette 参数（identity）在注册时取一次并缓存，取用时零往返。
"""
from __future__ import annotations

import heapq
import threading
import time


class DeviceLeasePool:
    def __init__(self, *, capacity, register, use_limit=9, cooldown=0.0,
                 identity_ttl=1800.0, warmup=1, clock=time.monotonic, log=None,
                 max_register_threads=64, identity_refresh=None):
        """capacity: 池里最多几台设备（= 同时能在飞的线程数上限）
        register: callable(slot) -> identity dict，抛异常表示这台注册失败
        use_limit: 一台设备用满多少次后丢弃
        cooldown: 还池后多少秒才可被再次取用
        identity_ttl: 注册参数复用多久才需要重刷
        """
        self.capacity = max(1, int(capacity))
        self.use_limit = max(1, int(use_limit))
        self.cooldown = max(0.0, float(cooldown))
        self.identity_ttl = max(1.0, float(identity_ttl))
        self.warmup = max(1, min(int(warmup), self.capacity))
        self.register = register
        self.identity_refresh = identity_refresh
        self.clock, self.log = clock, log or (lambda *a, **k: None)
        self.max_register_threads = max(1, int(max_register_threads))

        self._cv = threading.Condition()
        # 并发注册上限：250 个线程同时发现池空时，不能真的同时打 250 个 anisette 请求
        self._register_gate = threading.Semaphore(self.max_register_threads)
        self._ready = []                 # heap of (ready_at, slot)
        self._state = {}                 # slot -> {'uses','ready_at','identity','identity_at'}
        self._reserved = set()           # 正被某个线程注册或已租出的槽位
        self._live = 0                   # 注册成功且未退役的台数
        self._registering = 0            # 正在注册的线程数
        self._stop = threading.Event()
        self._thread = None
        self.stats = {'lease': 0, 'reused': 0, 'retired': 0, 'self_registered': 0,
                      'register_failed': 0, 'waited': 0, 'wait_seconds': 0.0,
                      'identity_refreshed': 0}

    # ------------------------------------------------------------------ 生命周期
    def start(self):
        if self._thread is None:
            self._thread = threading.Thread(target=self._warm, name='device-warmup', daemon=True)
            self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        with self._cv:
            self._cv.notify_all()

    def _warm(self):
        """预热：并发注册到 warmup 台，避免第一批线程全在冷启动上排队。"""
        workers = min(self.warmup, self.max_register_threads)
        threads = [threading.Thread(target=self._register_until, args=(self.warmup,),
                                    name=f'device-warm-{i}', daemon=True) for i in range(workers)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

    def _register_until(self, target):
        while not self._stop.is_set():
            with self._cv:
                if self._live >= target:
                    return
            if not self._register_once():
                return

    # ------------------------------------------------------------------ 注册
    def _claim_slot(self):
        with self._cv:
            for slot in range(1, self.capacity + 1):
                if slot not in self._state and slot not in self._reserved:
                    self._reserved.add(slot)
                    self._registering += 1
                    return slot
        return None

    def _register_once(self):
        """注册一台；成功则带时间戳进池，返回 True。"""
        self._register_gate.acquire()
        try:
            slot = self._claim_slot()
            if slot is None:
                return False
            return self._register_on(slot)
        finally:
            self._register_gate.release()

    def _register_on(self, slot):
        ok = False
        try:
            identity = self.register(slot)
            if not identity:
                self.stats['register_failed'] += 1
                return False
            with self._cv:
                self._state[slot] = {'uses': 0, 'ready_at': 0.0, 'identity': identity,
                                     'identity_at': self.clock()}
                self._live += 1
                heapq.heappush(self._ready, (0.0, slot))
                self._cv.notify()
            self.stats['self_registered'] += 1
            self.log('device_registered', device=slot, live=self._live)
            ok = True
            return True
        except Exception as exc:                                     # noqa: BLE001
            self.stats['register_failed'] += 1
            self.log('device_register_failed', device=slot, error_type=type(exc).__name__)
            return False
        finally:
            with self._cv:
                self._registering -= 1
                if not ok:
                    self._reserved.discard(slot)
                self._cv.notify()

    # ------------------------------------------------------------------ 取还
    def acquire(self, wait=10.0):
        """取一台独占设备，返回 (slot, identity)；池空时本线程自己注册一台。"""
        deadline = self.clock() + max(0.0, wait)
        tried_register = False
        while True:
            if tried_register and self._stop.is_set():
                return None, None
            with self._cv:
                now = self.clock()
                while self._ready and self._ready[0][0] <= now:
                    _, slot = heapq.heappop(self._ready)
                    entry = self._state.get(slot)
                    if entry is None:
                        continue
                    self._reserved.add(slot)
                    self.stats['lease'] += 1
                    self.stats['reused'] += 1
                    return slot, entry['identity']
                affordable = (len(self._state) + self._registering < self.capacity
                              and not self._ready and not self._stop.is_set())
            # 池里没有到点的设备：本线程自己注册一台，注册完直接自用
            if affordable and not tried_register:
                tried_register = True
                self._register_gate.acquire()
                try:
                    slot = self._claim_slot()
                    if slot is not None and self._register_on(slot):
                        with self._cv:
                            entry = self._state.get(slot)
                            if entry is not None:
                                entry['uses'] = 1
                                self._ready = [(t, s) for (t, s) in self._ready if s != slot]
                                heapq.heapify(self._ready)
                                self._reserved.add(slot)
                                self.stats['lease'] += 1
                                identity = entry['identity']
                                self._cv.notify_all()
                                return slot, identity
                finally:
                    self._register_gate.release()
            with self._cv:
                remaining = deadline - self.clock()
                if remaining <= 0:
                    self.stats['waited'] += 1
                    return None, None
                started = self.clock()
                self._cv.wait(min(0.05, remaining))
                self.stats['wait_seconds'] += self.clock() - started

    def release(self, slot, *, ok=True):
        """验证结束：第 use_limit 次就丢弃，否则写时间戳回池。"""
        with self._cv:
            entry = self._state.get(slot)
            self._reserved.discard(slot)
            if entry is None:
                self._cv.notify_all()
                return 'dropped'
            entry['uses'] += 1
            if entry['uses'] >= self.use_limit:
                del self._state[slot]
                self._live -= 1
                self.stats['retired'] += 1
                self.log('device_retired', device=slot, uses=entry['uses'])
                self._cv.notify()
                return 'retired'
            entry['ready_at'] = self.clock() + self.cooldown
            entry['identity_at'] = entry['identity_at'] or self.clock()
            heapq.heappush(self._ready, (entry['ready_at'], slot))
            self._cv.notify()
            return 'pooled'

    # ------------------------------------------------------------------ 观测
    def snapshot(self):
        with self._cv:
            now = self.clock()
            ready = sum(1 for ready_at, _ in self._ready if ready_at <= now)
            return {'capacity': self.capacity, 'live': self._live,
                    'ready': ready, 'leased': len(self._reserved) - self._registering,
                    'registering': self._registering,
                    'waiting_on_ready': len(self._ready) - ready,
                    'use_limit': self.use_limit, 'cooldown': self.cooldown,
                    **self.stats}
