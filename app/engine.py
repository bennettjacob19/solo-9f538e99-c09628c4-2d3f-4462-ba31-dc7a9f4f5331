"""探测引擎。

两个关键并发语义：

1. singleflight（端点归并）：同一时刻对同一端点（method+url）的多个等待者
   只实发一次 HTTP 请求，所有等待者共享同一结果。每个等待者各自计时，
   先超时者取消自己的等待，但不会中断共享的实发任务和其他等待者。
2. 并发闸门：实际发出的探测请求数受信号量限制；信号量在请求"实际结束"
   （收到响应或出错）后才释放，排队中的请求占不到名额不会发包。
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass

import httpx

from .models import DepResult, DepState, ProbeRecord, Waiter
from .store import Store


@dataclass
class SendOutcome:
    http_status: int | None
    error: str | None
    elapsed_ms: float


class ProbeEngine:
    def __init__(self, store: Store, base_url: str, max_concurrency: int):
        self.store = store
        self.base_url = base_url.rstrip("/")
        self.max_concurrency = max_concurrency
        # 实发并发闸门：acquire 在锁外等待，请求彻底结束才 release
        self._semaphore = asyncio.Semaphore(max_concurrency)
        # key -> 正在进行的实发任务
        self._inflight: dict[str, asyncio.Task[SendOutcome]] = {}
        # key -> 对应发包记录（任务与记录一一对应）
        self._records: dict[str, ProbeRecord] = {}
        self._flight_lock = asyncio.Lock()

    def _absolute_url(self, url: str) -> str:
        if url.startswith(("http://", "https://")):
            return url
        if not url.startswith("/"):
            url = "/" + url
        return self.base_url + url

    # ------------------------------------------------------------------ #
    async def _actual_send(self, record: ProbeRecord, method: str,
                           url: str) -> SendOutcome:
        """真正发包的地方；全程持有并发名额，拿到名额才记为实发开始。"""
        async with self._semaphore:
            record.started_at = time.time()
            start = time.monotonic()
            try:
                async with httpx.AsyncClient() as client:
                    resp = await client.request(method, url)
                outcome = SendOutcome(resp.status_code, None,
                                      (time.monotonic() - start) * 1000)
            except Exception as exc:  # 连接错误等，不让异常逃出任务
                outcome = SendOutcome(None, f"{type(exc).__name__}: {exc}",
                                      (time.monotonic() - start) * 1000)
            record.finished_at = time.time()
            record.elapsed_ms = round(outcome.elapsed_ms, 3)
            record.http_status = outcome.http_status
            record.error = outcome.error
            return outcome

    async def _flight(self, key: str, record: ProbeRecord,
                      method: str, url: str) -> SendOutcome:
        """实发任务外壳：发包结束后按任务身份自行摘除 inflight 登记。"""
        task = asyncio.current_task()
        try:
            return await self._actual_send(record, method, url)
        finally:
            async with self._flight_lock:
                if self._inflight.get(key) is task:
                    self._inflight.pop(key, None)
                    self._records.pop(key, None)

    async def request(self, key: str, method: str, url: str,
                      waiter: Waiter) -> tuple[SendOutcome, ProbeRecord]:
        """按 singleflight 方式发起一次探测，返回（结果，发包记录）。

        超时由调用方用 wait_for 包裹；超时只会取消等待，不会取消
        共享的实发任务（任务被 shield 保护）。
        """
        absolute = self._absolute_url(url)
        async with self._flight_lock:
            existing = self._inflight.get(key)
            if existing is None:
                record = ProbeRecord(
                    seq=self.store.next_probe_seq(),
                    key=key, method=method, url=absolute,
                    first_waiter=waiter,
                )
                with self.store.lock:
                    self.store.probe_records.append(record)

                task = asyncio.create_task(
                    self._flight(key, record, method, absolute)
                )
                self._inflight[key] = task
                self._records[key] = record
            else:
                # 搭车：不再实发，只登记等待者
                task = existing
                record = self._records[key]
                record.waiters.append(waiter)
                record.coalesced = True

        # shield：本等待者超时取消协程时，实发任务继续跑完
        outcome = await asyncio.shield(task)
        return outcome, record

    async def probe_dep(self, *, pod_name: str, pod_uid: str, round_id: int,
                        dep_name: str, key: str, method: str, url: str,
                        timeout_seconds: float) -> DepResult:
        """单个 Pod 对单个依赖的一次计时探测。"""
        waiter = Waiter(pod_name, pod_uid, round_id, dep_name, timeout_seconds)
        start = time.monotonic()
        try:
            outcome, _record = await asyncio.wait_for(
                self.request(key, method, url, waiter),
                timeout=timeout_seconds,
            )
        except asyncio.TimeoutError:
            return DepResult(
                dep_name, key, DepState.TIMEOUT,
                (time.monotonic() - start) * 1000,
                detail=f"等待超过 {timeout_seconds}s（实发可能仍在进行，"
                       f"其他等待者不受影响）",
                timeout_seconds=timeout_seconds,
            )

        elapsed_ms = (time.monotonic() - start) * 1000
        if outcome.error is not None:
            return DepResult(dep_name, key, DepState.ERROR, elapsed_ms,
                             detail=outcome.error,
                             timeout_seconds=timeout_seconds)
        return DepResult(dep_name, key, DepState.OK, elapsed_ms,
                         http_status=outcome.http_status,
                         detail="收到响应",
                         timeout_seconds=timeout_seconds)
