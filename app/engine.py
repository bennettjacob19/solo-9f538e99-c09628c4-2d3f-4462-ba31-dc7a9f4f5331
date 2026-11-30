"""探测引擎。

三个关键并发语义：

1. singleflight（端点归并）：同一时刻对同一端点（method+url）的多个等待者
   只实发一次 HTTP 请求，所有等待者共享同一结果。每个等待者各自计时，
   先超时者取消自己的等待，但不会中断共享的实发任务和其他等待者。
2. 并发闸门：实际发出的探测请求数受信号量限制；信号量在请求"实际结束"
   （收到响应或出错）后才释放，排队中的请求占不到名额不会发包。
3. 过期让位 + 同端点重新排队（本模块修复点）：
   - 每个飞行体（一次共享探测）保有自己的信号量排队位次，等待者是否超时
     不影响该位次；只要还有任一等待者在自己的时限内等待，拿到名额后照常发包。
   - 飞行体拿到名额时若所有等待者都已在排队期间超时，则跳过本次发包并立即
     释放名额，不再占用后续端点的发包机会。
   - 对同端点的新探测：若旧飞行体仍在排队且已无存活等待者，不并入旧飞行体，
     而是新建飞行体到信号量队尾重新排队；若旧飞行体已经在发包，则继续归并，
     直到该 HTTP 请求实际结束、腾出端点位次为止。
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional

import httpx

from .models import DepResult, DepState, ProbeRecord, Waiter
from .store import Store


class FlightState(str, Enum):
    QUEUED = "queued"    # 已入队，等待并发名额，尚未发包
    SENDING = "sending"  # 已拿到名额，HTTP 请求进行中
    DONE = "done"        # 请求结束或已跳过，等待者已离场


@dataclass
class SendOutcome:
    http_status: int | None
    error: str | None
    elapsed_ms: float
    skipped: bool = False
    skip_reason: str | None = None


@dataclass
class _Flight:
    """一次共享探测（singleflight 飞行体）及其排队位次。"""

    key: str
    record: ProbeRecord
    method: str
    url: str
    state: FlightState = FlightState.QUEUED
    # 后台实发任务（创建飞行体后回填）；shield 等待的就是它
    task: Optional[asyncio.Task["SendOutcome"]] = None
    # 仍在自己时限内等待的等待者集合；超时者由 probe_dep 摘除
    live_waiters: set[Waiter] = field(default_factory=set)


class ProbeEngine:
    def __init__(self, store: Store, base_url: str, max_concurrency: int):
        self.store = store
        self.base_url = base_url.rstrip("/")
        self.max_concurrency = max_concurrency
        # 实发并发闸门：acquire 在锁外等待，请求彻底结束（或跳过）才 release
        self._semaphore = asyncio.Semaphore(max_concurrency)
        # key -> 正在进行（排队或发包中）的飞行体
        self._inflight: dict[str, _Flight] = {}
        self._flight_lock = asyncio.Lock()

    def _absolute_url(self, url: str) -> str:
        if url.startswith(("http://", "https://")):
            return url
        if not url.startswith("/"):
            url = "/" + url
        return self.base_url + url

    # ------------------------------------------------------------------ #
    async def _actual_send(self, flight: _Flight) -> SendOutcome:
        """真正发包的地方；全程持有并发名额，拿到名额才记为实发开始。

        拿到名额的第一件事是检查是否还有在时限内等待的 Pod：全部超时则
        跳过发包并立即归还名额，避免无意义的请求阻塞后续端点。
        """
        async with self._semaphore:
            async with self._flight_lock:
                if not flight.live_waiters:
                    # 排队期间所有等待者都已超时：让位，不发这个包
                    flight.state = FlightState.DONE
                    flight.record.state = ProbeRecord.SKIPPED
                    reason = ("排队期间所有等待者均已超过各自时限，"
                              "跳过本次发包并立即释放并发名额")
                    flight.record.skip_reason = reason
                    flight.record.finished_at = time.time()
                    return SendOutcome(None, None, 0.0,
                                       skipped=True, skip_reason=reason)
                flight.state = FlightState.SENDING
                flight.record.state = ProbeRecord.SENDING
                flight.record.started_at = time.time()

            start = time.monotonic()
            try:
                async with httpx.AsyncClient() as client:
                    resp = await client.request(flight.method, flight.url)
                outcome = SendOutcome(resp.status_code, None,
                                      (time.monotonic() - start) * 1000)
            except Exception as exc:  # 连接错误等，不让异常逃出任务
                outcome = SendOutcome(None, f"{type(exc).__name__}: {exc}",
                                      (time.monotonic() - start) * 1000)
            flight.record.finished_at = time.time()
            flight.record.elapsed_ms = round(outcome.elapsed_ms, 3)
            flight.record.http_status = outcome.http_status
            flight.record.error = outcome.error
            return outcome

    async def _flight(self, flight: _Flight) -> SendOutcome:
        """飞行体外壳：结束后按对象身份自行摘除 inflight 登记。"""
        try:
            return await self._actual_send(flight)
        finally:
            async with self._flight_lock:
                flight.state = FlightState.DONE
                if self._inflight.get(flight.key) is flight:
                    self._inflight.pop(flight.key, None)

    async def request(self, key: str, method: str, url: str,
                      waiter: Waiter) -> tuple[SendOutcome, ProbeRecord]:
        """按 singleflight 方式发起一次探测，返回（结果，发包记录）。

        超时由调用方用 wait_for 包裹；超时只会取消等待，不会取消共享的
        实发任务（任务被 shield 保护）。

        归并规则：
        - 不存在同端点飞行体，或旧飞行体仍在排队但已无存活等待者时，
          新建飞行体，按当前时刻到信号量队尾重新排队；
        - 旧飞行体已在发包（HTTP 请求未结束）时继续归并搭车，直到请求
          实际结束腾出端点位次。
        """
        absolute = self._absolute_url(url)
        task: asyncio.Task[SendOutcome]
        async with self._flight_lock:
            existing = self._inflight.get(key)
            reusable = (
                existing is not None
                and (existing.state == FlightState.SENDING
                     or bool(existing.live_waiters))
            )
            if not reusable:
                # 新飞行体：保留原排位的语义体现在"不取消旧任务、新建任务排
                # 队尾"——旧飞行体若仍在排队，会在拿到名额时自行跳过让位。
                record = ProbeRecord(
                    seq=self.store.next_probe_seq(),
                    key=key, method=method, url=absolute,
                    first_waiter=waiter,
                )
                with self.store.lock:
                    self.store.probe_records.append(record)

                flight = _Flight(key=key, record=record, method=method,
                                 url=absolute)
                flight.live_waiters.add(waiter)
                task = asyncio.create_task(self._flight(flight))
                flight.task = task
                self._inflight[key] = flight
            else:
                # 搭车：不再实发，只登记等待者，共享既有排队位次
                flight = existing
                record = flight.record
                record.waiters.append(waiter)
                record.coalesced = True
                flight.live_waiters.add(waiter)
                task = flight.task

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
            # 独立计时：只摘除自己的等待，标记超时；共享飞行体的排队位次、
            # 实发任务与其他等待者均不受影响
            waiter.timed_out = True
            async with self._flight_lock:
                flight = self._inflight.get(key)
                if flight is not None:
                    flight.live_waiters.discard(waiter)
            return DepResult(
                dep_name, key, DepState.TIMEOUT,
                (time.monotonic() - start) * 1000,
                detail=f"等待超过 {timeout_seconds}s（共享探测保留原排位，"
                       f"其他等待者不受影响；若全员超时则跳过发包）",
                timeout_seconds=timeout_seconds,
            )

        elapsed_ms = (time.monotonic() - start) * 1000
        if outcome.skipped:
            # 本等待者已在 wait_for 处先超时返回，正常不会走到这里；
            # 兜底：把跳过视为超时，避免误判成功
            return DepResult(dep_name, key, DepState.TIMEOUT, elapsed_ms,
                             detail=outcome.skip_reason or "探测被跳过",
                             timeout_seconds=timeout_seconds)
        if outcome.error is not None:
            return DepResult(dep_name, key, DepState.ERROR, elapsed_ms,
                             detail=outcome.error,
                             timeout_seconds=timeout_seconds)
        return DepResult(dep_name, key, DepState.OK, elapsed_ms,
                         http_status=outcome.http_status,
                         detail="收到响应",
                         timeout_seconds=timeout_seconds)
