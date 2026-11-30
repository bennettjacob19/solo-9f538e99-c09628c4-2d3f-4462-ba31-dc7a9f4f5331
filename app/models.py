"""内存数据模型与请求/响应结构。

所有状态只保存在进程内存中，重启即清空，符合本地演练定位。
"""
from __future__ import annotations

import time
import uuid
from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field


def now_ts() -> float:
    """墙钟时间戳，仅用于展示。"""
    return time.time()


def new_uid() -> str:
    return uuid.uuid4().hex


class GateStatus(str, Enum):
    PENDING = "PENDING"  # 从未探测
    OPEN = "OPEN"        # 最近一轮（当前 UID）全部依赖在时限内通过
    CLOSED = "CLOSED"    # 最近一轮存在失败/超时


class DepState(str, Enum):
    PENDING = "PENDING"
    OK = "OK"
    TIMEOUT = "TIMEOUT"
    UNEXPECTED_STATUS = "UNEXPECTED_STATUS"
    ERROR = "ERROR"


# --------------------------------------------------------------------------- #
# 依赖描述
# --------------------------------------------------------------------------- #
class DepSpec(BaseModel):
    name: str = Field(..., min_length=1, description="依赖名称，对应 /mock/deps/{name}")
    url: Optional[str] = Field(
        None, description="完整 URL；留空时使用本服务的 /mock/deps/{name}"
    )
    method: str = Field("GET", description="HTTP 方法")
    expect_status: int = Field(200, description="判定通过的 HTTP 状态码")
    timeout_seconds: Optional[float] = Field(
        None, gt=0, description="单依赖等待时限；留空使用 Pod 级时限"
    )

    def resolved_url(self) -> str:
        return self.url or f"/mock/deps/{self.name}"

    def key(self) -> str:
        """同一端点（方法+URL）的归并键。"""
        return f"{self.method.upper()} {self.resolved_url()}"


# --------------------------------------------------------------------------- #
# Pod / 轮次 / 发包记录
# --------------------------------------------------------------------------- #
class Pod:
    def __init__(self, name: str, dependencies: list[DepSpec],
                 timeout_seconds: float, container_ready: bool,
                 uid: Optional[str] = None):
        self.name = name
        self.uid = uid or new_uid()
        self.dependencies = dependencies
        self.timeout_seconds = timeout_seconds
        self.container_ready = container_ready
        self.gate: GateStatus = GateStatus.PENDING
        self.current_round_id: Optional[int] = None
        self.registered_at = now_ts()
        self.updated_at = now_ts()
        # 历史 UID 档案（同名替换产生）
        self.history: list[dict] = []

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "uid": self.uid,
            "container_ready": self.container_ready,
            "gate": self.gate.value,
            "current_round_id": self.current_round_id,
            "timeout_seconds": self.timeout_seconds,
            "dependencies": [d.model_dump() for d in self.dependencies],
            "registered_at": self.registered_at,
            "updated_at": self.updated_at,
            "history": self.history,
        }


class DepResult:
    def __init__(self, name: str, key: str, state: DepState,
                 elapsed_ms: float, http_status: Optional[int] = None,
                 detail: str = "", timeout_seconds: float = 0.0):
        self.name = name
        self.key = key
        self.state = state
        self.elapsed_ms = round(elapsed_ms, 3)
        self.http_status = http_status
        self.detail = detail
        self.timeout_seconds = timeout_seconds

    def to_dict(self) -> dict:
        return self.__dict__ | {"state": self.state.value}


class Round:
    """一轮探测的不可变档案。"""

    def __init__(self, round_id: int, pod_name: str, pod_uid: str,
                 timeout_seconds: float):
        self.id = round_id
        self.pod_name = pod_name
        self.pod_uid = pod_uid
        self.timeout_seconds = timeout_seconds
        self.started_at = now_ts()
        self.deadline = self.started_at + timeout_seconds
        self.dep_results: list[DepResult] = []
        self.passed = False
        self.gate_after: Optional[GateStatus] = None
        # 轮次结束时该 UID 是否仍为当前 UID；旧轮结果不得改写当前条件
        self.applied = False
        self.note = ""
        self.finished_at: Optional[float] = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "pod_name": self.pod_name,
            "pod_uid": self.pod_uid,
            "timeout_seconds": self.timeout_seconds,
            "started_at": self.started_at,
            "deadline": self.deadline,
            "finished_at": self.finished_at,
            "duration_ms": round((self.finished_at - self.started_at) * 1000, 3)
            if self.finished_at else None,
            "dep_results": [r.to_dict() for r in self.dep_results],
            "passed": self.passed,
            "gate_after": self.gate_after.value if self.gate_after else None,
            "applied": self.applied,
            "note": self.note,
        }


class Waiter:
    """一次实发请求的等待者（某个 Pod 的某一轮）。"""

    def __init__(self, pod_name: str, pod_uid: str, round_id: int,
                 dep_name: str, timeout_seconds: float):
        self.pod_name = pod_name
        self.pod_uid = pod_uid
        self.round_id = round_id
        self.dep_name = dep_name
        self.timeout_seconds = timeout_seconds
        # 该等待者是否已在自己的时限内超时；由探测引擎在 wait_for 超时时置位。
        # 飞行体拿名额时据此判断是否还有「在时限内等待」的 Pod。
        self.timed_out = False

    def to_dict(self) -> dict:
        return self.__dict__


class ProbeRecord:
    """一次实际发出的 HTTP 探测包；被归并的等待不会产生新记录。

    state 取值：
      QUEUED   已入队，尚未拿到并发名额（未发包）
      SENDING  已拿到名额、HTTP 请求进行中或已结束
      SKIPPED  拿到名额时所有等待者都已在排队期间超时，跳过本次发包
    """

    QUEUED = "QUEUED"
    SENDING = "SENDING"
    SKIPPED = "SKIPPED"

    def __init__(self, seq: int, key: str, method: str, url: str,
                 first_waiter: Waiter):
        self.seq = seq
        self.key = key
        self.method = method
        self.url = url
        self.state = self.QUEUED
        self.created_at = now_ts()  # 入队（登记记录）时间
        self.started_at: Optional[float] = None  # 拿到并发名额、真正发包的时间
        self.finished_at: Optional[float] = None
        self.elapsed_ms: Optional[float] = None
        self.http_status: Optional[int] = None
        self.error: Optional[str] = None
        # 跳过发包时的原因（state == SKIPPED 才有值）
        self.skip_reason: Optional[str] = None
        self.waiters: list[Waiter] = [first_waiter]
        self.coalesced = False  # 是否有后来的等待者搭车

    @property
    def skipped(self) -> bool:
        return self.state == self.SKIPPED

    def to_dict(self) -> dict:
        return {
            "seq": self.seq,
            "key": self.key,
            "method": self.method,
            "url": self.url,
            "state": self.state,
            "skipped": self.skipped,
            "skip_reason": self.skip_reason,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            # 排队时长：发包记录取拿名额时刻；跳过记录取结束时刻
            "wait_before_send_ms": round(
                ((self.started_at or self.finished_at) - self.created_at) * 1000, 3
            ) if (self.started_at or self.finished_at) else None,
            "elapsed_ms": self.elapsed_ms,
            "http_status": self.http_status,
            "error": self.error,
            "coalesced": self.coalesced,
            "waiter_count": len(self.waiters),
            "live_waiter_count": sum(1 for w in self.waiters if not w.timed_out),
            "waiters": [w.to_dict() for w in self.waiters],
        }


class BusinessRecord:
    def __init__(self, seq: int, pod_name: str, pod_uid: str,
                 accepted: bool, detail: str, elapsed_ms: float):
        self.seq = seq
        self.pod_name = pod_name
        self.pod_uid = pod_uid
        self.accepted = accepted
        self.detail = detail
        self.elapsed_ms = round(elapsed_ms, 3)
        self.at = now_ts()

    def to_dict(self) -> dict:
        return self.__dict__


# --------------------------------------------------------------------------- #
# API 请求体
# --------------------------------------------------------------------------- #
class PodRegisterRequest(BaseModel):
    name: str = Field(..., min_length=1)
    dependencies: list[DepSpec] = Field(default_factory=list)
    timeout_seconds: float = Field(2.0, gt=0, description="本轮探测等待时限")
    container_ready: bool = False
    uid: Optional[str] = Field(None, description="可选，外部指定 UID")


class ContainerReadyRequest(BaseModel):
    ready: bool


class DepMockConfigRequest(BaseModel):
    delay_ms: int = Field(0, ge=0, description="响应前固定延迟")
    status: int = Field(200, ge=100, le=599, description="返回的 HTTP 状态码")


class ProbeRequest(BaseModel):
    pass
