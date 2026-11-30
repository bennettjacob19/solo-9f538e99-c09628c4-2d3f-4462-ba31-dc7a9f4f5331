"""进程内集中注册表：Pod、轮次、发包记录、模拟依赖配置。"""
from __future__ import annotations

import threading

from .models import (
    BusinessRecord,
    DepMockConfigRequest,
    Pod,
    ProbeRecord,
    Round,
)


class Store:
    def __init__(self):
        # 锁只保护内存结构的短临界区；网络 IO 在锁外执行
        self.lock = threading.RLock()
        self.pods: dict[str, Pod] = {}
        self.rounds: list[Round] = []
        self.probe_records: list[ProbeRecord] = []
        self.business_records: list[BusinessRecord] = []
        # name -> 模拟依赖配置（延迟毫秒、状态码）
        self.dep_mocks: dict[str, DepMockConfigRequest] = {}
        self._round_seq = 0
        self._probe_seq = 0
        self._business_seq = 0

    # ------------------------------------------------------------------ #
    def next_round_id(self) -> int:
        with self.lock:
            self._round_seq += 1
            return self._round_seq

    def next_probe_seq(self) -> int:
        with self.lock:
            self._probe_seq += 1
            return self._probe_seq

    def next_business_seq(self) -> int:
        with self.lock:
            self._business_seq += 1
            return self._business_seq

    def new_round(self, pod: Pod) -> Round:
        rid = self.next_round_id()
        rnd = Round(rid, pod.name, pod.uid, pod.timeout_seconds)
        with self.lock:
            self.rounds.append(rnd)
            pod.current_round_id = rid
        return rnd

    def get_pod(self, name: str) -> Pod | None:
        with self.lock:
            return self.pods.get(name)

    def require_pod(self, name: str) -> Pod:
        pod = self.get_pod(name)
        if pod is None:
            raise KeyError(name)
        return pod

    def list_rounds(self, pod_name: str | None = None) -> list[Round]:
        with self.lock:
            if pod_name is None:
                return list(self.rounds)
            return [r for r in self.rounds if r.pod_name == pod_name]

    def list_probe_records(self) -> list[ProbeRecord]:
        with self.lock:
            return list(self.probe_records)

    def list_business_records(self, pod_name: str | None = None) -> list[BusinessRecord]:
        with self.lock:
            if pod_name is None:
                return list(self.business_records)
            return [r for r in self.business_records if r.pod_name == pod_name]

    def reset(self) -> None:
        with self.lock:
            self.pods.clear()
            self.rounds.clear()
            self.probe_records.clear()
            self.business_records.clear()
            self.dep_mocks.clear()
            self._round_seq = 0
            self._probe_seq = 0
            self._business_seq = 0


# 单例
store = Store()
