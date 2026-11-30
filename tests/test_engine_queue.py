"""探测队列状态机的进程内单元测试（不起 HTTP 服务）。

用假的 _actual_send 控制并发名额的获取与释放，确定性地验证：
- 飞行体保留信号量排队位次，等待者独立超时互不影响；
- 全员超时 → 拿到名额即 SKIPPED 并立即释放，不产生 HTTP 调用；
- 同端点新探测对「已死的排队飞行体」新建飞行体排到队尾；
- 已在发包的飞行体继续归并，直到请求实际结束。
"""
from __future__ import annotations

import asyncio

import pytest

from app.engine import FlightState, ProbeEngine, SendOutcome
from app.models import ProbeRecord
from app.store import Store


class FakeEngine(ProbeEngine):
    """把真实 HTTP 发包替换为可手动放行的闸门。"""

    def __init__(self, store, max_concurrency):
        super().__init__(store, base_url="http://probe.local",
                         max_concurrency=max_concurrency)
        self.gate = asyncio.Event()
        self.http_calls: list[str] = []  # 记录真正走到发包分支的端点

    async def _actual_send(self, flight):
        async with self._semaphore:
            async with self._flight_lock:
                if not flight.live_waiters:
                    flight.state = FlightState.DONE
                    flight.record.state = ProbeRecord.SKIPPED
                    flight.record.skip_reason = "fake: all waiters timed out"
                    flight.record.finished_at = flight.record.created_at
                    return SendOutcome(None, None, 0.0,
                                       skipped=True, skip_reason="dead")
                flight.state = FlightState.SENDING
                flight.record.state = ProbeRecord.SENDING
                flight.record.started_at = flight.record.created_at
            self.http_calls.append(flight.key)
            await self.gate.wait()  # 模拟在途 HTTP，手动放行才结束
            flight.record.finished_at = flight.record.created_at + 1
            flight.record.elapsed_ms = 1000.0
            flight.record.http_status = 200
            return SendOutcome(200, None, 1000.0)


@pytest.fixture
def eng():
    return FakeEngine(Store(), max_concurrency=2)


async def _probe(engine, pod, key, timeout):
    return await engine.probe_dep(
        pod_name=pod, pod_uid=f"uid-{pod}", round_id=1, dep_name=pod,
        key=key, method="GET", url=key, timeout_seconds=timeout,
    )


@pytest.mark.asyncio
async def test_queued_flight_keeps_place_until_all_timeout(eng):
    # a、b 占满两个名额；x 排队，0.25s 超时；飞行体仍在队列里保留位次
    t_a = asyncio.create_task(_probe(eng, "a", "GET /a", 3.0))
    t_b = asyncio.create_task(_probe(eng, "b", "GET /b", 3.0))
    await asyncio.sleep(0.05)
    t_x = asyncio.create_task(_probe(eng, "x", "GET /x", 0.25))
    await asyncio.sleep(0.4)

    async with eng._flight_lock:
        fx = eng._inflight["GET /x"]
        assert fx.state == FlightState.QUEUED          # 还没拿到名额
        assert fx.live_waiters == set()                # 等待者已独立超时
    x_res = t_x.result()
    assert x_res.state.value == "TIMEOUT"

    # 放行 a、b；x 拿到名额时全员超时 → 跳过，不发 HTTP，立即释放名额
    eng.gate.set()
    a_res, b_res = await asyncio.gather(t_a, t_b)
    assert a_res.state.value == "OK" and b_res.state.value == "OK"
    await asyncio.sleep(0.05)

    assert eng.http_calls == ["GET /a", "GET /b"]     # x 没有真实发包
    x_rec = [r for r in eng.store.probe_records if r.key == "GET /x"][0]
    assert x_rec.state == ProbeRecord.SKIPPED
    assert x_rec.http_status is None and x_rec.skip_reason


@pytest.mark.asyncio
async def test_same_endpoint_requeues_behind_dead_queued_flight(eng):
    t_a = asyncio.create_task(_probe(eng, "a", "GET /a", 3.0))
    t_b = asyncio.create_task(_probe(eng, "b", "GET /b", 3.0))
    await asyncio.sleep(0.05)
    t_x1 = asyncio.create_task(_probe(eng, "x1", "GET /x", 0.25))
    await asyncio.sleep(0.4)  # x1 超时，旧飞行体已死但仍排队

    # 先让 c 入队；随后同端点新探测 x2 必须排在 c 之后（队尾），
    # 而不是并入仍在队首排队的死飞行体
    t_c = asyncio.create_task(_probe(eng, "c", "GET /c", 3.0))
    await asyncio.sleep(0.02)
    t_x2 = asyncio.create_task(_probe(eng, "x2", "GET /x", 3.0))
    await asyncio.sleep(0.05)
    x_recs = [r for r in eng.store.probe_records if r.key == "GET /x"]
    assert len(x_recs) == 2                           # 新建了第二个飞行体
    async with eng._flight_lock:
        assert eng._inflight["GET /x"].record is x_recs[1]  # inflight 指向新飞行体

    eng.gate.set()
    results = await asyncio.gather(t_a, t_b, t_x1, t_c, t_x2)
    states = {r.name: r.state.value for r in results}
    assert states == {"a": "OK", "b": "OK", "x1": "TIMEOUT",
                      "x2": "OK", "c": "OK"}
    # 死飞行体跳过；真实发包顺序 a、b 之后是 c，最后才是重排队尾的 x2
    assert eng.http_calls == ["GET /a", "GET /b", "GET /c", "GET /x"]
    assert x_recs[0].state == ProbeRecord.SKIPPED
    assert x_recs[1].state == ProbeRecord.SENDING


@pytest.mark.asyncio
async def test_sending_flight_keeps_coalescing_until_finished(eng):
    t_a = asyncio.create_task(_probe(eng, "a", "GET /a", 3.0))
    await asyncio.sleep(0.05)  # a 已在发包（gate 未放行）

    # 同端点后来者（这里用同 key 模拟第二个等待者）必须并入在途飞行体
    t_a2 = asyncio.create_task(_probe(eng, "a2", "GET /a", 0.3))
    await asyncio.sleep(0.05)
    async with eng._flight_lock:
        fa = eng._inflight["GET /a"]
        assert fa.state == FlightState.SENDING
        assert {w.pod_name for w in fa.record.waiters} == {"a", "a2"}

    a2_res = await t_a2  # 0.3s 独立超时，但飞行体继续
    assert a2_res.state.value == "TIMEOUT"
    assert eng.http_calls == ["GET /a"]               # 仍只有一次真实发包

    eng.gate.set()
    a_res = await t_a
    assert a_res.state.value == "OK"
    await asyncio.sleep(0.05)
    a_recs = [r for r in eng.store.probe_records if r.key == "GET /a"]
    assert len(a_recs) == 1 and a_recs[0].coalesced is True
    assert a_recs[0].http_status == 200               # 请求实际跑完才腾位
