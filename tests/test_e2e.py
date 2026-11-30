"""端到端演练测试：启动真实 uvicorn 服务后通过 HTTP 验证全部关键语义。

运行：
    .venv/bin/pip install pytest
    .venv/bin/pytest -s tests/test_e2e.py
"""
from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]
PORT = 8123
BASE = f"http://127.0.0.1:{PORT}"


@pytest.fixture(scope="session")
def server():
    # 后台子进程跑真实 uvicorn，与生产启动方式一致
    env = os.environ | {
        "APP_BASE_URL": BASE,
        "MAX_PROBE_CONCURRENCY": "2",
        "PYTHONPATH": str(ROOT),
    }
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(PORT), "--log-level", "warning"],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        for _ in range(100):
            try:
                httpx.get(f"{BASE}/healthz", timeout=1)
                break
            except Exception:
                if proc.poll() is not None:
                    raise RuntimeError(
                        "uvicorn 提前退出:\n" + proc.stdout.read())
                time.sleep(0.1)
        else:
            proc.terminate()
            raise RuntimeError("server did not start")
        yield
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


@pytest.fixture(autouse=True)
def reset(server):
    httpx.post(f"{BASE}/admin/reset", timeout=5)
    yield


class Client:
    def __init__(self):
        self.c = httpx.Client(base_url=BASE, timeout=30)

    def cfg_dep(self, name, delay_ms=0, status=200):
        return self.c.post(f"/mock/deps/{name}/config",
                           json={"delay_ms": delay_ms, "status": status}).json()

    def reg(self, name, deps, timeout=2.0, ready=False, uid=None):
        body = {"name": name, "dependencies": deps,
                "timeout_seconds": timeout, "container_ready": ready}
        if uid:
            body["uid"] = uid
        return self.c.post("/pods", json=body).json()

    def replace(self, name, timeout=2.0, ready=False):
        return self.c.post(f"/pods/{name}/replace",
                           json={"name": name, "dependencies": [],
                                 "timeout_seconds": timeout,
                                 "container_ready": ready}).json()

    def probe(self, name):
        return self.c.post(f"/pods/{name}/probe").json()

    def ready(self, name, value):
        return self.c.put(f"/pods/{name}/container-ready",
                          json={"ready": value}).json()

    def biz(self, name):
        r = self.c.post(f"/pods/{name}/business")
        return r.status_code, (r.json() if r.content else None)

    def rounds(self, name=None):
        return self.c.get("/rounds", params={"pod": name} if name else {}).json()

    def probes(self):
        return self.c.get("/probe-records").json()

    def biz_records(self, name=None):
        return self.c.get("/business-records",
                          params={"pod": name} if name else {}).json()


@pytest.fixture
def cl():
    return Client()


# --------------------------------------------------------------------------- #
def test_short_timeout_fails_then_recovers(cl):
    """短时限先超时：依赖延迟 > Pod 时限时 gate 关闭；调大时限后重新探测打开。"""
    cl.cfg_dep("redis", delay_ms=800, status=200)
    pod = cl.reg("p1", [{"name": "redis"}], timeout=0.3)
    assert pod["gate"] == "PENDING"

    t0 = time.monotonic()
    rnd = cl.probe("p1")
    elapsed = time.monotonic() - t0
    assert rnd["passed"] is False
    assert rnd["dep_results"][0]["state"] == "TIMEOUT"
    assert rnd["applied"] is True  # 当前 UID 的轮次，结果生效
    # 0.3s 时限应及时返回，不能等到依赖 800ms 响应
    assert elapsed < 0.7, f"超时等待未及时返回: {elapsed:.3f}s"
    assert cl.c.get("/pods/p1").json()["gate"] == "CLOSED"

    # 调大时限重新探测：同一依赖本轮在时限内通过，gate 打开
    cl.replace("p1", timeout=2.0)
    rnd2 = cl.probe("p1")
    assert rnd2["passed"] is True
    assert rnd2["dep_results"][0]["state"] == "OK"
    assert cl.c.get("/pods/p1").json()["gate"] == "OPEN"
    print("\n[1] 短时限超时 → CLOSED，放宽时限重探 → OK/OPEN ✔")


def test_singleflight_coalescing_and_independent_timeouts(cl):
    """并发等同一端点只实发一次；各 Pod 分别计时，先超时不影响其他等待者。"""
    cl.cfg_dep("db", delay_ms=900, status=200)
    cl.reg("fast", [{"name": "db", "timeout_seconds": 0.3}], timeout=5)
    cl.reg("slow", [{"name": "db", "timeout_seconds": 2.0}], timeout=5)

    async def both():
        async with httpx.AsyncClient(base_url=BASE, timeout=30) as ac:
            return await asyncio.gather(
                ac.post("/pods/fast/probe"),
                ac.post("/pods/slow/probe"),
            )

    t0 = time.monotonic()
    r_fast, r_slow = asyncio.run(both())
    wall = time.monotonic() - t0
    j_fast, j_slow = r_fast.json(), r_slow.json()

    assert j_fast["dep_results"][0]["state"] == "TIMEOUT"
    assert j_slow["dep_results"][0]["state"] == "OK"
    # 先超时者 ~0.3s 就返回，整体墙钟仍接近依赖真实耗时（共享任务跑完）
    assert 0.25 < j_fast["duration_ms"] / 1000 < 0.6
    assert wall > 0.8

    recs = cl.probes()["records"]
    db_recs = [r for r in recs if r["url"].endswith("/mock/deps/db")]
    assert len(db_recs) == 1, "同一端点并发应只实发一次"
    assert db_recs[0]["coalesced"] is True
    assert db_recs[0]["waiter_count"] == 2
    waiter_pods = {w["pod_name"] for w in db_recs[0]["waiters"]}
    assert waiter_pods == {"fast", "slow"}
    # 实发请求最终正常结束（没有被先超时者中断）
    assert db_recs[0]["http_status"] == 200
    print("[2] singleflight：1 次实发承载 2 个等待者；fast 先超时、slow 照常 OK ✔")


def test_concurrency_gate_limit(cl):
    """实发并发数受限：4 个不同端点并发探测，上限 2，后两个必须排队且最终成功。"""
    for i in range(4):
        cl.cfg_dep(f"d{i}", delay_ms=400, status=200)
        cl.reg(f"w{i}", [{"name": f"d{i}"}], timeout=3.0)

    async def all_probes():
        async with httpx.AsyncClient(base_url=BASE, timeout=30) as ac:
            return await asyncio.gather(*[
                ac.post(f"/pods/w{i}/probe") for i in range(4)
            ])

    t0 = time.monotonic()
    results = asyncio.run(all_probes())
    wall = time.monotonic() - t0
    assert all(r.json()["passed"] for r in results)

    recs = sorted(cl.probes()["records"], key=lambda r: r["seq"])
    assert len(recs) == 4
    started = [r["started_at"] for r in recs]
    # 分两批：前 2 个立即开始，后 2 个至少等第一批结束（~400ms）才拿到名额
    gaps = [started[2] - started[0], started[3] - started[1]]
    assert all(g > 0.25 for g in gaps), f"并发闸门未生效，启动间隔={gaps}"
    # 全部实际结束后才腾位，整体耗时约两批
    assert wall > 0.7
    assert all(r["elapsed_ms"] > 350 for r in recs)
    print(f"[3] 并发上限 2：4 包分两批，第二批排队 {gaps[0]*1000:.0f}ms，全部成功 ✔")


def test_same_name_replace_stale_round_ignored(cl):
    """同名替换：新 UID 接管；旧 UID 轮次结果不得改写当前 gate。"""
    cl.cfg_dep("cache", delay_ms=600, status=200)
    old = cl.reg("svc", [{"name": "cache"}], timeout=2.0, ready=True)
    old_uid = old["uid"]

    # 旧 UID 探测进行中触发同名替换
    async def race():
        async with httpx.AsyncClient(base_url=BASE, timeout=30) as ac:
            probe_task = asyncio.create_task(ac.post("/pods/svc/probe"))
            await asyncio.sleep(0.1)
            rep = await ac.post("/pods/svc/replace", json={
                "name": "svc", "dependencies": [{"name": "cache"}],
                "timeout_seconds": 2.0, "container_ready": True})
            stale = await probe_task
            return rep.json(), stale.json()

    rep, stale_round = asyncio.run(race())
    new_uid = rep["new_pod"]["uid"]
    assert new_uid != old_uid

    # 旧轮归档但不生效
    assert stale_round["applied"] is False
    assert stale_round["pod_uid"] == old_uid
    assert "替换" in stale_round["note"]
    # 当前 Pod 保持新 UID、gate 仍为 PENDING，没有被旧轮结果改写
    live = cl.c.get("/pods/svc").json()
    assert live["uid"] == new_uid
    assert live["gate"] == "PENDING"
    assert any(h["uid"] == old_uid for h in live["history"])

    # 新 UID 自己的轮次正常生效
    fresh = cl.probe("svc")
    assert fresh["applied"] is True
    assert fresh["pod_uid"] == new_uid
    assert fresh["passed"] is True
    assert cl.c.get("/pods/svc").json()["gate"] == "OPEN"

    # 业务请求返回当前（新）UID
    code, body = cl.biz("svc")
    assert code == 200 and body["serving_uid"] == new_uid
    print("[4] 同名替换：旧 UID 轮次 applied=false，新 UID gate 独立打开并接单 ✔")


def test_unexpected_status_and_business_gate(cl):
    """状态码不符判失败；业务请求只在容器+gate 双就绪时接单并返回 UID。"""
    cl.cfg_dep("auth", delay_ms=0, status=503)
    pod = cl.reg("biz", [{"name": "auth", "expect_status": 200}],
                 timeout=2.0, ready=True)

    rnd = cl.probe("biz")
    assert rnd["passed"] is False
    assert rnd["dep_results"][0]["state"] == "UNEXPECTED_STATUS"
    assert cl.c.get("/pods/biz").json()["gate"] == "CLOSED"

    # 容器就绪但 gate 关闭 → 拒收
    code, body = cl.biz("biz")
    assert code == 503
    assert "gate" in body["detail"]["detail"]

    # 容器不就绪 + gate 关闭 → 拒收，两个原因都列出
    cl.ready("biz", False)
    code, body = cl.biz("biz")
    assert code == 503
    detail = body["detail"]["detail"]
    assert "容器未就绪" in detail and "gate" in detail

    # 依赖恢复 200，探测通过，再打开容器就绪 → 接单并返回 UID
    cl.cfg_dep("auth", delay_ms=0, status=200)
    cl.probe("biz")
    cl.ready("biz", True)
    code, body = cl.biz("biz")
    assert code == 200
    assert body["accepted"] is True
    assert body["serving_uid"] == pod["uid"]

    records = cl.biz_records("biz")
    assert [r["accepted"] for r in records] == [False, False, True]
    print("[5] 非预期状态码 → CLOSED/拒收；双就绪后接单，返回当前 UID ✔")


def test_repeated_probes_reuse_and_archive(cl):
    """每轮独立归档；同一端点串行探测各自实发（singleflight 只合并并发）。"""
    cl.cfg_dep("mq", delay_ms=50, status=200)
    cl.reg("mqpod", [{"name": "mq"}], timeout=2.0)
    cl.probe("mqpod")
    cl.probe("mqpod")
    rounds = cl.rounds("mqpod")
    assert [r["id"] for r in rounds] == [1, 2]
    assert all(r["applied"] and r["passed"] for r in rounds)
    recs = [r for r in cl.probes()["records"] if "/mock/deps/mq" in r["url"]]
    assert len(recs) == 2  # 串行不合并
    print("[6] 轮次档案完整，串行探测各自实发 ✔")
