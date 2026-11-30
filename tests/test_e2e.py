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


def _dep_records(records, dep):
    out = [r for r in records if r["url"].endswith(f"/mock/deps/{dep}")]
    return sorted(out, key=lambda r: r["seq"])


def test_expired_queued_probe_skips_and_yields_slot(cl):
    """[修复] 排队中超时的共享探测拿到名额时全员已超时 → 跳过发包并立即让位。

    布局（并发上限 2）：a、b 两个慢端点先占满名额；c 以 0.25s 短时限排队，
    0.5s 后即超时；d 在 c 超时之后才入队。旧实现会让 c 在 ~1.0s 拿到名额后
    仍然发出一个无人等待的 HTTP 包，把 d 顶到 ~2.0s 才发出，导致本可在 2s
    时限内就绪的 d 超时。修复后 c 跳过发包、立即释放名额，d ~1.0s 即发出。
    """
    cl.cfg_dep("a", delay_ms=1000, status=200)
    cl.cfg_dep("b", delay_ms=1000, status=200)
    cl.cfg_dep("c", delay_ms=300, status=200)
    cl.cfg_dep("d", delay_ms=300, status=200)
    cl.reg("pa", [{"name": "a"}], timeout=3.0)
    cl.reg("pb", [{"name": "b"}], timeout=3.0)
    cl.reg("pc", [{"name": "c"}], timeout=0.25)
    cl.reg("pd", [{"name": "d"}], timeout=2.0)

    async def scenario():
        async with httpx.AsyncClient(base_url=BASE, timeout=30) as ac:
            # 错开创建，保证信号量 FIFO 排队顺序为 a -> b -> c -> d
            t_a = asyncio.create_task(ac.post("/pods/pa/probe"))
            await asyncio.sleep(0.05)
            t_b = asyncio.create_task(ac.post("/pods/pb/probe"))
            await asyncio.sleep(0.05)
            t_c = asyncio.create_task(ac.post("/pods/pc/probe"))
            await asyncio.sleep(0.6)  # 此时 c 已在 0.25s 超时且处理完成
            t_d = asyncio.create_task(ac.post("/pods/pd/probe"))
            r_a, r_b, r_c, r_d = await asyncio.gather(t_a, t_b, t_c, t_d)
            return [r.json() for r in (r_a, r_b, r_c, r_d)]

    t0 = time.monotonic()
    rounds = asyncio.run(scenario())
    wall = time.monotonic() - t0
    by_pod = {r["pod_name"]: r for r in rounds}

    # c 独立计时，0.25s 即超时；d 本可就绪，必须成功而不是被死包顶超时
    assert by_pod["pc"]["dep_results"][0]["state"] == "TIMEOUT"
    assert by_pod["pd"]["dep_results"][0]["state"] == "OK", \
        "过期探测未让位，d 被无意义发包顶到超时"
    assert by_pod["pd"]["passed"] is True
    # 让位后整体只需两批（~1.3s），旧实现需要三批（~2.3s）
    assert wall < 1.9, f"过期死包仍占用名额，墙钟耗时 {wall:.2f}s"

    recs = cl.probes()["records"]
    c_recs = _dep_records(recs, "c")
    d_recs = _dep_records(recs, "d")
    assert len(c_recs) == 1 and len(d_recs) == 1
    c_rec, d_rec = c_recs[0], d_recs[0]
    # c：标记为跳过、没有实际 HTTP 状态/耗时，排队时长约 1s（拿到名额才跳过）
    assert c_rec["skipped"] is True
    assert c_rec["state"] == "SKIPPED"
    assert c_rec["http_status"] is None
    assert c_rec["elapsed_ms"] is None
    assert c_rec["skip_reason"]
    assert c_rec["waiters"][0]["timed_out"] is True
    assert c_rec["live_waiter_count"] == 0
    assert 0.8 < c_rec["wait_before_send_ms"] / 1000 < 1.25
    # d：正常实发，且在第一批（a/b）释放名额后立即发出，没有再等一个死包
    assert d_rec["state"] == "SENDING" and d_rec["skipped"] is False
    assert d_rec["http_status"] == 200
    assert d_rec["started_at"] - c_rec["finished_at"] >= -0.05
    print(f"[7] 过期探测让位：c 跳过发包（排队 {c_rec['wait_before_send_ms']:.0f}ms），"
          f"d 如期 OK，墙钟 {wall:.2f}s ✔")


def test_same_endpoint_requeues_at_tail_after_death(cl):
    """[修复] 同端点新探测不并入已全员超时的排队飞行体，而是到队尾重新排队。

    布局（并发上限 2）：a、b 两个慢端点先占满名额；x 以 0.25s 短时限排在
    其后，尚未拿到名额就超时（飞行体仍保留信号量排队位次）；c 与同端点的
    新探测 x2 之后依次入队。x2 必须新建飞行体排到队尾，不能并入死飞行体。
    """
    cl.cfg_dep("a", delay_ms=900, status=200)
    cl.cfg_dep("b", delay_ms=900, status=200)
    cl.cfg_dep("x", delay_ms=300, status=200)
    cl.cfg_dep("c", delay_ms=200, status=200)
    # px 用 0.25s 短时限先超时；px2 对同端点用 2s 时限重新发起探测
    cl.reg("pa", [{"name": "a"}], timeout=3.0)
    cl.reg("pb", [{"name": "b"}], timeout=3.0)
    cl.reg("px", [{"name": "x"}], timeout=0.25)
    cl.reg("px2", [{"name": "x", "timeout_seconds": 2.0}], timeout=3.0)
    cl.reg("pc", [{"name": "c"}], timeout=3.0)

    async def scenario():
        async with httpx.AsyncClient(base_url=BASE, timeout=30) as ac:
            # 错开创建，保证信号量 FIFO 排队顺序为 a -> b -> x -> c -> x2
            t_a = asyncio.create_task(ac.post("/pods/pa/probe"))
            await asyncio.sleep(0.05)
            t_b = asyncio.create_task(ac.post("/pods/pb/probe"))
            await asyncio.sleep(0.05)
            t_x = asyncio.create_task(ac.post("/pods/px/probe"))
            # 等足 px 的 0.25s 时限并留出事件轮询余量，确保超时已处理、
            # x 飞行体已无存活等待者，但仍占着信号量队首的排队位次
            await asyncio.sleep(0.6)
            t_c = asyncio.create_task(ac.post("/pods/pc/probe"))
            await asyncio.sleep(0.05)
            # 同端点再来一次：必须新建飞行体排到 c 之后，不能并入死飞行体
            t_x2 = asyncio.create_task(ac.post("/pods/px2/probe"))
            return [r.json() for r in
                    await asyncio.gather(t_a, t_b, t_x, t_c, t_x2)]

    t0 = time.monotonic()
    rounds = asyncio.run(scenario())
    wall = time.monotonic() - t0
    by_pod = {r["pod_name"]: r for r in rounds}

    # 第一次 x 超时；重新排队后的第二次 x 在时限内成功
    assert by_pod["px"]["dep_results"][0]["state"] == "TIMEOUT"
    assert by_pod["px2"]["dep_results"][0]["state"] == "OK"
    assert by_pod["px2"]["passed"] is True
    assert by_pod["pc"]["passed"] is True
    # 时序：a/b 在 0.9s 结束 → 死 x 立即跳过让位 → c 第二批 → 新 x 队尾
    # 第三批。修复后整体约 1.1s；旧实现死 x 仍实发 0.3s，整体约 1.4s 且
    # px2 会被并入死飞行体一起超时。
    assert 0.9 < wall < 1.7, f"墙钟 {wall:.2f}s 不符合让位+队尾重排预期"

    x_recs = _dep_records(cl.probes()["records"], "x")
    assert len(x_recs) == 2, "同端点新探测必须产生独立的新飞行体"
    first, second = x_recs
    assert first["skipped"] is True and first["state"] == "SKIPPED"
    assert second["skipped"] is False and second["http_status"] == 200
    # 新飞行体 seq 更大（队尾），且在 c 之后才真正发包
    c_rec = _dep_records(cl.probes()["records"], "c")[0]
    assert second["seq"] > c_rec["seq"]
    assert second["started_at"] > c_rec["started_at"]
    # 死飞行体在第一批结束时刻（~0.9s）才跳过，证明它一直保留原排队位次
    assert 0.8 < first["wait_before_send_ms"] / 1000 < 1.15
    print(f"[8] 同端点重排队尾：旧 x 跳过、新 x 独立实发成功（seq {first['seq']}→"
          f"{second['seq']}），墙钟 {wall:.2f}s ✔")


def test_inflight_request_keeps_coalescing_until_http_finishes(cl):
    """[回归防护] 已在发包的飞行体继续归并，直到 HTTP 请求实际结束才腾位。"""
    cl.cfg_dep("k", delay_ms=800, status=200)
    cl.reg("k1", [{"name": "k"}], timeout=3.0)
    cl.reg("k2", [{"name": "k", "timeout_seconds": 0.3}], timeout=3.0)

    async def scenario():
        async with httpx.AsyncClient(base_url=BASE, timeout=30) as ac:
            t1 = asyncio.create_task(ac.post("/pods/k1/probe"))
            await asyncio.sleep(0.15)  # 确保 k1 已拿到名额、HTTP 进行中
            t2 = asyncio.create_task(ac.post("/pods/k2/probe"))
            r1, r2 = await asyncio.gather(t1, t2)
            return r1.json(), r2.json()

    r1, r2 = asyncio.run(scenario())
    assert r1["dep_results"][0]["state"] == "OK"
    # k2 时限 0.3s，加入时请求已发出 0.15s，剩余等待不足 → 独立超时
    assert r2["dep_results"][0]["state"] == "TIMEOUT"

    k_recs = _dep_records(cl.probes()["records"], "k")
    assert len(k_recs) == 1, "发包中的同端点探测必须归并，不能新建飞行体"
    rec = k_recs[0]
    assert rec["state"] == "SENDING" and rec["skipped"] is False
    assert rec["http_status"] == 200 and rec["coalesced"] is True
    assert rec["waiter_count"] == 2
    assert {w["pod_name"] for w in rec["waiters"]} == {"k1", "k2"}
    # 先超时者标记为超时，但请求实际跑完才结束（名额未提前释放）
    assert rec["elapsed_ms"] > 700
    print("[9] 发包中继续归并：1 次实发承载 2 等待者，HTTP 实际结束才腾位 ✔")
