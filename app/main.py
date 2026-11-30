"""FastAPI 应用：readiness gate 本地演练控制面。

启动后访问：
  /        演练控制台（静态页面）
  /docs    Swagger UI，可直接登记 Pod、触发探测、替换 Pod、试发业务请求
"""
from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse

from .engine import ProbeEngine
from .models import (
    BusinessRecord,
    ContainerReadyRequest,
    DepMockConfigRequest,
    DepResult,
    DepState,
    GateStatus,
    Pod,
    PodRegisterRequest,
)
from .store import store

BASE_URL = os.environ.get("APP_BASE_URL", "http://127.0.0.1:8000")
MAX_PROBE_CONCURRENCY = int(os.environ.get("MAX_PROBE_CONCURRENCY", "2"))

app = FastAPI(
    title="Kubernetes Readiness Gate 本地演练",
    version="1.1.0",
    description=(
        "模拟 Pod 容器就绪 + 共享依赖 readiness gate。"
        "依赖端点可预置延迟与状态码；同端点并发探测只实发一次（singleflight）；"
        "实发并发受限；排队中全员超时的共享探测跳过发包并立即让位，同端点新探测"
        "到队尾重新排队；旧 UID/旧轮结果不能改写当前 gate 条件。"
    ),
)
engine = ProbeEngine(store, base_url=BASE_URL,
                     max_concurrency=MAX_PROBE_CONCURRENCY)


# --------------------------------------------------------------------------- #
# 模拟依赖端点：可调延迟、可调状态码
# --------------------------------------------------------------------------- #
@app.post("/mock/deps/{name}/config", tags=["模拟依赖"],
          summary="预置依赖端点的响应延迟(ms)和 HTTP 状态码")
async def config_dep(name: str, body: DepMockConfigRequest):
    store.dep_mocks[name] = body
    return {"name": name, "delay_ms": body.delay_ms, "status": body.status}


@app.get("/mock/deps/{name}", tags=["模拟依赖"],
         summary="模拟共享依赖端点（延迟/状态码可预置）")
async def mock_dep(name: str):
    cfg = store.dep_mocks.get(name, DepMockConfigRequest(delay_ms=0, status=200))
    if cfg.delay_ms:
        await asyncio.sleep(cfg.delay_ms / 1000)
    return JSONResponse(
        status_code=cfg.status,
        content={"dep": name, "delay_ms": cfg.delay_ms,
                 "status": cfg.status, "ts": time.time()},
    )


@app.post("/mock/business", tags=["模拟依赖"],
          summary="模拟业务处理端点（gate 打开后 Pod 接单时调用）")
async def mock_business():
    await asyncio.sleep(0.01)
    return {"accepted": True, "ts": time.time()}


# --------------------------------------------------------------------------- #
# Pod 登记与状态
# --------------------------------------------------------------------------- #
@app.post("/pods", tags=["Pod 管理"],
          summary="登记 Pod（写入 UID、依赖、等待时限、容器就绪状态）")
async def register_pod(body: PodRegisterRequest):
    existing = store.get_pod(body.name)
    if existing is not None:
        raise HTTPException(
            status_code=409,
            detail=f"Pod {body.name} 已存在（uid={existing.uid}）；"
                   f"同名替换请调用 /pods/{body.name}/replace",
        )
    pod = Pod(
        name=body.name,
        dependencies=body.dependencies,
        timeout_seconds=body.timeout_seconds,
        container_ready=body.container_ready,
        uid=body.uid,
    )
    with store.lock:
        store.pods[pod.name] = pod
    return pod.to_dict()


@app.get("/pods", tags=["Pod 管理"], summary="列出全部 Pod 当前状态")
async def list_pods():
    return [p.to_dict() for p in store.pods.values()]


@app.get("/pods/{name}", tags=["Pod 管理"], summary="查询单个 Pod 状态")
async def get_pod(name: str):
    return store.require_pod(name).to_dict()


@app.put("/pods/{name}/container-ready", tags=["Pod 管理"],
         summary="更新容器就绪状态（对应 K8s container readiness）")
async def set_container_ready(name: str, body: ContainerReadyRequest):
    pod = store.require_pod(name)
    pod.container_ready = body.ready
    pod.updated_at = time.time()
    return pod.to_dict()


@app.post("/pods/{name}/replace", tags=["Pod 管理"],
          summary="替换同名 Pod：生成新 UID、归档旧 UID、gate 复位为 PENDING")
async def replace_pod(name: str, body: PodRegisterRequest | None = None):
    old = store.get_pod(name)
    if old is None:
        raise HTTPException(status_code=404, detail=f"Pod {name} 不存在")
    archived = {
        "uid": old.uid,
        "registered_at": old.registered_at,
        "updated_at": old.updated_at,
        "last_gate": old.gate.value,
        "last_round_id": old.current_round_id,
        "replaced_at": time.time(),
    }
    deps = body.dependencies if body and body.dependencies else old.dependencies
    timeout = body.timeout_seconds if body else old.timeout_seconds
    container_ready = body.container_ready if body else False
    new_pod = Pod(name=name, dependencies=deps, timeout_seconds=timeout,
                  container_ready=container_ready,
                  uid=body.uid if body and body.uid else None)
    new_pod.history = old.history + [archived]
    new_pod.registered_at = time.time()
    with store.lock:
        store.pods[name] = new_pod
    return {
        "replaced": True,
        "old_uid": archived["uid"],
        "new_pod": new_pod.to_dict(),
    }


# --------------------------------------------------------------------------- #
# 探测：每轮独立档案 + UID 生效校验
# --------------------------------------------------------------------------- #
async def _run_round(pod: Pod) -> dict:
    rnd = store.new_round(pod)
    # 各依赖分别计时，并发探测；Pod 级时限作为每个依赖的默认等待时限
    tasks = []
    for dep in pod.dependencies:
        timeout = dep.timeout_seconds or pod.timeout_seconds
        tasks.append(engine.probe_dep(
            pod_name=pod.name, pod_uid=pod.uid, round_id=rnd.id,
            dep_name=dep.name, key=dep.key(), method=dep.method,
            url=dep.resolved_url(), timeout_seconds=timeout,
        ))
    results: list[DepResult] = await asyncio.gather(*tasks)
    rnd.dep_results = results

    # 状态码必须与依赖预置期望一致才算通过
    for dep, res in zip(pod.dependencies, results):
        if res.state == DepState.OK and res.http_status != dep.expect_status:
            res.state = DepState.UNEXPECTED_STATUS
            res.detail = (f"期望状态码 {dep.expect_status}，"
                          f"实际 {res.http_status}")

    passed = all(r.state == DepState.OK for r in results)
    rnd.passed = passed

    # 关键：只有当前 UID 的当前轮才能改写 gate；旧 UID/旧轮结果一律不生效
    current = store.get_pod(pod.name)
    still_current = (
        current is not None
        and current.uid == pod.uid
        and current.current_round_id == rnd.id
    )
    if still_current:
        current.gate = GateStatus.OPEN if passed else GateStatus.CLOSED
        current.updated_at = time.time()
        rnd.gate_after = current.gate
        rnd.applied = True
    else:
        rnd.applied = False
        rnd.note = ("轮次结束时 Pod 已被同名替换（UID/轮次不匹配），"
                    "结果仅归档，不改写当前 gate 条件")
        live = store.get_pod(pod.name)
        rnd.gate_after = live.gate if live else None

    rnd.finished_at = time.time()
    return rnd.to_dict()


@app.post("/pods/{name}/probe", tags=["Readiness Gate"],
          summary="触发一轮依赖探测；全部依赖在时限内通过才打开 gate")
async def probe_pod(name: str):
    pod = store.require_pod(name)
    return await _run_round(pod)


# --------------------------------------------------------------------------- #
# 业务请求：只发给容器与 gate 均就绪的 Pod
# --------------------------------------------------------------------------- #
@app.post("/pods/{name}/business", tags=["业务接单"],
          summary="试发业务请求；仅容器就绪且 gate OPEN 的 Pod 接单，返回接单 UID")
async def business_request(name: str):
    start = time.monotonic()
    pod = store.require_pod(name)
    seq = store.next_business_seq()
    reasons = []
    if not pod.container_ready:
        reasons.append("容器未就绪(container_ready=false)")
    if pod.gate != GateStatus.OPEN:
        reasons.append(f"readiness gate 未打开(gate={pod.gate.value})")

    if reasons:
        rec = BusinessRecord(
            seq=seq, pod_name=name, pod_uid=pod.uid, accepted=False,
            detail="拒收：" + "；".join(reasons),
            elapsed_ms=(time.monotonic() - start) * 1000,
        )
        with store.lock:
            store.business_records.append(rec)
        raise HTTPException(status_code=503, detail=rec.to_dict())

    # 条件满足：实际向模拟业务端点发包
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.post(engine._absolute_url("/mock/business"))
        ok = resp.status_code == 200
        detail = f"已接单并调用 /mock/business，HTTP {resp.status_code}"
    except Exception as exc:
        ok = False
        detail = f"业务端点调用失败：{type(exc).__name__}: {exc}"

    rec = BusinessRecord(
        seq=seq, pod_name=name, pod_uid=pod.uid, accepted=ok,
        detail=detail, elapsed_ms=(time.monotonic() - start) * 1000,
    )
    with store.lock:
        store.business_records.append(rec)
    return {"accepted": True, "serving_uid": pod.uid,
            "pod_name": name, "record": rec.to_dict()}


# --------------------------------------------------------------------------- #
# 档案查询：每轮结果 + 实际发包记录
# --------------------------------------------------------------------------- #
@app.get("/rounds", tags=["档案查询"], summary="查询各轮探测结果（可按 Pod 过滤）")
async def get_rounds(pod: str | None = None):
    return [r.to_dict() for r in store.list_rounds(pod)]


@app.get("/probe-records", tags=["档案查询"],
         summary="查询实际发包记录（含归并等待者、排队/实发耗时、SKIPPED 跳过）")
async def get_probe_records():
    return {
        "max_probe_concurrency": MAX_PROBE_CONCURRENCY,
        "records": [r.to_dict() for r in store.list_probe_records()],
    }


@app.get("/business-records", tags=["档案查询"],
         summary="查询业务请求接单记录（可按 Pod 过滤）")
async def get_business_records(pod: str | None = None):
    return [r.to_dict() for r in store.list_business_records(pod)]


# --------------------------------------------------------------------------- #
# 管理与控制台
# --------------------------------------------------------------------------- #
@app.post("/admin/reset", tags=["管理"], summary="清空全部内存状态")
async def reset_all():
    store.reset()
    return {"reset": True}


@app.get("/healthz", tags=["管理"], summary="健康检查")
async def healthz():
    return {"ok": True,
            "max_probe_concurrency": MAX_PROBE_CONCURRENCY,
            "pods": len(store.pods)}


@app.get("/", include_in_schema=False, summary="演练控制台")
async def dashboard():
    page = Path(__file__).parent / "static" / "index.html"
    return FileResponse(page)
