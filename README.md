# Kubernetes Readiness Gate 本地演练（FastAPI）

模拟 Kubernetes 中「容器就绪 + 共享依赖 readiness gate」的判定过程，全部在一个
FastAPI 进程内完成，依赖端点可预置**可调延迟和状态码**，用于本地演练超时、失败、
同名替换、并发归并等场景。

## 它模拟了什么

- 容器应用启动后，还要等共享依赖（Redis/DB/下游 HTTP 服务…）能响应，Pod 才能接业务流量。
- 每个 Pod 有自己的 **UID**、容器就绪状态、依赖清单和**本轮等待时限**。
- 一轮探测中**所有依赖都在各自时限内通过**，readiness gate 才打开（`OPEN`）。
- 旧 UID 或旧轮次的结果**不能改写当前条件**（同名替换后旧轮仅归档）。
- 业务请求只发给「容器就绪 **且** gate OPEN」的 Pod，返回实际接单的 UID。

## 两个关键并发语义

1. **singleflight（同端点归并）**：多个 Pod 同时探测同一端点（method+URL）时只实发
   一次 HTTP 请求，所有等待者共享结果。每个等待者**各自计时**；先超时者只取消自己的
   等待，共享的实发任务和其他等待者不受影响（`asyncio.shield` 保护）。
2. **实发并发闸门**：实际发出的探测包数受信号量限制（默认 2，由
   `MAX_PROBE_CONCURRENCY` 配置）。请求**实际结束**（收到响应或报错）后才释放名额，
   排队中的请求拿不到名额不会发包，发包记录里可查 `wait_before_send_ms` 排队时长。

## 探测队列修复：过期让位 + 同端点重新排队

**修复前的问题**：共享探测在信号量队列里等待时，等待者可能已各自超时；但
`shield` 让实发任务继续存活，它拿到名额后**仍会发出一个已无人等待的 HTTP 包**，
白白占着名额直到请求结束，把后面本可在时限内就绪的其他端点探测顶到超时。
另外，同端点的新探测会被并入这个「已死」的排队飞行体，跟着一起超时。

修复后的队列规则（见 `app/engine.py`）：

1. **保留原排位、独立计时**：每个飞行体（一次共享探测）持有自己的信号量排队位次，
   等待者超时只把自己从该飞行体的 `live_waiters` 摘除，不影响排位和其他 Pod；
   只要还有任一 Pod 在自己的时限内等待，拿到名额后照常发包。
2. **全员超时则跳过发包**：飞行体拿到名额的第一时间检查存活等待者，若已全部超时，
   记录置为 `SKIPPED`、**不发 HTTP 包并立即释放名额**，后续端点按 FIFO 顶上。
3. **同端点重新排队尾**：同端点再来探测时，若旧飞行体仍在排队且已无存活等待者，
   **不并入**旧飞行体，而是新建飞行体到信号量**队尾**重新排队；旧飞行体之后自行跳过。
4. **发包中仍可归并**：若旧飞行体已经在发包（HTTP 请求未结束），新探测继续归并
   搭车，直到该 HTTP 请求**实际结束**才腾出端点位次。

`/probe-records` 中每条记录新增 `state`（`QUEUED`/`SENDING`/`SKIPPED`）、
`skipped`、`skip_reason`、`live_waiter_count`，等待者带 `timed_out` 标记，
可直接核对「实际发包顺序」和「过期探测是否让位」。

## 启动

### Docker Compose（推荐）

```bash
docker compose up --build
# 控制台   http://localhost:8000/
# Swagger  http://localhost:8000/docs
```

### 本地直接运行

```bash
python -m venv .venv
.venv/bin/pip install -r requirements.txt
APP_BASE_URL=http://127.0.0.1:8000 MAX_PROBE_CONCURRENCY=2 \
  .venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000
```

> `APP_BASE_URL` 是探测流量访问本服务 mock 端点时使用的基址；容器内用回环地址。

## API 一览（均在 /docs 可交互调用）

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| POST | `/mock/deps/{name}/config` | 预置依赖延迟(ms)与状态码 |
| GET  | `/mock/deps/{name}` | 模拟依赖端点 |
| POST | `/pods` | 登记 Pod（UID 自动生成或外部指定、依赖、时限、容器就绪） |
| GET  | `/pods`、`/pods/{name}` | 查询 Pod 现状 |
| PUT  | `/pods/{name}/container-ready` | 更新容器就绪状态 |
| POST | `/pods/{name}/replace` | 同名替换：新 UID、归档旧 UID、gate 复位 PENDING |
| POST | `/pods/{name}/probe` | 触发一轮探测，返回该轮完整结果 |
| POST | `/pods/{name}/business` | 试发业务请求；双就绪才接单，返回 `serving_uid` |
| GET  | `/rounds?pod=` | 每轮探测的不可变档案（含 `applied` 是否对当前 UID 生效） |
| GET  | `/probe-records` | 实际发包记录（归并等待者、排队/实发耗时、HTTP 状态） |
| GET  | `/business-records?pod=` | 业务接单/拒收记录 |
| POST | `/admin/reset` | 清空全部内存状态 |

## 演练步骤（短时限先超时 → 同名替换 → 接单）

```bash
# 1. 依赖延迟 1s
curl -XPOST localhost:8000/mock/deps/redis/config \
  -H 'Content-Type: application/json' -d '{"delay_ms":1000,"status":200}'

# 2. 登记 Pod，等待时限只有 0.3s，容器已就绪
curl -XPOST localhost:8000/pods -H 'Content-Type: application/json' -d '{
  "name":"web","dependencies":[{"name":"redis"}],
  "timeout_seconds":0.3,"container_ready":true}'

# 3. 探测 → TIMEOUT，gate=CLOSED（0.3s 即返回，不会傻等 1s）
curl -XPOST localhost:8000/pods/web/probe

# 4. 业务请求 → 503 拒收（gate 未打开）
curl -XPOST localhost:8000/pods/web/business

# 5. 同名替换（新 UID、时限放宽到 2s）
curl -XPOST localhost:8000/pods/web/replace -H 'Content-Type: application/json' -d '{
  "name":"web","dependencies":[{"name":"redis"}],
  "timeout_seconds":2.0,"container_ready":true}'

# 6. 再探 → OK，gate=OPEN；业务请求接单并返回新 UID
curl -XPOST localhost:8000/pods/web/probe
curl -XPOST localhost:8000/pods/web/business

# 7. 查每轮结果与实际发包记录
curl localhost:8000/rounds
curl localhost:8000/probe-records
```

## 测试

```bash
pip install -r requirements.txt   # 含 pytest / pytest-asyncio
pytest -q                         # 进程内队列单元测试 + HTTP 端到端测试
pytest -s tests/test_e2e.py       # 只跑端到端（子进程启动真实 uvicorn）
```

- `tests/test_engine_queue.py`：不起服务的确定性单元测试，用假发包闸门验证
  排队位次、全员超时跳过、同端点队尾重排、发包中归并四个状态机不变量。
- `tests/test_e2e.py`：以子进程方式启动真实 uvicorn，通过 HTTP 端到端验证
  9 个场景：短时限先超时与恢复、singleflight 归并+独立计时、并发闸门分批、
  同名替换旧轮失效、非预期状态码与业务 gate 拒收/接单、轮次档案完整性，以及
  本次修复的三个场景：

- `[7]` **过期探测让位**：两个慢依赖占满名额，短时限探测排队中超时后标记
  `SKIPPED`、不发无用包并立即释放名额，后入队的 Pod 在自己时限内正常 OK；
- `[8]` **同端点重新排队尾**：已全员超时的排队飞行体不再接收归并，同端点新探测
  新建飞行体排到队尾，旧飞行体保留原位次直到拿名额时自行跳过；
- `[9]` **发包中继续归并（回归防护）**：已在发包的飞行体继续承载新等待者，
  HTTP 请求实际结束后才腾位。

## /docs 复现「过期探测让位」的手动步骤

在 Swagger（`/docs`）或控制台（`/`）按序操作，并发上限保持默认 2：

1. `POST /mock/deps/{a,b,c,d}/config`：`a,b` 延迟 1000ms；`c,d` 延迟 300ms，均 200。
2. `POST /pods` 登记 4 个 Pod：`pa/pb` 时限 3s；`pc` 依赖 c、时限 0.25s；
   `pd` 依赖 d、时限 2s，容器就绪状态随意。
3. 几乎同时触发 `pa`、`pb`、`pc` 的 `/probe`（占满两个名额，pc 排队）；
   等约 0.6s（pc 已超时）后再触发 `pd` 的 `/probe`。
4. `GET /rounds?pod=pc` → 依赖 c 为 `TIMEOUT`；`GET /rounds?pod=pd` → 依赖 d 为
   `OK`、`passed=true`（本可就绪的 Pod 没有被死包顶超时）。
5. `GET /probe-records` 核对实际发包顺序：a、b 为 `SENDING`；c 为 `SKIPPED`
   （`http_status=null`、有 `skip_reason`、等待者 `timed_out=true`）；d 在 a/b
   释放名额后 `SENDING` 且 200。
6. `POST /pods/pd/business`（容器已就绪时）返回 200 与 `serving_uid`，证明 Pod
   能正常接单。

> 用修复前的引擎重复本步骤，c 会显示为 `SENDING` 且 `http_status=200`
> （发出了无人等待的无用包，多占约 300ms 名额）。

## 目录结构

```
app/
  models.py    # Pod / Round / ProbeRecord / Waiter 等内存模型与请求体
  store.py     # 进程内集中注册表
  engine.py    # ProbeEngine：singleflight + 并发信号量 + 独立计时 + 过期让位/重排队
  main.py      # FastAPI 路由（mock 依赖、Pod、探测、业务、档案）
  static/index.html  # 演练控制台
tests/test_e2e.py
docker-compose.yml / Dockerfile / requirements.txt
```

## 已知边界（余项）

- 状态仅保存在单进程内存，重启即清空；未做多副本持久化/分布式锁，信号量与
  singleflight 队列也都是进程内语义。
- 零依赖 Pod 探测时按「空集合全部通过」处理，gate 直接 `OPEN`。
- singleflight 的归并键是 `method + URL`，不区分请求头/请求体。
- 探测超时是每依赖独立计时（`timeout_seconds` 可在依赖项上单独覆盖），
  不是整轮统一截止时间。
- 「全员超时跳过」依据的是各等待者独立计时后回写的 `timed_out` 标记；极端
  情况下等待者超时回调尚未被事件循环调度时，新探测可能并入仍标记存活的排队
  飞行体（此时本就还有等待者，语义仍然正确，只是少一次重排队）。
- 跳过的探测不产生真实 HTTP 调用，因此 `elapsed_ms` 为 `null`；其
  `wait_before_send_ms` 表示从入队到拿名额被跳过的排队时长。
