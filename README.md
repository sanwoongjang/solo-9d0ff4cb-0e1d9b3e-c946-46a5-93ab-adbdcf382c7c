# UPS 固定端口换代接入服务

机房 UPS 状态查询在**更换服务进程**时必须保住原来的 TCP 端口。本项目用 Python
实现一个常驻接入服务：前端 TCP 端口由网关进程一次性绑定、换代期间绝不重绑；
UPS 查询由网关拉起的**本地 HTTP 子进程**（代际 generation）应答，返回 UPS
样例状态与子进程 PID；FastAPI 控制面提供启动 / 停止 / 重启 / 模拟启动失败接口。

换代期间的连接语义（全部由自动化自测断言）：

- 监控客户端先连上固定端口，之后才发查询请求。**收到查询首字节之前**连接只是
  被"保留"在空连池里，**不占查询等待位**；空连上限 `UPS_MAX_EMPTY_CONNECTIONS`，
  满时提前关闭池内最早接入、仍未发数据的一条连接以接纳新连接；单条空连最多等
  `UPS_FIRST_BYTE_TIMEOUT` 秒，超时直接关闭（不发 HTTP 响应）；
- **收到首字节才占查询等待位**，排队期限从首字节到达起算。排满立即返回
  `503 queue_full`；在 `UPS_WAIT_TIMEOUT` 内没有就绪进程则返回 `503 no_ready_worker`；
- 分派时绑定**那一刻的现役进程**，首字节与此后所有字节按客户端原始顺序原样透传；
  每条已分派连接与某一代后端 1:1 钉死，不做 HTTP 重写/重试；
- 旧进程退出 / 被替换时，关闭它已接手的全部前端连接；**发到一半的响应就地截断，
  绝不会交给新进程续写**；
- 启动失败不影响已有 active 代际；无 active 时端口与两条队列照常工作，可再次 start 恢复。

## 架构

```
                        宿主机 / 机房客户端
                                   │  不变的 TCP 端口 :8080
                                   ▼
        ┌─────────────────────────────────────────────────────┐
        │  ups_gateway.main（单进程，一个 asyncio 事件循环）      │
        │                                                         │
        │  FrontRelay (relay.py)          FastAPI 控制面 :8000    │
        │  asyncio.start_server           /control/start|stop…   │
        │  固定绑定 0.0.0.0:8080          Supervisor（同循环）   │
        │  空连池 → 首字节 → 查询排队 →  ──────►  代际状态机/事件日志 │
        │  钉定代际/双向泵                                        │
        └──────────────┬───────────────────────┬───────────────┘
                       │ 127.0.0.1:<随机端口>    │ subprocess（独立进程组）
                       ▼                        ▼
              Generation gen-001…N     ups_gateway.worker（HTTP 子进程）
              （ready 后原子切换）       /ups/status  → UPS 样例 + pid + generation
                                        /ups/partial → 慢速分块流（截断演练）
                                        /healthz      → 就绪探测
                                        UPS_FAIL_START=1 → 启动即失败(rc=3)
```

- 前端中继是**协议无关的裸 TCP 字节中继**，所以"首字节先到、再按当时现役进程分派、
  半截响应不跨进程续写"是结构上的保证：收到首字节才占等待位，分派后只连一次该代际
  后端，任一端结束即整条拆除。中继只读"首字节所在的那一块"用于判定空连阶段结束，
  不做 HTTP 解析；这一块随后原样先写给后端，保证字节顺序不变。
- 控制面与中继同进程同循环，共享 `Supervisor` 状态；start/stop 用锁串行化，
  数据面（中继）不持有该锁，换代不阻塞接入。

## 目录

```
ups_gateway/
  config.py       环境变量配置（端口、队列上限、超时、宽限）
  events.py       环形事件日志（/control/events）
  supervisor.py   Generation 代际管理：拉起/健康探测/原子切换/排队唤醒/退役关连接
  relay.py        固定端口 TCP 中继：有界等待队列、503、连接钉定、双向泵
  control.py      FastAPI 控制面
  worker.py       UPS 样例 HTTP 子进程（FastAPI + uvicorn）
  main.py         入口：启动中继 + 控制面 + 自动拉起第一代 worker；信号优雅关停
scripts/
  demo.sh         对 Compose 栈的交互式 curl 走查
  e2e_check.py    63 项端到端断言（--mode spawn 自拉起 / --mode target 打已运行栈）
examples/api-examples.md   可复制的 curl API 样例与预期输出
Dockerfile / docker-compose.yml / requirements.txt
REPORT.md         收尾报告：做成了什么、实测结果、剩余事项
```

## 快速开始（Docker Compose）

```bash
docker compose up --build -d
docker compose ps
curl -s http://localhost:8000/healthz
curl -s http://localhost:8080/ups/status | python3 -m json.tool
bash scripts/demo.sh
python3 scripts/e2e_check.py --mode target \
  --control-url http://localhost:8000 --front-host 127.0.0.1 --front-port 8080
docker compose down
```

宿主机端口冲突时：

```bash
UPS_FRONT_HOST_PORT=18080 UPS_CONTROL_HOST_PORT=18000 docker compose up --build -d
```

## 本地直接运行（无 Docker）

需要 Python 3.11+ 并安装依赖：

```bash
python3 -m pip install -r requirements.txt
python3 -m ups_gateway.main
# 另开终端：
curl -s http://127.0.0.1:8080/ups/status
curl -s -X POST http://127.0.0.1:8000/control/start -H 'Content-Type: application/json' -d '{}'
```

一键自测（脚本会自选空闲端口、用紧凑超时拉起隔离网关，跑完自动回收）：

```bash
python3 scripts/e2e_check.py --mode spawn
```

## 配置项（环境变量）

| 变量 | 默认（代码） | Compose 默认 | 说明 |
|---|---|---|---|
| `UPS_FRONT_HOST` / `UPS_FRONT_PORT` | `0.0.0.0` / `8080` | 同 | UPS 查询前端固定监听地址/端口，换代不变 |
| `UPS_CONTROL_HOST` / `UPS_CONTROL_PORT` | `0.0.0.0` / `8000` | 同 | FastAPI 控制面 |
| `UPS_WORKER_HOST` | `127.0.0.1` | 同 | worker 子进程回环监听地址 |
| `UPS_MAX_EMPTY_CONNECTIONS` | `64` | `16` | 尚未发送查询首字节的空连上限；满时提前关闭最早的空连 |
| `UPS_FIRST_BYTE_TIMEOUT` | `10` | `5` | 空连等待首字节的最长秒数，超时直接关闭（无 HTTP 响应） |
| `UPS_MAX_WAITING` | `64` | `16` | 已收到首字节的查询排队上限，排满立即 503 queue_full |
| `UPS_WAIT_TIMEOUT` | `10` | `5` | 查询排队等待就绪进程的最长秒数（从首字节起算），超时 503 |
| `UPS_START_TIMEOUT` | `15` | `15` | 新 worker 等待 `/healthz` 就绪的最长秒数 |
| `UPS_HEALTH_POLL_INTERVAL` | `0.25` | `0.25` | 就绪探测间隔 |
| `UPS_STOP_GRACE` | `4` | `3` | 旧进程 SIGTERM 后宽限秒数，超时 SIGKILL 进程组 |
| `UPS_AUTOSTART` | `1` | `1` | 网关启动后自动拉起第一代 worker |

## 控制面 API 一览

| 方法与路径 | 作用 |
|---|---|
| `GET /healthz` | 控制面存活探针 |
| `GET /control/status` | 前端端口、active 代际、空连数、查询排队数、计数器、全部代际状态 |
| `GET /control/events?limit=N` | 关键动作事件流（换代/排队/拒绝/超时/关连接/失败） |
| `POST /control/start` | 拉起新一代并原子切换、退役旧代际；body `{"simulate_failure": false}` |
| `POST /control/simulate-start-failure` | 显式模拟启动失败（等价 `simulate_failure:true`） |
| `POST /control/stop` | 撤下 active 并停止所有在跑代际；前端端口继续接入排队 |
| `POST /control/restart` | stop → start 的显式换代（演示无就绪窗口） |

UPS 查询面（经固定端口，由中继透传到当前代际 worker）：

| 路径 | 说明 |
|---|---|
| `GET /ups/status` | UPS 样例状态 + `pid` + `generation`（响应头 `X-Ups-Pid`/`X-Ups-Generation`） |
| `GET /ups/partial?chunks=40&delay=0.25` | 慢速分块流，用于半截响应截断演练 |
| `GET /healthz` | worker 就绪探针（经回环直连，不经前端） |

更多可复制样例见 [`examples/api-examples.md`](examples/api-examples.md)；
实测过程与结果见 [`REPORT.md`](REPORT.md)。

## 自测覆盖（scripts/e2e_check.py，63 项断言）

1. autostart 后固定端口返回样例状态且 PID 与 active 一致；
2. `/control/start` 换代：同一端口、PID 变化、旧代际 `stopped`；
3. 慢响应途中换代：旧连接收到 EOF、无 `done`、字节全属旧 PID、新 PID 不被拼接、
   旧代际 `closed_connections >= 1`、新连接返回新 PID；
4. stop 后 N 条连接排队计数正确；第 N+1 条立即 `503 queue_full`；start 后 N 条全部 200 且 PID 一致；
5. 排队超时精确返回 `503 no_ready_worker`，耗时与配置一致；
6. 模拟启动失败返回 500 且带回子进程日志；失败后 active 为 null 时空档查询得 503；
   正常 start 恢复；已有 active 时失败演练不中断现服务；
7. 空连（未发首字节）单独计入 `empty_connections` 且不占查询等待位；
   空连池满时最早空连被提前关闭（EOF、无 HTTP 字节），新来的正常轮询仍能接入并占到等待位，
   新进程就绪后得到 200；
8. 空连超过 `UPS_FIRST_BYTE_TIMEOUT` 被直接关闭（无任何 HTTP 字节），耗时与配置一致；
9. 空连挂起期间换代：首字节到达后按当时的现役进程分派，返回新 PID、不落到发请求前的旧 PID；
10. 发首字节后立即断开的查询立即释放等待位，后续正常轮询不被误判 `queue_full`；
11. 排队期间分段发送的请求字节按原顺序缓冲，分派后完整送达后端；
12. 事件类型完整、计数器符合预期。

## 设计说明：为什么半截响应不可能被新进程续写

中继对每条前端连接只做一次后端 `asyncio.open_connection`，之后两个泵
（前端→后端、后端→前端）原样转发字节，**不解析 HTTP、不缓存响应、不在失败后重连**。
连接与代际是 1:1 生命周期：`Generation.sessions` 注册表 + 双向泵任务；退役时
先幂等计数并关闭该代际全部前端会话/取消泵（同时断开后端腿），再终止子进程。
因此旧连接上的半截字节之后只有关闭，不存在把同一 TCP 会话改接到新代际的代码路径。
