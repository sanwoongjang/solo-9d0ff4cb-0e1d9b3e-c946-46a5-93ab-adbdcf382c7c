# 收尾报告：UPS 固定端口换代接入服务

日期：2026-12-04（初版 2026-12-03）　工作目录：`/workspace`（git 仓库 `main`）。

本次在初版基础上补齐**空连阶段**语义：监控客户端先连上查询端口、过一会儿才发
请求；网关在收到查询首字节之前只保留前端连接，不占查询等待位。空连上限与首字节
超时可配置，超时直接关闭；空连满了可提前关闭仍未发数据的连接；收到首字节才占
查询等待位、等待期限从首字节起算，排满/等不到就绪进程仍按原规则回 503；分派时
绑定当时的现役进程，首字节与后续字节按原顺序透传；`/control/status` 分别显示
空连数与查询排队数。

## 一、做成了什么

按需求交付了一个可直接用 Docker Compose 启动的 Python 服务，覆盖
"换进程保端口 + 空连保留/首字节超时 + 查询排队 + 满队拒绝/客户端超时 +
旧连接随旧进程关闭 + 半截响应不续写 + FastAPI 启停/模拟失败 + API 样例 +
自动化自测"。

| 需求 | 实现位置 | 落地方式 |
|---|---|---|
| 更换服务进程保住原 TCP 端口 | `ups_gateway/relay.py`、`main.py` | 前端 `asyncio.start_server` 在进程启动时绑定 `0.0.0.0:8080` 一次，生命周期内不关闭、不重绑；worker 子进程只监听 `127.0.0.1` 的内核空闲端口，端口由 `supervisor.free_loopback_port()` 分配 |
| 接入后先只保留前端连接 | `relay.handle` 空连阶段、`relay.EmptyConnection` | 新连接先入"空连池"（`self._empty`），只等待首字节，**不调用 `reserve_waiting`**；空连数经 `Supervisor.empty_connections_provider` 暴露 |
| 空连上限可配置、满时提前关闭 | `config.py`、`relay._admit_empty/_close_empty` | `UPS_MAX_EMPTY_CONNECTIONS`（代码默认 64 / Compose 16）；池满时关闭池内**最早接入、仍未发字节**的一条空连（不写 HTTP 响应，直接断开），腾位给新连接；不会误伤已进入查询排队的请求 |
| 首字节超时可配置、超时关闭 | `config.py`、`relay.handle` | `UPS_FIRST_BYTE_TIMEOUT`（代码默认 10s / Compose 5s）；`asyncio.wait_for(reader.read(...), timeout)`，超时/被淘汰/对端关闭都直接关闭连接，不回 HTTP 响应 |
| 查询队列有空位时新轮询仍能接入 | `relay.handle` 阶段切换 | 收到首字节后才 `reserve_waiting`；空连占位与查询占位是两套独立计数，空连满也不会挡住正常轮询拿到查询等待位 |
| 收到首字节才占查询等待位、期限从此时起算 | `relay.handle` + `supervisor.wait_timeout` | 记录 `first_byte_at = time.monotonic()`，`wait_for_active(remaining)` 的 `remaining = UPS_WAIT_TIMEOUT - 已等待`；等待期间另起任务监视客户端断开，放弃即释放等待位 |
| 排满 / 等不到就绪进程仍回 503 | `relay.http_error_response` | 查询等待位排满立即 `503 queue_full`（带 `Retry-After`）；等待超时 `503 no_ready_worker`；等待位在 `finally` 中兜底释放，取消/异常不泄漏 |
| 分派时绑定当时现役进程、字节原顺序透传 | `relay.handle` 分派段 | `wait_for_active` 返回**那一刻**的 active 代际并 1:1 钉死；首字节那一块与排队期间缓冲的后续字节，按客户端原始顺序先写给后端，再启动双向裸泵；无 HTTP 解析/重写/重连 |
| `/control/status` 分别显示空连数与查询排队数 | `supervisor.status` | 输出 `empty_connections` 与 `waiting_connections`，并分别带 `empty.max_empty_connections`/`first_byte_timeout_s` 与 `queue.max_waiting`/`wait_timeout_s` |
| 旧进程退出时关闭它已接手的连接 | `supervisor._retire/_close_generation_connections/_watch_process`、`relay` | 退役时先幂等计数并关闭该代际注册的全部 `FrontSession`（关前端写端 + abort + 取消双向泵，同时断开后端腿），再 SIGTERM 进程组、宽限后 SIGKILL；守望任务覆盖 worker 自行崩溃/被外部杀死：撤下 active 并关闭名下连接 |
| 发到一半的响应不能交给新进程续写 | 架构级保证 | 每条前端连接只建立一次到固定代际后端的连接，两个泵单向拷贝字节，**无 HTTP 解析、无缓存、无重试/重连**；会话与代际 1:1 钉死，任一端结束即整条拆除 |
| 查询由本地 HTTP 子进程应答，返回 UPS 样例状态和进程号 | `ups_gateway/worker.py`、`supervisor.py` | `python -m ups_gateway.worker` 以独立进程组拉起；`GET /ups/status` 返回样例 UPS + `pid` + `generation`，响应头带 `X-Ups-Pid`/`X-Ups-Generation`；`/healthz` 供就绪探测；`/ups/partial` 提供慢速分块流；`UPS_FAIL_START=1` 时启动即 `rc=3` |
| FastAPI 启停与模拟启动失败接口 | `ups_gateway/control.py` | `POST /control/start`、`/control/simulate-start-failure`、`/control/stop`、`/control/restart`、`GET /control/status`、`GET /control/events`、`GET /healthz`，自带 `/docs` |
| Docker Compose 启动 | `Dockerfile`、`docker-compose.yml`、`.dockerignore`、`requirements.txt` | `python:3.12-slim` + 锁定 fastapi 0.165.0 / uvicorn[standard] 0.55.0；非 root；HEALTHCHECK 打控制面 `/healthz`；宿主机端口可覆盖；新增空连/首字节超时环境变量 |
| 能试跑的 API 样例 | `examples/api-examples.md`、`scripts/demo.sh` | 11 节可复制 curl 样例 + 一键中文走查（含"空连 vs 查询排队"一节） |
| 自测换代、空连、超时与发请求前换代 | `scripts/e2e_check.py` | 仅用标准库的 **63 项断言**；`--mode spawn` 自拉起紧凑参数隔离实例；`--mode target` 对 Compose/手工栈跑同一套场景 |

额外工程处理：

- 事件日志新增 `empty_connection_accepted`、`empty_connection_closed`
  （`reason=evicted_for_new_connection` / `client_closed` / `evicted_after_first_byte`）、
  `first_byte_timeout`、`first_byte_received`、`query_abandoned`；`/control/events`
  可审计，`/control/status` 暴露每代际 PID/状态/计数/日志尾部与全局计数器
  （新增 `empty_timeouts`、`empty_evicted`、`first_byte_queries`）。
- 修复了一个自测中真实暴露的问题：客户端发出首字节后立刻断开时，等待位原本会一直
  占到 `UPS_WAIT_TIMEOUT`，导致随后正常轮询被误判 `queue_full`。现在排队期间并行
  监视客户端断开，放弃即释放等待位；等待位也在 `finally` 兜底释放。
- 保留初版修复的 uvicorn 信号重抛问题：预装只置标志的信号处理器，保证 `finally`
  里能回收全部 worker 子进程，网关 `rc=0` 退出。

## 二、实测结果

### 环境

- 沙箱：Linux 6.8，Python 3.11.2（系统 Python 无 pip / ensurepip，非 root uid 1001）。
  本次用 `python3 -m venv --without-pip` 创建隔离虚拟环境，用 get-pip 引导后安装
  `requirements.txt`：fastapi 0.165.0、uvicorn 0.55.0（standard）、pydantic 2.14.4。
- **沙箱内没有 docker / podman / nerdctl 等任何容器运行时，也无法安装**，
  因此 `docker compose up --build` 未在本环境实际执行（见"剩余事项"）。
  等价验证：用同一套依赖以 `python -m ups_gateway.main` 直接运行，并以
  "Compose 默认参数"（空连 16 / 首字节 5s / 排队 16 / 排队超时 5s / 宽限 3s）
  启动实例跑 target 模式。

### 1. 自动化全链路自测（spawn 隔离实例）

紧凑参数：`max_empty=3 / first_byte_timeout=3s / max_waiting=3 / wait_timeout=3s`。

命令：`HOME=/tmp/upshome /tmp/upshome/venv/bin/python scripts/e2e_check.py --mode spawn`

结果：**`自测结果: 63/63 通过, 0 失败`，退出码 0**；跑完后无 `ups_gateway`
残留进程。关键实测摘录：

- 基础查询与换代：同一前端端口查询返回 active PID；`/control/start` 换代后
  同端口 PID 变化，旧代际 `state=stopped`，`control/status` 中前端端口不变。
- 半截流截断（场景 3）：慢流途中换代，旧连接被关闭、无 `"done":true`、
  不混入新 PID；旧代际 `closed_connections>=1`。
- 排队/满队/排空（场景 4）：stop 后 3 条查询 `waiting=3`；第 4 条立即
  `503 queue_full`（实测 0.00s）；start 后 3/3 全部 200 且 PID 一致。
- 排队超时（场景 5）：`503 no_ready_worker`，实测 **3.00s**，与 `UPS_WAIT_TIMEOUT=3` 一致。
- 启动失败（场景 6）：HTTP 500，`log_tail` 含 `simulated startup failure`；
  失败不替换已有 active；正常 start 可恢复。
- **空连与查询排队分离（场景 8）**：stop 后建立 3 条不发字节的连接，
  `empty_connections=3` 而 `waiting_connections=0`；第 4 条连接接入时，
  最早的一条空连被提前关闭（客户端读到 EOF、0 字节 HTTP），
  新来的正常轮询占到 `waiting=1`，start 后得到 200 且 PID 与新代际一致；
  存留空连数始终不超过上限，`empty_evicted=1`。
- **首字节超时（场景 9）**：空连实测 **3.00s** 后被关闭，收到的字节数为 **0**
  （没有任何 HTTP 响应），`empty_timeouts>=1`。
- **发请求前换代（场景 10）**：空连挂起期间 `/control/start`（PID 旧→新），
  之后才发送 `GET /ups/status`；应答 PID 是新代际，响应中不含旧 PID。
- **放弃查询释放等待位（场景 11）**：连续 3+ 次"发首字节后立即断开"后
  `waiting_connections=0`；随后正常轮询能占到等待位并得到 503 `no_ready_worker`，
  不再被误判 `queue_full`。
- **分段发送顺序（场景 12）**：两条查询在排队期间分三段发送，start 后
  2/2 得到完整 200 且 PID 与新代际一致（字节按原顺序缓冲、透传）。
- 事件/计数（场景 7）：22 种事件类型齐全（含空连/首字节/放弃查询事件）。

### 2. target 模式对"Compose 默认参数"外部实例

`UPS_MAX_EMPTY_CONNECTIONS=16 UPS_FIRST_BYTE_TIMEOUT=5 UPS_MAX_WAITING=16
UPS_WAIT_TIMEOUT=5 UPS_STOP_GRACE=3`，`127.0.0.1:19700/19780`：

`python3 scripts/e2e_check.py --mode target --control-url http://127.0.0.1:19700 --front-port 19780`

结果：**63/63 通过**，退出码 0。默认规模额外验证：

- **16 条空连全部计入 `empty_connections`（`waiting=0`）**；第 17 条连接接入时
  淘汰最早空连，正常轮询仍拿到等待位，start 后 200 且 PID 一致；
- 首字节超时实测 **5.00s**、0 字节 HTTP；排队超时实测 **5.00s**；
- 16 条已发首字节的查询占满等待位，第 17 条立即 `503 queue_full`，start 后全部 200。

### 3. `scripts/demo.sh` 真人 curl 走查（同一实例）

`CONTROL_PORT=19700 FRONT_PORT=19780 bash scripts/demo.sh` → 退出码 0：

- 初始查询 PID 1652 → `/control/start` 换代后同端口 PID 1676；
- stop 后 5 个并发 curl 排队，`waiting_connections=5`、`empty_connections=0`；
  start 后 `queue-1..5 -> HTTP 200, worker pid=1705`；
- 模拟失败 **HTTP 500** 且服务未中断；停服查询 **HTTP 503 耗时 5.002461s**；
- 恢复后 PID 1741；新增第 7 节 stop 后建立 3 条空连，
  输出 `empty_connections=3, waiting_connections=0`（解析并断言成功）。

### 4. 信号优雅关停专项

向网关 PID 发 SIGTERM（等价 `docker stop` 对 PID 1）：日志末尾
`[gateway] 已停止中继与全部 worker 子进程，退出`，随后 `pgrep` 确认
网关与全部 worker 均无残留。spawn 自测与 target/demo 实例回收时同样干净。

### 5. 静态检查

- `python3 -m compileall ups_gateway scripts` 通过；
- `bash -n scripts/demo.sh` 通过；
- `docker-compose.yml` 用 PyYAML 解析通过，13 个 `UPS_*` 环境变量齐全
  （沙箱无 docker compose 二进制，未做 `docker compose config`/构建）。

## 三、如何复现

```bash
# 推荐：有 Docker 的环境
cd /workspace
docker compose up --build -d
bash scripts/demo.sh
python3 scripts/e2e_check.py --mode target \
  --control-url http://localhost:8000 --front-host 127.0.0.1 --front-port 8080

# 无 Docker：Python 3.11+
python3 -m pip install -r requirements.txt
python3 -m ups_gateway.main &
python3 scripts/e2e_check.py --mode spawn
```

## 四、剩余事项 / 建议

1. **未在本沙箱实跑 Docker Compose 构建与启动**（环境无容器运行时且无 root）。
   Dockerfile 与 compose 已按标准写法编写、YAML 已校验、锁定依赖实际安装成功，
   应用逻辑已用同版本 FastAPI/Uvicorn 完整验证；建议在有 Docker 的环境执行
   `docker compose up --build` 并跑 target 自测做最终确认。
2. 空连淘汰策略是"最早接入者优先关闭"。若监控端有大量长连接却不发请求，
   可考虑改为 LRU（按最近活动时间）或按对端地址限流；当前实现无此需求。
3. 生产化可再加：控制面鉴权（token / mTLS）、前端访问日志与 Prometheus 指标、
   事件持久化（当前为内存环形缓冲，重启清空）、UPS 真实协议驱动（当前为样例数据，
   替换 `worker._sample_ups()` 即可，中继与换代机制不变）。
4. 当前换代策略为"新进程就绪→原子切换→立即关闭旧代际名下连接并退役旧进程"，
   即**旧连接不做优雅排空**（这是题目明确要求的语义）。若将来要对短请求做 drain，
   需在 `_retire` 前增加停止新分派 + 有界等待在途请求完成的阶段，并重新评估与
   "半截流立即截断"要求的取舍。
5. 仓库文件目前均为未跟踪/未提交状态（按约定未自行 commit）；如需入库，建议
   提交 `ups_gateway/`、`scripts/`、`examples/`、`Dockerfile`、
   `docker-compose.yml`、`requirements.txt`、`README.md`、`REPORT.md` 与
   `.gitignore`/`.dockerignore`。
