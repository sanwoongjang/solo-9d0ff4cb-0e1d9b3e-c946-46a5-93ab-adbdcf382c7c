# 收尾报告：UPS 固定端口换代接入服务

日期：2026-12-03　工作目录：`/workspace`（git 仓库 `main`，初始提交为空树，
本次全部为新增文件，未提交）。

## 一、做成了什么

按需求交付了一个可直接用 Docker Compose 启动的 Python 服务，完整覆盖
"换进程保端口 + 排队 + 满队拒绝/客户端超时 + 旧连接随旧进程关闭 + 半截响应不续写
+ FastAPI 启停/模拟失败 + API 样例 + 自动化自测"。

| 需求 | 实现位置 | 落地方式 |
|---|---|---|
| 更换服务进程保住原 TCP 端口 | `ups_gateway/relay.py`、`main.py` | 前端 `asyncio.start_server` 在进程启动时绑定 `0.0.0.0:8080` 一次，生命周期内不关闭、不重绑；worker 子进程只监听 `127.0.0.1` 的内核空闲端口，端口由 `supervisor.free_loopback_port()` 分配 |
| Python 接入服务 | `ups_gateway/relay.py` | 固定端口上的异步裸 TCP 字节中继，HTTP 字节原样透传，因此协议语义不被中介改写 |
| 查询由本地 HTTP 子进程应答，返回 UPS 样例状态和进程号 | `ups_gateway/worker.py`、`supervisor.py` | `python -m ups_gateway.worker` 以独立进程组拉起；`GET /ups/status` 返回样例 UPS（电池/负载/电压/温度/告警）+ `pid` + `generation`，响应头带 `X-Ups-Pid`/`X-Ups-Generation`；`/healthz` 供就绪探测；`/ups/partial` 提供慢速分块流供截断演练；`UPS_FAIL_START=1` 时启动即 `rc=3` |
| FastAPI 启停与模拟启动失败接口 | `ups_gateway/control.py` | `POST /control/start`（body `{"simulate_failure":true}`）、`POST /control/simulate-start-failure`、`POST /control/stop`、`POST /control/restart`、`GET /control/status`、`GET /control/events`、`GET /healthz`，自带 `/docs` |
| 没有就绪进程时原端口继续接入 | `relay.handle` + `supervisor.wait_for_active` | 前端 accept 与中继协程始终运行；active 可为 `None`，连接在有界 Future 队列上等待 |
| 未分派连接限量等待直到新进程就绪 | `supervisor` 队列 | `UPS_MAX_WAITING` 限制等待位（默认代码 64 / Compose 16）；新代际健康检查通过后原子切换 active 并 `_notify_waiters()` 唤醒全部排队连接 |
| 排满可拒绝或客户端自行超时 | `relay.http_error_response` | 满队立即回 `503 queue_full`（带 `Retry-After` 与 JSON 说明）；等待超过 `UPS_WAIT_TIMEOUT` 回 `503 no_ready_worker`；文档给出 `curl --max-time` 客户端超时用法 |
| 旧进程退出时关闭它已接手的连接 | `supervisor._retire/_close_generation_connections/_watch_process`、`relay` | 退役时先幂等计数并关闭该代际注册的全部 `FrontSession`（关前端写端 + abort + 取消双向泵，同时断开后端腿），再 SIGTERM 进程组、宽限后 SIGKILL；守望任务覆盖 worker 自行崩溃/被外部杀死的情况：撤下 active 并关闭名下连接 |
| 发到一半的响应不能交给新进程续写 | 架构级保证 | 每条前端连接只建立一次到固定代际后端的连接，两个泵单向拷贝字节，**无 HTTP 解析、无缓存、无重试/重连**；会话与代际 1:1 钉死，任一端结束即整条拆除。自测用慢流断言旧连接收到 EOF、无 `done`、字节中不出现新 PID |
| Docker Compose 启动 | `Dockerfile`、`docker-compose.yml`、`.dockerignore`、`requirements.txt` | `python:3.12-slim` + 锁定版本 fastapi 0.165.0 / uvicorn[standard] 0.55.0；非 root 用户；HEALTHCHECK 打控制面 `/healthz`；端口 `"${UPS_FRONT_HOST_PORT:-8080}:8080"` 与 `"${UPS_CONTROL_HOST_PORT:-8000}:8000"` 可覆盖；队列/超时/宽限全部环境变量可调 |
| 能试跑上述过程的 API 样例 | `examples/api-examples.md`、`scripts/demo.sh` | 10 节可复制 curl 样例 + 一键中文走查脚本（状态→查询→换代→5 并发排队排空→模拟失败→503 超时→恢复→事件） |
| 自测换代与启动失败 | `scripts/e2e_check.py` | 仅用标准库的 41 项断言；`--mode spawn` 自拉起紧凑参数隔离实例；`--mode target` 对 Compose/手工栈跑同一套场景 |

额外工程处理：

- 事件日志（最近 300 条）记录 `worker_spawned/ready/active_swapped/stopping/
  generation_connections_closed/stopped/start_failed/queue_rejected/wait_timeout/
  connection_dispatched/...`，`/control/events` 可审计；`/control/status` 暴露
  每代际 PID/状态/计数/日志尾部与全局计数器。
- 修复了一个真实的信号关停问题：uvicorn 0.55 的 `Server.serve()` 用
  `capture_signals()` 在优雅关停后恢复旧处理器并 `signal.raise_signal` 重抛
  SIGTERM，默认处置会直接杀死网关、跳过 worker 回收。`main.py` 改为在
  `asyncio.run` 前预装只置标志的信号处理器，uvicorn 将其保存为原始处理器并在
  最后恢复，重抛信号被接住，`finally` 得以执行：网关 `rc=0` 退出且 worker 被回收
  （实测见下）。
- 自测脚本收尾会按 status 中的 worker PID 兜底清理独立进程组，避免孤儿进程。

## 二、实测结果

### 环境

- 沙箱：Linux 6.8，Python 3.11.2（系统，无 pip/venv ensurepip，非 root uid 1001，
  无 apt 权限）；PyPI 可达。
- 依赖通过 get-pip 引导后安装到独立用户目录 `/tmp/upshome`：
  fastapi 0.165.0、uvicorn 0.55.0（standard）、pydantic 2.14.4（与
  `requirements.txt` 锁定一致）。
- **沙箱内没有 docker / podman / nerdctl 等任何容器运行时，也无法安装**，
  因此 `docker compose up --build` 未在本环境实际执行（见"剩余事项"）。
  等价验证方式：用同一套依赖以 `python -m ups_gateway.main` 直接运行，
  并以 target 模式打"Compose 默认参数"（队列 16、超时 5s、宽限 3s）的实例。

### 1. 自动化全链路自测（spawn 隔离实例，紧凑参数 max_waiting=3 / wait_timeout=2s）

命令：`HOME=/tmp/upshome python3 scripts/e2e_check.py --mode spawn`

结果：**`自测结果: 41/41 通过, 0 失败`，退出码 0**；跑完后
`ps` 确认无 `ups_gateway` 残留进程。关键实测摘录（最后一次运行）：

- 基础查询：`GET :<随机前端端口>/ups/status` → 200，`body_pid` 与 active 一致，
  响应头 `x-ups-pid` 一致。
- 换代：`旧 PID=577 → 新 PID=583`，`/control/start` 耗时 1.45s；同一前端端口
  查询返回新 PID；旧代际 `state=stopped`；`control/status` 中前端端口不变。
- 半截流截断（场景 3）：对旧代际开 `/ups/partial?chunks=300&delay=0.2`，
  收到含 `x-ups-pid: 583` 的响应头与分块后触发换代
  （`583 → 589`，接口耗时 1.07s）；随后旧连接 `read_eof` 观察到关闭
  （`tail=460B`），总字节 1016 中**无 `"done":true`**、**不含新 PID 589**、
  全部含旧 PID 583；旧代际记录 `closed_connections=1`；新连接查询返回 589。
- 排队/满队/排空（场景 4）：stop 后 3 条连接 `waiting=3`；第 4 条立即
  `503 queue_full`（`elapsed=0.00s`）；start 后 **3/3 排队连接全部 200 且
  PID 一致**。
- 超时（场景 5）：单连接无就绪进程，`503 no_ready_worker`，**实测 2.00s**，
  与 `UPS_WAIT_TIMEOUT=2` 一致。
- 启动失败（场景 6）：`POST /control/start {"simulate_failure":true}` →
  **HTTP 500**，响应 `error=start_failed`，`log_tail` 含
  `simulated startup failure: UPS controller handshake timeout (UPS_FAIL_START=1)`；
  失败后 active=None；空档查询再得 503（2.00s）；正常 start 恢复（新 PID）；
  对已有 active 再调专用失败接口 → 500 但 `active_pid` 不变、前端查询 PID 不变。
- 事件/计数（场景 7）：17 种事件类型齐全（含 `queue_rejected`、`wait_timeout`、
  `start_failed`、`generation_connections_closed`）；计数器
  `queue_rejected=1, wait_timeouts=2, connections_dispatched=9,
  connections_closed_on_generation_exit=1, starts_ok=5, starts_failed=2`。

### 2. target 模式对"Compose 默认参数"外部实例

以 `UPS_MAX_WAITING=16 UPS_WAIT_TIMEOUT=5 UPS_STOP_GRACE=3` 在
`127.0.0.1:18000/18080` 启动网关（与 compose 环境变量等价），执行：

`python3 scripts/e2e_check.py --mode target --control-url http://127.0.0.1:18000 --front-port 18080`

结果：**`41/41 通过`，退出码 0**。额外验证了默认规模：

- **16 条连接全部进入等待队列（`waiting=16`）**，第 17 条立即 `503 queue_full`
  （响应体明示上限 16）；start 后 **16/16 全部 200 且 PID 一致**；
- 超时场景实测 **5.00s**，与 `wait_timeout=5.0s` 一致；
- cutover 同样断言旧连接截断、无新 PID 拼接、旧代际 `closed_connections=1`
  （该轮 `923 → 930`，换代接口 0.94s）。

### 3. `scripts/demo.sh` 真人 curl 走查（同一实例，转录存于 /tmp/upsdemo/）

`CONTROL_PORT=18000 FRONT_PORT=18080 bash scripts/demo.sh` → 退出码 0，关键输出：

- 初始查询 worker PID **803**；`POST /control/start` 换代后同端口 PID **831**；
- stop 后 5 个并发 curl 排队，状态见 `waiting_connections`；start 后
  `queue-1..5 -> HTTP 200, worker pid=860`（全部落到同一新代际）；
- 模拟失败：响应体为完整 `start_failed` JSON（含子进程日志），末尾 **`HTTP 500`**，
  且 `"active":"gen-003-..."` 证明在服代际未被失败启动替换；
- 停服查询：**`HTTP 503 耗时 5.002439s`**（`no_ready_worker`）；
- 恢复后查询 PID **896**；第 7 节输出 30 条事件审计 JSON。

### 4. 信号优雅关停专项

修复 uvicorn 信号重抛问题后，用探针向网关 PID 单独发 SIGTERM（等价
`docker stop` 对 PID 1 的动作）：网关 **`rc=0`，0.75s 退出**，日志末尾出现
`[gateway] 已停止中继与全部 worker 子进程，退出`，worker 子进程随网关清理
（`worker ... exited with gateway cleanup ✅`）；随后 demo 实例用
`kill -TERM <pid>` 回收同样干净，`ps` 无残留。

### 5. 静态检查

- `python3 -m compileall ups_gateway scripts/e2e_check.py` 通过；
- `bash -n scripts/demo.sh` 通过；
- `docker-compose.yml` 用 PyYAML 解析通过，服务/端口/11 个 `UPS_*` 环境变量齐全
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

1. **未在本沙箱实跑 Docker Compose 构建与启动**（环境无任何容器运行时且无 root）。
   Dockerfile 与 compose 已按标准写法编写、YAML 已校验、锁定依赖在本机 PyPI
   实际安装成功，应用逻辑已用同版本 FastAPI/Uvicorn 完整验证；建议在有 Docker
   的环境执行一次 `docker compose up --build` 并跑 target 自测做最终确认。
2. 生产化可再加：控制面鉴权（token / mTLS）、前端访问日志与 Prometheus 指标、
   事件持久化（当前为内存环形缓冲，重启清空）、UPS 真实协议驱动（当前为样例数据，
   `worker._sample_ups()` 处替换为 NUT/SNMP/厂商 SDK 即可，中继与换代机制不变）。
3. 当前换代策略为"新进程就绪→原子切换→立即关闭旧代际名下连接并退役旧进程"，
   即**旧连接不做优雅排空**（这是题目明确要求的语义：旧进程退出即关闭其连接、
   半截响应不续写）。若将来需要对短请求做 drain，可在 `_retire` 前增加
   停止新分派 + 有界等待在途请求完成的阶段，但需重新评估与"半截流立即截断"
   要求的取舍。
4. 仓库文件目前均为未跟踪/未提交状态（按约定未自行 commit）；如需入库，建议
   提交 `ups_gateway/`、`scripts/`、`examples/`、`Dockerfile`、
   `docker-compose.yml`、`requirements.txt`、`README.md`、`REPORT.md` 与
   `.gitignore`/`.dockerignore`。
