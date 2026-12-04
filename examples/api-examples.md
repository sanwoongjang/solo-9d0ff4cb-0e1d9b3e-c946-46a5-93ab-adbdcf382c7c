# API 样例：UPS 固定端口换代接入服务

默认地址（Docker Compose）：

- UPS 查询前端固定端口：`http://localhost:8080`（**换 worker 进程时端口不变**）
- FastAPI 控制面：`http://localhost:8000`（交互式文档 `http://localhost:8000/docs`）

宿主机端口被占用时，可用环境变量覆盖宿主机映射：
`UPS_FRONT_HOST_PORT=18080 UPS_CONTROL_HOST_PORT=18000 docker compose up --build -d`。

下面命令中的 `$F` 表示前端地址、`$C` 表示控制面地址：

```bash
F=http://localhost:8080
C=http://localhost:8000
```

---

## 1. 查看控制面状态（当前代际 / PID / 队列 / 计数器）

```bash
curl -s $C/control/status | python3 -m json.tool
```

关键字段：

```json
{
  "front": {"host": "0.0.0.0", "port": 8080},
  "active": {
    "generation": "gen-001-aaaaaaaa",
    "pid": 1234,
    "state": "ready",
    "port": 51234,
    "active_connections": 0,
    "closed_connections": 0
  },
  "waiting_connections": 0,
  "empty_connections": 0,
  "empty": {"max_empty_connections": 16, "first_byte_timeout_s": 5.0},
  "queue": {"max_waiting": 16, "wait_timeout_s": 5.0},
  "counters": {"starts_ok": 1, "starts_failed": 0, "empty_timeouts": 0,
               "empty_evicted": 0, "first_byte_queries": 1,
               "queue_rejected": 0, "wait_timeouts": 0,
               "connections_dispatched": 1,
               "connections_closed_on_generation_exit": 0}
}
```

## 2. 经固定端口查询 UPS 样例状态（返回样例数据 + worker 进程号）

```bash
curl -s -i $F/ups/status
```

响应（注意 `pid` 与响应头 `X-Ups-Pid`；换代后该 PID 变化，端口不变）：

```http
HTTP/1.1 200 OK
content-type: application/json
x-ups-pid: 1234
x-ups-generation: gen-001-aaaaaaaa

{"service":"ups-status","sample":true,"generation":"gen-001-aaaaaaaa","pid":1234,
 "ups":{"model":"APC Smart-UPS SMT3000 (样例)","state":"online",
        "battery":{"capacity_pct":97,"runtime_min":42},
        "output":{"voltage_v":230.1,"load_w":1820,"load_pct":61}}}
```

## 3. 更换服务进程（滚动换代：新进程就绪后原子切换，再退役旧进程）

```bash
curl -s -X POST $C/control/start \
  -H 'Content-Type: application/json' \
  -d '{"reason":"nightly-replace"}' | python3 -m json.tool

# 同一端口再查一次：PID 已变成新子进程
curl -s $F/ups/status | grep -o '"pid":[0-9]*'
```

流程：分配回环空闲端口 → 拉起 `python -m ups_gateway.worker` → 轮询
`/healthz` → 原子切换 active → 关闭旧代际名下连接 → SIGTERM 旧进程
（宽限 `UPS_STOP_GRACE` 秒后 SIGKILL 进程组）。

## 4. 停止服务（撤下 active；固定端口继续接受连接并排队）

```bash
curl -s -X POST $C/control/stop | python3 -m json.tool
```

停止后立刻发查询，请求会在网关内有界等待新进程：

```bash
# 终端 A：5 个并发查询，全部挂起等待
for i in 1 2 3 4 5; do curl -s --max-time 20 $F/ups/status -o /tmp/q$i.json & done
# 另一个终端看队列长度
curl -s $C/control/status | grep waiting_connections
# 拉起新进程，排队请求随即全部得到应答（PID 相同且为新代际）
curl -s -X POST $C/control/start -H 'Content-Type: application/json' -d '{}'
wait
for i in 1 2 3 4 5; do echo "q$i: $(grep -o '"pid":[0-9]*' /tmp/q$i.json | head -1)"; done
```

## 5. 查询排队排满 → 立即拒绝（503 queue_full）

注意：只有**已收到查询首字节**的连接才占查询等待位。仅建立 TCP 连接、还没发
数据的"空连"只计入 `empty_connections`，不算在这里（见第 11 节）。

查询等待位上限由 `UPS_MAX_WAITING` 控制（Compose 默认 16；自测实例常用 3）。
当已经收到首字节的查询数达到上限，新查询立即收到：

```http
HTTP/1.1 503 Service Unavailable
Content-Type: application/json; charset=utf-8
Connection: close
Retry-After: 1

{"ok":false,"error":"queue_full",
 "message":"UPS 查询排队已满（最多 16 条已收到查询首字节、等待就绪进程的连接）；请稍后重试，或由客户端设置更短的超时。"}
```

客户端也可以不等网关，自行超时：`curl --max-time 2 $F/ups/status`。

## 6. 等待超时 → 503 no_ready_worker

没有就绪进程、且自**收到首字节**起排队超过 `UPS_WAIT_TIMEOUT`（Compose 默认 5s）时：

```bash
curl -s -w '\nHTTP %{http_code} 耗时 %{time_total}s\n' --max-time 12 $F/ups/status
```

```json
{"ok":false,"error":"no_ready_worker",
 "message":"自收到查询首字节起 5s 内没有就绪的 UPS 工作进程；前端端口始终在线并已接收本连接，可稍后重试。"}
```

## 7. 模拟启动失败

```bash
# 方式一：/start 带 simulate_failure
curl -s -w '\nHTTP %{http_code}\n' -X POST $C/control/start \
  -H 'Content-Type: application/json' \
  -d '{"simulate_failure":true}'

# 方式二：专用接口
curl -s -w '\nHTTP %{http_code}\n' -X POST $C/control/simulate-start-failure \
  -H 'Content-Type: application/json' -d '{}'
```

worker 以 `UPS_FAIL_START=1` 启动，打印
`simulated startup failure: UPS controller handshake timeout` 并非零退出；
控制面返回 500 并带回子进程日志：

```json
{"ok":false,"error":"start_failed",
 "message":"worker gen-004-... 未在 15s 内就绪（模拟启动失败）",
 "generation":"gen-004-...",
 "log_tail":["[stderr] [worker gen-004-... pid=887] simulated startup failure: ..."],
 "active":"gen-003-..."}
```

- 若此前有 active 代际，**失败的启动不会替换它**，现有服务不受影响；
- 若此前已 stop（active 为 null），前端连接继续排队/超时返回 503；
- 随后正常 `POST /control/start` 即可恢复。

## 8. 显式 restart（停旧 → 空档排队 → 启新）

```bash
curl -s -X POST $C/control/restart -H 'Content-Type: application/json' -d '{"reason":"manual"}'
```

## 9. 半截响应途中换代（验证不续写）

worker 提供慢速分块流端点（每块带 `seq` 与本进程 PID/代际，最后才有 `done`）：

```bash
# 先开一个慢流（300 块、每块 0.2s），读到若干块后，另开终端触发换代：
curl -sN "$F/ups/partial?chunks=300&delay=0.2"
curl -s -X POST $C/control/start -H 'Content-Type: application/json' -d '{}'
```

预期：旧连接在旧代际退役时被关闭，curl 看到流中途断开（没有结尾
`{"done":true}`）；**这条连接上不会出现新进程的 PID/字节**；新开
`/ups/status` 则返回新 PID。全自动断言见 `scripts/e2e_check.py` 场景 3。

## 10. 事件审计

```bash
curl -s "$C/control/events?limit=100" | python3 -m json.tool
```

关键事件类型：`gateway_listening`、`worker_spawned`、`worker_ready`、
`active_swapped`、`worker_stopping`、`generation_connections_closed`、
`worker_stopped`、`worker_exited`、`start_failed`、`queue_rejected`、
`wait_timeout`、`connection_dispatched`、`connection_pump_end`、
`empty_connection_accepted`、`empty_connection_closed`、`first_byte_timeout`、
`first_byte_received`。

## 11. 空连（先连上、过一会儿才发请求）

监控客户端常常先建立 TCP 连接，隔一段时间才发查询。网关对这类连接：

- 只保留连接，**不占查询等待位**；`/control/status` 的 `empty_connections`
  与 `waiting_connections` 分开显示；
- 空连池上限 `UPS_MAX_EMPTY_CONNECTIONS`（Compose 默认 16）。满时提前关闭池内
  最早接入、仍未发数据的一条，以接纳新连接；
- 单条空连最多等 `UPS_FIRST_BYTE_TIMEOUT` 秒（Compose 默认 5s），超时直接关闭，
  **不回任何 HTTP 响应**；
- 收到首字节后才占查询等待位，排队期限从这一刻起算；分派时绑定当时的现役进程，
  首字节与其后字节按原顺序透传。

```bash
# 3 条空连挂起（只建连接，不发字节），观察计数
python3 - <<'EOF'
import socket, time
socks = [socket.create_connection(('127.0.0.1', 8080)) for _ in range(3)]
print('3 条空连已建立，保持 10 秒')
time.sleep(10)
EOF
curl -s $C/control/status | python3 -c 'import json,sys;d=json.load(sys.stdin);print("empty=",d["empty_connections"],"waiting=",d["waiting_connections"])'

# 空连期间触发换代，随后才发查询：应答 PID 是首字节到达时的现役进程
curl -s -X POST $C/control/start -H 'Content-Type: application/json' -d '{"reason":"swap-before-query"}'
# （用之前保留的那条连接发送 GET /ups/status，返回的 PID 为新代际）
```

`/control/events` 中对应事件：`empty_connection_accepted`、
`empty_connection_closed`（`reason=evicted_for_new_connection` 或 `client_closed`）、
`first_byte_timeout`、`first_byte_received`。

## 一键演示与全自动自测

```bash
# 交互式 curl 走查（对 docker compose 起的栈）
bash scripts/demo.sh

# 对已运行的 Compose 栈跑 63 项原始 TCP + HTTP 全链路断言
python3 scripts/e2e_check.py --mode target \
  --control-url http://localhost:8000 \
  --front-host 127.0.0.1 --front-port 8080

# 或让脚本自拉起一个紧凑参数的隔离实例（本机装了 fastapi/uvicorn 即可，无需 Docker）
python3 scripts/e2e_check.py --mode spawn
```
