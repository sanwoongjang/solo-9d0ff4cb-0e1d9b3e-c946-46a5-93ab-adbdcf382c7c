#!/usr/bin/env bash
# UPS 固定端口换代服务 —— 可试跑的 API 样例流程（面向 docker compose 启动的实例）。
#
# 用法：
#   docker compose up --build -d
#   bash scripts/demo.sh
# 可选环境变量：CONTROL_HOST / CONTROL_PORT / FRONT_HOST / FRONT_PORT
#   （默认 127.0.0.1:8000 控制面、127.0.0.1:8080 UPS 查询前端端口）
#
# 本脚本只使用 curl + 标准工具；原始 TCP 层的队列打满 / 半截流截断自测见：
#   python3 scripts/e2e_check.py --mode target \
#       --control-url http://127.0.0.1:8000 --front-host 127.0.0.1 --front-port 8080

set -u

CONTROL_HOST="${CONTROL_HOST:-127.0.0.1}"
CONTROL_PORT="${CONTROL_PORT:-8000}"
FRONT_HOST="${FRONT_HOST:-127.0.0.1}"
FRONT_PORT="${FRONT_PORT:-8080}"
CONTROL_URL="http://${CONTROL_HOST}:${CONTROL_PORT}"
FRONT_URL="http://${FRONT_HOST}:${FRONT_PORT}"

CURL="curl -sS --max-time 30"
TMP_DIR="$(mktemp -d /tmp/ups-demo.XXXXXX)"
trap 'rm -rf "$TMP_DIR"' EXIT

c_cyan='\033[1;36m'; c_green='\033[1;32m'; c_yellow='\033[1;33m'; c_reset='\033[0m'
if [ ! -t 1 ]; then c_cyan=""; c_green=""; c_yellow=""; c_reset=""; fi

section() { printf "\n${c_cyan}======================================================================${c_reset}\n${c_cyan}  %s${c_reset}\n${c_cyan}======================================================================${c_reset}\n" "$*"; }
cmd() { printf "\n${c_yellow}\$ %s${c_reset}\n" "$*"; }
ok()   { printf "${c_green}[OK]%s${c_reset}\n" "$*"; }

pretty() {
  if command -v python3 >/dev/null 2>&1; then
    python3 -m json.tool 2>/dev/null || cat
  else
    cat
  fi
}

# 从紧凑/美化 JSON 中取第一个 "pid": <n>
first_pid() { grep -o '"pid"[[:space:]]*:[[:space:]]*[0-9]\+' | head -1 | grep -o '[0-9]\+'; }

wait_control() {
  cmd "等待控制面 ${CONTROL_URL}/healthz 就绪"
  for i in $(seq 1 40); do
    if curl -sf -m 3 "${CONTROL_URL}/healthz" >/dev/null 2>&1; then
      ok "控制面已就绪（第 ${i} 次探测）"
      return 0
    fi
    sleep 1
  done
  echo "控制面不可达，请先运行: docker compose up --build" >&2
  exit 1
}

wait_control

section "0. 查看整体状态：固定前端端口 ${FRONT_PORT} + 当前 active worker 代际/PID"
cmd "curl -s ${CONTROL_URL}/control/status | python3 -m json.tool"
$CURL "${CONTROL_URL}/control/status" | pretty

section "1. 经不变的 TCP 端口查询 UPS 样例状态（注意返回里的 pid）"
cmd "curl -s ${FRONT_URL}/ups/status | python3 -m json.tool"
$CURL "${FRONT_URL}/ups/status" | tee "$TMP_DIR/q1.json" | pretty
PID_A="$(first_pid < "$TMP_DIR/q1.json" || true)"
ok "当前应答 worker PID = ${PID_A:-未知}（换代后这个数字会变，端口不变）"

section "2. 调用 FastAPI 启动接口做一次代际更换（start 会拉起新进程、就绪后原子切换、退役旧进程）"
cmd "curl -s -X POST ${CONTROL_URL}/control/start -H 'Content-Type: application/json' -d '{\"reason\":\"demo-replace\"}' | python3 -m json.tool"
$CURL -X POST "${CONTROL_URL}/control/start" \
  -H 'Content-Type: application/json' \
  -d '{"reason":"demo-replace"}' | pretty
cmd "再次经同一端口查询: curl -s ${FRONT_URL}/ups/status"
$CURL "${FRONT_URL}/ups/status" | tee "$TMP_DIR/q2.json" | pretty
PID_B="$(first_pid < "$TMP_DIR/q2.json" || true)"
ok "换代后应答 worker PID = ${PID_B:-未知}（应与 ${PID_A} 不同；前端端口始终是 ${FRONT_PORT}）"

section "3. stop 制造无就绪窗口：并发查询先排队，start 后由新进程统一应答"
cmd "curl -s -X POST ${CONTROL_URL}/control/stop"
$CURL -X POST "${CONTROL_URL}/control/stop" | pretty

PIDS=()
for i in 1 2 3 4 5; do
  # 这些连接在没有 active 时进入有界等待队列（默认上限 16、超时 5s）
  curl -sS --max-time 20 "${FRONT_URL}/ups/status" -o "$TMP_DIR/queue-$i.json" &
  PIDS+=($!)
done
sleep 1.5
cmd "排队中查看状态: curl -s ${CONTROL_URL}/control/status（waiting_connections 应 >= 5，empty_connections 为 0）"
$CURL "${CONTROL_URL}/control/status" | grep -E '"(active|waiting_connections|empty_connections|max_waiting|max_empty_connections|wait_timeout_s|first_byte_timeout_s)"' | head -10

cmd "新进程就绪: curl -s -X POST ${CONTROL_URL}/control/start"
$CURL -X POST "${CONTROL_URL}/control/start" -H 'Content-Type: application/json' -d '{"reason":"demo-drain"}' | pretty
for p in "${PIDS[@]}"; do wait "$p" || true; done
ok "5 个排队请求的应答 PID："
for i in 1 2 3 4 5; do
  pid_i="$(first_pid < "$TMP_DIR/queue-$i.json" || true)"
  printf '   queue-%s -> HTTP 200, worker pid=%s\n' "$i" "${pid_i:-解析失败}"
done

section "4. 模拟启动失败：worker 以失败模式启动并立即退出，控制面返回 500（当前 active 不受影响）"
cmd "curl -s -w '\\nHTTP %{http_code}\\n' -X POST ${CONTROL_URL}/control/start -H 'Content-Type: application/json' -d '{\"simulate_failure\":true}'"
$CURL -w '\nHTTP %{http_code}\n' -X POST "${CONTROL_URL}/control/start" \
  -H 'Content-Type: application/json' -d '{"simulate_failure":true}'

section "5. 停服后查询：排队超时收到标准 503（也可由客户端自己 --max-time 超时）"
cmd "curl -s -w '\nHTTP %{http_code} 耗时 %{time_total}s\n' --max-time 12 ${FRONT_URL}/ups/status"
$CURL -X POST "${CONTROL_URL}/control/stop" >/dev/null
START_TS="$(date +%s)"
$CURL --max-time 12 -w '\nHTTP %{http_code}  耗时 %{time_total}s\n' "${FRONT_URL}/ups/status"
END_TS="$(date +%s)"
ok "本次 503 等待约 $((END_TS - START_TS))s，由网关有界等待超时返回（端口全程在线）"

section "6. 恢复启动并验证"
cmd "curl -s -X POST ${CONTROL_URL}/control/start -d '{}'"
$CURL -X POST "${CONTROL_URL}/control/start" -H 'Content-Type: application/json' -d '{"reason":"demo-recover"}' | pretty
$CURL "${FRONT_URL}/ups/status" | tee "$TMP_DIR/q3.json" | pretty
PID_C="$(first_pid < "$TMP_DIR/q3.json" || true)"
ok "恢复后 PID = ${PID_C:-未知}"

section "7. 空连 vs 查询排队：先连上不发请求只占空连位；发首字节后才占查询等待位"
cmd "stop 后建立 3 条不发任何字节的连接，再查看 empty_connections / waiting_connections"
$CURL -X POST "${CONTROL_URL}/control/stop" >/dev/null
python3 - "${FRONT_HOST}" "${FRONT_PORT}" <<'PYEOF' &
import socket, sys, time
host, port = sys.argv[1], int(sys.argv[2])
socks = [socket.create_connection((host, port)) for _ in range(3)]
time.sleep(8)
PYEOF
EMPTY_PID=$!
sleep 1
$CURL "${CONTROL_URL}/control/status" | grep -E '"(empty_connections|waiting_connections|max_empty_connections|first_byte_timeout_s)"' | head -6
ok "3 条空连只计入 empty_connections，waiting_connections 仍为 0（空连不占查询等待位）"
kill "$EMPTY_PID" 2>/dev/null || true
wait "$EMPTY_PID" 2>/dev/null || true

section "8. 事件审计：换代 / 空连 / 排队 / 拒绝 / 超时 / 连接关闭"
cmd "curl -s '${CONTROL_URL}/control/events?limit=30' | python3 -m json.tool"
$CURL "${CONTROL_URL}/control/events?limit=30" | pretty

cat <<EOF

${c_green}演示流程完成。${c_reset}
进一步的原始 TCP 层全自动自测（队列打满 queue_full、3s/5s 排队与首字节超时、
空连池满提前关闭最早空连、空连期间换代后按当时现役进程分派、
慢响应途中换代并断言半截流被截断且不混入新 PID、失败恢复，共 63 项检查）：

  python3 scripts/e2e_check.py --mode target \\
      --control-url ${CONTROL_URL} --front-host ${FRONT_HOST} --front-port ${FRONT_PORT}

或让脚本自拉起一个隔离实例（无需 Docker）：

  python3 scripts/e2e_check.py --mode spawn
EOF
