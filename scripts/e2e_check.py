#!/usr/bin/env python3
"""UPS 固定端口换代服务 —— 端到端自测（仅依赖 Python 标准库）。

两种模式：
  spawn（默认）: 自动在本机挑选空闲端口，以紧凑超时参数拉起
                 `python -m ups_gateway.main`，跑完所有场景后回收子进程。
  target       : 对已启动的 Compose / 手工实例跑同样场景：
                 python3 scripts/e2e_check.py --mode target \
                     --control-url http://127.0.0.1:8000 \
                     --front-host 127.0.0.1 --front-port 8080

覆盖：
  1. 自动启动后固定端口查询返回样例状态与 PID
  2. /control/start 换代：端口不变、PID 变化、旧代际 stopped
  3. 慢响应途中换代：旧连接被关闭、半截响应不完成、新 PID 不被拼接
  4. stop 后无就绪进程：连接排队；队列满立即 503 queue_full；start 后排空
  5. 排队等待超时返回 503 no_ready_worker
  6. 模拟启动失败返回 500 且 active 不变（或为 None）；失败后可恢复
  7. /control/events 记录了全部关键事件
"""
from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

ROOT = Path(__file__).resolve().parent.parent

# ---------------------------------------------------------------- 测试框架

CHECKS: list[Tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    CHECKS.append((name, bool(ok), detail))
    flag = "PASS" if ok else "FAIL"
    line = f"[{flag}] {name}"
    if detail:
        line += f"  -- {detail}"
    print(line, flush=True)
    return bool(ok)


def section(title: str) -> None:
    print(f"\n==== {title} ====", flush=True)


# ---------------------------------------------------------------- HTTP 工具

def ctrl_request(
    base: str,
    method: str,
    path: str,
    body: Optional[dict] = None,
    timeout: float = 30.0,
) -> Tuple[int, Any]:
    url = base.rstrip("/") + path
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data is not None else {},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", "replace")
            status = resp.status
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        status = exc.code
    except OSError as exc:
        return 0, {"_transport_error": repr(exc)}
    try:
        return status, json.loads(raw)
    except json.JSONDecodeError:
        return status, {"_raw": raw}


def wait_control_health(base: str, timeout: float = 25.0) -> bool:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        status, obj = ctrl_request(base, "GET", "/healthz", timeout=3)
        if status == 200 and isinstance(obj, dict) and obj.get("ok"):
            return True
        last = (status, obj)
        time.sleep(0.3)
    print(f"  control health 未就绪，最后结果: {last}", flush=True)
    return False


def parse_http(raw: bytes) -> Tuple[int, Dict[str, str], bytes]:
    head, _, body = raw.partition(b"\r\n\r\n")
    lines = head.split(b"\r\n")
    code = 0
    if lines and lines[0].startswith(b"HTTP/"):
        try:
            code = int(lines[0].split(b" ", 2)[1])
        except (IndexError, ValueError):
            code = 0
    headers: Dict[str, str] = {}
    for line in lines[1:]:
        key, _, value = line.partition(b":")
        if key:
            headers[key.decode("ascii", "ignore").strip().lower()] = value.decode(
                "utf-8", "replace"
            ).strip()
    return code, headers, body


class RawConn:
    def __init__(self, host: str, port: int, timeout: float = 10.0) -> None:
        self.host = host
        self.port = port
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)

    def send(self, data: bytes) -> None:
        self.sock.sendall(data)

    def send_get(self, path: str, *, keep_alive: bool = False) -> None:
        conn = "keep-alive" if keep_alive else "close"
        self.send(
            f"GET {path} HTTP/1.1\r\nHost: ups-e2e\r\nConnection: {conn}\r\n\r\n".encode()
        )

    def recv_some(self, size: int = 8192) -> bytes:
        return self.sock.recv(size)

    def read_eof(self, max_wait: float = 15.0) -> Tuple[bytes, bool, float]:
        """读到对端关闭；返回 (累计字节, 是否观察到关闭, 耗时)。"""
        chunks = []
        start = time.monotonic()
        self.sock.settimeout(0.5)
        closed = False
        while time.monotonic() - start < max_wait:
            try:
                data = self.sock.recv(65536)
            except socket.timeout:
                continue
            except OSError:
                closed = True
                break
            if not data:
                closed = True
                break
            chunks.append(data)
        return b"".join(chunks), closed, time.monotonic() - start

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


def front_get(host: str, port: int, path: str, *, max_wait: float = 15.0) -> Tuple[int, Dict[str, str], bytes, float]:
    conn = RawConn(host, port, timeout=max_wait + 5)
    try:
        conn.send_get(path)
        raw, closed, elapsed = conn.read_eof(max_wait=max_wait)
        code, headers, body = parse_http(raw)
        if not closed and code == 0:
            raise RuntimeError(f"front GET {path} 超时且无响应")
        return code, headers, body, elapsed
    finally:
        conn.close()


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])
    finally:
        s.close()


# ---------------------------------------------------------------- 场景

def run_scenarios(control_base: str, front_host: str, front_port: int, spawned: bool) -> int:
    failures = 0

    def must(name: str, ok: bool, detail: str = "") -> None:
        nonlocal failures
        if not check(name, ok, detail):
            failures += 1

    st, status = ctrl_request(control_base, "GET", "/control/status")
    must("控制面 /control/status 可达", st == 200 and isinstance(status, dict), f"status={st}")
    if st != 200:
        return 100

    max_waiting = int(status["queue"]["max_waiting"])
    wait_timeout = float(status["queue"]["wait_timeout_s"])
    active = status.get("active")
    must("启动后已有就绪 active 代际（autostart）", bool(active) and active.get("ready"),
         f"active={active}")
    if not active:
        return failures + 1
    pid0 = active["pid"]
    gid0 = active["generation"]
    index0 = active["index"]
    print(f"  初始代际: {gid0} pid={pid0} 前端={front_host}:{front_port} "
          f"max_waiting={max_waiting} wait_timeout={wait_timeout}s", flush=True)

    # ---- 场景 1：固定端口查询返回样例状态 + PID ----
    section("场景 1：固定 TCP 端口查询 UPS 样例状态")
    code, headers, body, elapsed = front_get(front_host, front_port, "/ups/status")
    must("前端端口返回 HTTP 200", code == 200, f"code={code} elapsed={elapsed:.2f}s")
    try:
        payload = json.loads(body.decode("utf-8"))
    except Exception as exc:  # noqa: BLE001
        payload = {}
        must("响应体是合法 JSON", False, repr(exc))
    else:
        must("返回 UPS 样例状态字段", payload.get("sample") is True and "ups" in payload,
             f"state={payload.get('ups', {}).get('state') if isinstance(payload.get('ups'), dict) else None}")
        must("响应携带 worker 进程号且与 active 一致", payload.get("pid") == pid0,
             f"body_pid={payload.get('pid')} active_pid={pid0}")
        must("响应头 X-Ups-Pid 一致", headers.get("x-ups-pid") == str(pid0),
             f"header={headers.get('x-ups-pid')}")

    # ---- 场景 2：/control/start 换代，端口不变、PID 变化 ----
    section("场景 2：POST /control/start 更换服务进程（端口保持）")
    t0 = time.monotonic()
    st, started = ctrl_request(control_base, "POST", "/control/start", {"reason": "e2e-replace"})
    replace_wall = time.monotonic() - t0
    must("换代接口返回 200", st == 200 and started.get("ok") is True, f"status={st} body={str(started)[:200]}")
    new_active = started.get("active") if isinstance(started, dict) else None
    must("新代际已成为 active", bool(new_active) and new_active.get("ready"), str(new_active)[:160])
    pid1 = new_active["pid"] if new_active else None
    gid1 = new_active["generation"] if new_active else None
    must("换代后进程号发生变化（旧 PID=%s → 新 PID=%s）" % (pid0, pid1),
         pid1 is not None and pid1 != pid0, f"耗时 {replace_wall:.2f}s")

    code, headers, body, _ = front_get(front_host, front_port, "/ups/status")
    try:
        p1 = json.loads(body.decode())
    except Exception:  # noqa: BLE001
        p1 = {}
    must("同一前端端口换代后返回新 PID", code == 200 and p1.get("pid") == pid1,
         f"code={code} body_pid={p1.get('pid')}")

    st, status = ctrl_request(control_base, "GET", "/control/status")
    old_pub = next((g for g in status.get("generations", []) if g.get("index") == index0), None)
    must("旧代际状态为 stopped（已退役）", bool(old_pub) and old_pub.get("state") == "stopped",
         f"old={old_pub and {k: old_pub.get(k) for k in ('generation','state','pid','closed_connections')}}")
    must("控制面看到的前端端口始终未变", status["front"]["port"] == front_port,
         f"front={status['front']}")

    # ---- 场景 3：慢响应途中换代 → 旧连接截断，不续写新进程 ----
    section("场景 3：半截响应在旧进程退出时被关闭（不交给新进程续写）")
    probe = RawConn(front_host, front_port, timeout=25)
    try:
        probe.send_get("/ups/partial?chunks=300&delay=0.2", keep_alive=True)
        buf = b""
        deadline = time.monotonic() + 8
        probe.sock.settimeout(1.0)
        while time.monotonic() < deadline and b'"seq":2' not in buf:
            try:
                chunk = probe.recv_some()
            except socket.timeout:
                continue
            if not chunk:
                break
            buf += chunk
        must("已收到旧代际的响应头与若干分块",
             b"x-ups-pid" in buf.lower() and f'"pid":{pid1}'.encode() in buf
             and gid1.encode() in buf,
             f"收到 {len(buf)} 字节，头部片段={buf[:160]!r}")

        t0 = time.monotonic()
        st, cut = ctrl_request(control_base, "POST", "/control/start", {"reason": "e2e-cutover"})
        cut_wall = time.monotonic() - t0
        must("cutover 换代接口成功", st == 200 and cut.get("ok") is True, f"status={st}")
        cut_active = cut.get("active") or {}
        pid2 = cut_active.get("pid")
        gid2 = cut_active.get("generation")
        must("cutover 产生又一个新 PID（%s → %s）" % (pid1, pid2), pid2 and pid2 != pid1,
             f"接口耗时 {cut_wall:.2f}s（含旧进程宽限/强杀）")

        tail, closed, drain_elapsed = probe.read_eof(max_wait=15)
        allbytes = buf + tail
        must("旧进程退出后，它已接手的这条连接被网关关闭（读到 EOF/RST）",
             closed, f"drain={drain_elapsed:.2f}s tail={len(tail)}B")
        must("半截流没有出现完成标记 done（响应被截断而非续写完成）",
             b'"done":true' not in allbytes, f"总字节 {len(allbytes)}")
        must("旧连接上的字节全部属于旧代际，未混入新 PID=%s" % pid2,
             str(pid2).encode() not in allbytes and f'"pid":{pid1}'.encode() in allbytes,
             f"字节数={len(allbytes)}")
    finally:
        probe.close()

    code, _, body, _ = front_get(front_host, front_port, "/ups/status")
    try:
        p2 = json.loads(body.decode())
    except Exception:  # noqa: BLE001
        p2 = {}
    must("cutover 后新连接经同一端口返回最新 PID=%s" % pid2,
         code == 200 and p2.get("pid") == pid2, f"code={code} pid={p2.get('pid')}")

    st, status = ctrl_request(control_base, "GET", "/control/status")
    cut_old = next((g for g in status.get("generations", []) if g.get("generation") == gid1), None)
    must("被替换的旧代际记录了关闭的前端连接数 >= 1",
         bool(cut_old) and cut_old.get("closed_connections", 0) >= 1,
         f"old_cut={cut_old and {k: cut_old.get(k) for k in ('generation','state','closed_connections')}}")

    # ---- 场景 4：stop → 排队 → 队列满拒绝 → start 排空 ----
    section("场景 4：无就绪进程时排队；队列满返回 503；新进程就绪后排空")
    st, stopped = ctrl_request(control_base, "POST", "/control/stop")
    must("stop 接口成功", st == 200 and stopped.get("ok") is True, f"status={st}")
    st, status = ctrl_request(control_base, "GET", "/control/status")
    must("stop 后 active 为空，但前端端口仍在监听", status.get("active") is None,
         f"active={status.get('active')}")

    queued: list[RawConn] = []
    try:
        for i in range(max_waiting):
            c = RawConn(front_host, front_port, timeout=max(wait_timeout + 10, 20))
            c.send_get("/ups/status")
            queued.append(c)
        # 等待所有连接进入排队计数
        deadline = time.monotonic() + 6
        waiting = -1
        while time.monotonic() < deadline:
            _, stt = ctrl_request(control_base, "GET", "/control/status", timeout=5)
            waiting = int(stt.get("waiting_connections", -1))
            if waiting >= max_waiting:
                break
            time.sleep(0.2)
        must(f"{max_waiting} 条连接全部进入未分派等待队列（waiting={waiting}）",
             waiting >= max_waiting, f"waiting={waiting}")

        overflow = RawConn(front_host, front_port, timeout=8)
        try:
            overflow.send_get("/ups/status")
            raw4, closed4, el4 = overflow.read_eof(max_wait=6)
        finally:
            overflow.close()
        code4, h4, body4 = parse_http(raw4)
        must("队列排满时新连接被立即拒绝：HTTP 503 queue_full",
             code4 == 503 and b"queue_full" in body4 and closed4,
             f"code={code4} elapsed={el4:.2f}s body={body4[:120]!r}")

        t0 = time.monotonic()
        st, started = ctrl_request(control_base, "POST", "/control/start", {"reason": "e2e-drain"})
        start_wall = time.monotonic() - t0
        must("排队期间发起 start 成功", st == 200 and started.get("ok") is True, f"status={st}")
        drain_active = started.get("active") or {}
        pid3 = drain_active.get("pid")
        must("新就绪代际 PID=%s 与 cutover 代际不同" % pid3, bool(pid3) and pid3 != pid2,
             f"接口耗时 {start_wall:.2f}s")

        ok_drain = 0
        details = []
        for i, c in enumerate(queued):
            data, closed, el = c.read_eof(max_wait=15)
            code_q, _, body_q = parse_http(data)
            try:
                pq = json.loads(body_q.decode())
                good = code_q == 200 and pq.get("pid") == pid3
            except Exception:  # noqa: BLE001
                good = False
            if good and closed:
                ok_drain += 1
            else:
                details.append(f"#{i} code={code_q} closed={closed} body={body_q[:80]!r}")
        must(f"队列中 {max_waiting} 条连接在新进程就绪后全部得到应答且 PID 一致",
             ok_drain == max_waiting, f"成功 {ok_drain}/{max_waiting} {'; '.join(details[:3])}")
    finally:
        for c in queued:
            c.close()

    # ---- 场景 5：排队等待超时 → 503 no_ready_worker ----
    section("场景 5：长时间无就绪进程，排队连接有界等待后超时返回 503")
    ctrl_request(control_base, "POST", "/control/stop")
    timeout_conn = RawConn(front_host, front_port, timeout=wait_timeout + 10)
    try:
        timeout_conn.send_get("/ups/status")
        t0 = time.monotonic()
        raw_t, closed_t, el_t = timeout_conn.read_eof(max_wait=wait_timeout + 6)
        elapsed = time.monotonic() - t0
        code_t, _, body_t = parse_http(raw_t)
        must("等待超时返回 503 no_ready_worker",
             code_t == 503 and b"no_ready_worker" in body_t and closed_t,
             f"code={code_t} elapsed={elapsed:.2f}s body={body_t[:120]!r}")
        # spawn 模式 wait_timeout=2；target 模式取实例配置。给宽限区间。
        must("等待时长有界（约等于配置 wait_timeout=%ss，而非永久挂起）" % wait_timeout,
             wait_timeout - 1.5 <= elapsed <= wait_timeout + 6,
             f"实测 {elapsed:.2f}s")
    finally:
        timeout_conn.close()

    # ---- 场景 6：模拟启动失败 + 恢复 ----
    section("场景 6：模拟启动失败接口与失败后恢复")
    st, failed = ctrl_request(control_base, "POST", "/control/start",
                              {"simulate_failure": True, "reason": "e2e-fail"})
    must("模拟启动失败返回 HTTP 500", st == 500 and isinstance(failed, dict)
         and failed.get("error") == "start_failed", f"status={st} body={str(failed)[:220]}")
    tail = " | ".join(failed.get("log_tail", []) or [])
    must("失败响应带回子进程日志（含 simulated startup failure）",
         "simulated startup failure" in tail, f"tail={tail[-240:]}")
    st, status = ctrl_request(control_base, "GET", "/control/status")
    must("失败后 active 为空（此前已 stop）", status.get("active") is None,
         f"active={status.get('active')}")
    must("失败计数 starts_failed >= 1", status["counters"].get("starts_failed", 0) >= 1,
         f"counters={status['counters']}")

    code_gap, _, body_gap, gap_elapsed = front_get(
        front_host, front_port, "/ups/status", max_wait=wait_timeout + 8
    )
    must("失败空档期前端端口仍接入并在等待超时后给出 503",
         code_gap == 503 and b"no_ready_worker" in body_gap,
         f"code={code_gap} elapsed={gap_elapsed:.2f}s")

    st, recovered = ctrl_request(control_base, "POST", "/control/start", {"reason": "e2e-recover"})
    must("正常 start 从失败中恢复", st == 200 and recovered.get("ok") is True, f"status={st}")
    pid4 = (recovered.get("active") or {}).get("pid")
    code, _, body, _ = front_get(front_host, front_port, "/ups/status")
    try:
        p4 = json.loads(body.decode())
    except Exception:  # noqa: BLE001
        p4 = {}
    must("恢复后前端查询返回新 PID=%s" % pid4, code == 200 and p4.get("pid") == pid4,
         f"code={code} pid={p4.get('pid')}")

    # 失败接口在已有 active 时不应影响当前服务
    st, fail2 = ctrl_request(control_base, "POST", "/control/simulate-start-failure", {})
    must("专用 /control/simulate-start-failure 同样返回 500", st == 500, f"status={st}")
    st, status = ctrl_request(control_base, "GET", "/control/status")
    must("失败启动不替换当前 active（服务不中断）",
         (status.get("active") or {}).get("pid") == pid4,
         f"active_pid={(status.get('active') or {}).get('pid')} current={pid4}")
    code, _, body, _ = front_get(front_host, front_port, "/ups/status")
    try:
        p4b = json.loads(body.decode())
    except Exception:  # noqa: BLE001
        p4b = {}
    must("失败演练期间已有服务仍可查询且 PID 不变", code == 200 and p4b.get("pid") == pid4,
         f"code={code} pid={p4b.get('pid')}")

    # ---- 场景 7：事件日志 ----
    section("场景 7：控制事件日志完整记录换代/排队/拒绝/关闭")
    st, ev = ctrl_request(control_base, "GET", "/control/events?limit=500")
    kinds = {e.get("kind") for e in ev.get("events", [])} if isinstance(ev, dict) else set()
    required = [
        "gateway_listening", "worker_spawned", "worker_ready", "active_swapped",
        "worker_stopping", "worker_stopped", "queue_rejected", "wait_timeout",
        "start_failed", "generation_connections_closed",
    ]
    missing = [k for k in required if k not in kinds]
    must("事件包含全部关键类型", not missing, f"missing={missing} 共 {len(kinds)} 种事件")

    st, status = ctrl_request(control_base, "GET", "/control/status")
    ctr = status.get("counters", {})
    must("计数器：queue_rejected>=1 / wait_timeouts>=2 / dispatched>0 / 代际关闭连接>0",
         ctr.get("queue_rejected", 0) >= 1
         and ctr.get("wait_timeouts", 0) >= 2
         and ctr.get("connections_dispatched", 0) > 0
         and ctr.get("connections_closed_on_generation_exit", 0) >= 1,
         f"counters={ctr}")

    return failures


# ---------------------------------------------------------------- 进程编排

def spawn_gateway() -> Tuple[subprocess.Popen, int, int, Path]:
    control_port = free_port()
    front_port = free_port()
    log_path = Path(os.environ.get("UPS_E2E_LOG", "/tmp/ups_e2e_gateway.log"))
    log_f = open(log_path, "wb")  # noqa: SIM115 - 自测日志
    env = os.environ.copy()
    env.update(
        {
            "UPS_FRONT_HOST": "127.0.0.1",
            "UPS_FRONT_PORT": str(front_port),
            "UPS_CONTROL_HOST": "127.0.0.1",
            "UPS_CONTROL_PORT": str(control_port),
            "UPS_MAX_WAITING": "3",
            "UPS_WAIT_TIMEOUT": "2.0",
            "UPS_START_TIMEOUT": "10.0",
            "UPS_HEALTH_POLL_INTERVAL": "0.2",
            "UPS_STOP_GRACE": "2.0",
            "UPS_AUTOSTART": "1",
            "UPS_PROJECT_ROOT": str(ROOT),
            "PYTHONUNBUFFERED": "1",
            "PYTHONPATH": str(ROOT) + os.pathsep + env.get("PYTHONPATH", ""),
        }
    )
    proc = subprocess.Popen(
        [sys.executable, "-m", "ups_gateway.main"],
        cwd=str(ROOT),
        env=env,
        stdout=log_f,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    return proc, control_port, front_port, log_path


def terminate_proc(proc: subprocess.Popen, worker_pids: Optional[list[int]] = None) -> None:
    if proc.poll() is None:
        try:
            os.killpg(proc.pid, 15)  # SIGTERM 整个网关进程组
        except ProcessLookupError:
            proc.terminate()
        try:
            proc.wait(timeout=12)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, 9)
            except ProcessLookupError:
                proc.kill()
            proc.wait(timeout=5)
    # 兜底：worker 子进程以独立会话运行（便于按代际整组管理），
    # 若网关被硬杀而未来得及退役，按状态里记录的 PID 清理其进程组。
    for wpid in worker_pids or []:
        try:
            os.killpg(wpid, 9)
        except (ProcessLookupError, PermissionError):
            try:
                os.kill(wpid, 9)
            except (ProcessLookupError, PermissionError):
                pass


def main() -> int:
    parser = argparse.ArgumentParser(description="UPS 固定端口换代 E2E 自测")
    parser.add_argument("--mode", choices=["spawn", "target"], default="spawn")
    parser.add_argument("--control-url", default="http://127.0.0.1:8000")
    parser.add_argument("--front-host", default="127.0.0.1")
    parser.add_argument("--front-port", type=int, default=8080)
    args = parser.parse_args()

    proc = None
    log_path = None
    control_base = args.control_url.rstrip("/")
    try:
        if args.mode == "spawn":
            section("启动被测网关（spawn 隔离实例，紧凑超时参数）")
            proc, control_port, front_port, log_path = spawn_gateway()
            control_base = f"http://127.0.0.1:{control_port}"
            print(f"  control={control_base} front=127.0.0.1:{front_port} "
                  f"log={log_path}", flush=True)
            if not wait_control_health(control_base, timeout=30):
                print("网关启动失败，日志尾部：", flush=True)
                if log_path:
                    print("\n".join(log_path.read_text(errors="replace").splitlines()[-40:]))
                return 2
        else:
            control_base = args.control_url.rstrip("/")
            front_port = args.front_port
            print(f"  target 模式: control={control_base} front={args.front_host}:{front_port}",
                  flush=True)
            if not wait_control_health(control_base, timeout=10):
                print("目标控制面不可达，请先 docker compose up --build", flush=True)
                return 2

        failures = run_scenarios(control_base, args.front_host, front_port,
                                 spawned=(args.mode == "spawn"))
    finally:
        if proc is not None:
            worker_pids: list[int] = []
            try:
                st_all, status_all = ctrl_request(control_base, "GET", "/control/status", timeout=5)
                if st_all == 200 and isinstance(status_all, dict):
                    worker_pids = [
                        g["pid"] for g in status_all.get("generations", []) if g.get("pid")
                    ]
            except Exception:  # noqa: BLE001
                pass
            terminate_proc(proc, worker_pids=worker_pids)
            print(f"\n被测网关已回收（日志: {log_path}；兜底清理 worker PID: {worker_pids}）",
                  flush=True)

    total = len(CHECKS)
    passed = sum(1 for _, ok, _ in CHECKS if ok)
    print("\n" + "=" * 60, flush=True)
    print(f"自测结果: {passed}/{total} 通过, {total - passed} 失败", flush=True)
    if failures:
        print("失败项:", flush=True)
        for name, ok, detail in CHECKS:
            if not ok:
                print(f"  - {name} :: {detail}", flush=True)
        if log_path is not None and log_path.exists():
            print("\n网关日志尾部:", flush=True)
            lines = log_path.read_text(errors="replace").splitlines()
            print("\n".join(lines[-30:]), flush=True)
        return 1
    print("全部场景通过 ✅", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
