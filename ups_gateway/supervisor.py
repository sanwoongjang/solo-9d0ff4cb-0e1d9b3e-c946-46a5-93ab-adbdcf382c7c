"""UPS 后端子进程的代际（generation）管理。

关键不变量：
1. 前端 TCP 端口只由 relay 绑定一次，换代过程中不关闭、不重绑。
2. 同一时刻只有一个 active 代际；新代际通过健康检查后才原子切换。
3. 排队连接只在 active 切换到"就绪代际"时被唤醒分派；stop / 启动失败时
   active 可以为 None，前端端口仍接受新连接并在有限队列里等待。
4. 每条已分派连接钉死在某个代际上（见 relay）。代际退出时，它名下已接手
   的前端连接会被显式关闭；不存在把半截响应交给新代际续写的路径。
"""
from __future__ import annotations

import asyncio
import itertools
import os
import signal
import socket
import sys
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Deque, Dict, List, Optional, Set

from .config import Settings
from .events import EventLog


class QueueFull(Exception):
    """查询排队已满（首字节后的查询等待位）。"""

    def __init__(self, limit: int, *, scope: str = "waiting") -> None:
        super().__init__(f"waiting queue full (limit={limit}, scope={scope})")
        self.limit = limit
        self.scope = scope


class WaitTimeout(Exception):
    """排队等待新就绪进程超时。"""

    def __init__(self, timeout: float) -> None:
        super().__init__(f"no ready worker within {timeout:g}s")
        self.timeout = timeout


class StartFailed(Exception):
    """worker 子进程启动失败 / 就绪超时（含模拟失败）。"""

    def __init__(
        self,
        message: str,
        *,
        gid: Optional[str] = None,
        log_tail: Optional[List[str]] = None,
    ) -> None:
        super().__init__(message)
        self.gid = gid
        self.log_tail = log_tail or []


def free_loopback_port() -> int:
    """让内核分配一个空闲回环端口（受控环境下竞争可忽略）。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


@dataclass(eq=False)
class FrontSession:
    """一条钉定在某个代际上的前端连接会话（按对象身份哈希，可放入集合）。"""

    sid: int
    writer: asyncio.StreamWriter
    counted: bool = False       # 关闭计数是否已计入 closed_connections（幂等守卫）
    force_closed: bool = False   # 是否由代际退役/崩溃流程主动关闭


@dataclass
class Generation:
    gid: str
    index: int
    port: int
    fail_mode: bool
    process: Optional[asyncio.subprocess.Process] = None
    pid: Optional[int] = None
    returncode: Optional[int] = None
    started_wall: float = field(default_factory=time.time)
    started_mono: float = field(default_factory=time.monotonic)
    ready: bool = False
    # spawning -> ready -> retiring -> stopped ; 失败为 failed ; 异常退出为 crashed
    state: str = "spawning"
    log_tail: Deque[str] = field(default_factory=lambda: deque(maxlen=80))
    # 钉在本代际上的前端会话 / 中继泵任务
    sessions: Set[FrontSession] = field(default_factory=set)
    pump_tasks: Set[asyncio.Task] = field(default_factory=set)
    dispatched: int = 0
    closed_connections: int = 0
    watcher: Optional[asyncio.Task] = None

    def register_session(self, session: FrontSession) -> None:
        self.sessions.add(session)

    def unregister_session(self, session: FrontSession) -> None:
        self.sessions.discard(session)

    def add_pump(self, task: asyncio.Task) -> None:
        self.pump_tasks.add(task)
        task.add_done_callback(self.pump_tasks.discard)

    def discard_pump(self, task: asyncio.Task) -> None:
        self.pump_tasks.discard(task)

    def public(self) -> Dict[str, Any]:
        return {
            "generation": self.gid,
            "index": self.index,
            "pid": self.pid,
            "listen": f"127.0.0.1:{self.port}",
            "port": self.port,
            "state": self.state,
            "ready": self.ready,
            "fail_mode": self.fail_mode,
            "returncode": self.returncode,
            "started_at": round(self.started_wall, 3),
            "uptime_s": round(time.monotonic() - self.started_mono, 2),
            "dispatched": self.dispatched,
            "active_connections": len(self.sessions),
            "closed_connections": self.closed_connections,
            "log_tail": list(self.log_tail)[-20:],
        }


class Supervisor:
    def __init__(self, settings: Settings, events: EventLog) -> None:
        self.s = settings
        self.events = events
        self._gen_seq = itertools.count(1)
        self.generations: Dict[str, Generation] = {}
        self._active: Optional[Generation] = None
        self._waiters: List[asyncio.Future] = []
        self._waiting = 0
        # 串行化 start/stop 控制动作；relay 的数据面不获取此锁
        self._control_lock = asyncio.Lock()
        self.counters: Dict[str, int] = {
            "starts_ok": 0,
            "starts_failed": 0,
            "stops": 0,
            "empty_timeouts": 0,
            "empty_evicted": 0,
            "first_byte_queries": 0,
            "queue_rejected": 0,
            "wait_timeouts": 0,
            "connections_dispatched": 0,
            "connections_closed_on_generation_exit": 0,
        }
        # relay 会在启动时注入空连池的实时计数回调，用于 /control/status
        self.empty_connections_provider: Optional[Callable[[], int]] = None

    # ---------- 队列（数据面调用，均在同一事件循环线程内同步完成计数） ----------

    def reserve_waiting(self) -> None:
        if self._waiting >= self.s.max_waiting:
            raise QueueFull(self.s.max_waiting)
        self._waiting += 1

    def release_waiting(self) -> None:
        if self._waiting > 0:
            self._waiting -= 1

    def waiting_count(self) -> int:
        return self._waiting

    def active_gid(self) -> Optional[str]:
        return self._active.gid if self._active is not None else None

    async def wait_for_active(self, timeout: float) -> Generation:
        """等待一个就绪的 active 代际；超时抛 WaitTimeout。"""
        if self._active is not None and self._active.ready:
            return self._active
        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()
        self._waiters.append(fut)
        try:
            await asyncio.wait_for(fut, timeout)
        except asyncio.TimeoutError:
            raise WaitTimeout(timeout)
        finally:
            if fut in self._waiters:
                self._waiters.remove(fut)
        gen = self._active
        if gen is None or not gen.ready:
            # 被唤醒时恰好又发生 stop/失败切换：继续按超时语义处理，
            # 不让连接落到一个未就绪代际上。
            raise WaitTimeout(timeout)
        return gen

    def _notify_waiters(self) -> None:
        for fut in list(self._waiters):
            if not fut.done():
                fut.set_result(True)

    def record_queue_rejected(self) -> None:
        self.counters["queue_rejected"] += 1

    def record_wait_timeout(self) -> None:
        self.counters["wait_timeouts"] += 1

    def record_empty_timeout(self) -> None:
        self.counters["empty_timeouts"] += 1

    def record_empty_evicted(self) -> None:
        self.counters["empty_evicted"] += 1

    def record_first_byte_query(self) -> None:
        self.counters["first_byte_queries"] += 1

    def empty_connection_count(self) -> int:
        if self.empty_connections_provider is None:
            return 0
        try:
            return int(self.empty_connections_provider())
        except Exception:  # noqa: BLE001
            return 0

    def note_dispatched(self, gen: Generation) -> None:
        gen.dispatched += 1
        self.counters["connections_dispatched"] += 1

    def status(self) -> Dict[str, Any]:
        return {
            "service": "ups-port-keeper",
            "front": {"host": self.s.front_host, "port": self.s.front_port},
            "control": {"host": self.s.control_host, "port": self.s.control_port},
            "active": self._active.public() if self._active is not None else None,
            "waiting_connections": self._waiting,
            "empty_connections": self.empty_connection_count(),
            "empty": {
                "max_empty_connections": self.s.max_empty_connections,
                "first_byte_timeout_s": self.s.first_byte_timeout,
            },
            "queue": {
                "max_waiting": self.s.max_waiting,
                "wait_timeout_s": self.s.wait_timeout,
            },
            "timeouts": {
                "start_timeout_s": self.s.start_timeout,
                "stop_grace_s": self.s.stop_grace,
            },
            "counters": dict(self.counters),
            "generations": [g.public() for g in self.generations.values()],
        }

    # ---------- 启停 ----------

    async def start(
        self,
        *,
        simulate_failure: bool = False,
        reason: Optional[str] = None,
    ) -> Generation:
        """拉起新一代 worker；就绪后原子切换为 active，并退役旧代际。

        simulate_failure=True 时子进程以 UPS_FAIL_START=1 启动，会立即非零退出，
        用于验证启动失败路径；此时 active 保持不变（可能为 None）。
        """
        async with self._control_lock:
            index = next(self._gen_seq)
            gid = f"gen-{index:03d}-{uuid.uuid4().hex[:8]}"
            port = free_loopback_port()
            gen = Generation(
                gid=gid, index=index, port=port, fail_mode=simulate_failure
            )
            self.generations[gid] = gen

            env = os.environ.copy()
            env["UPS_GENERATION_ID"] = gid
            env["UPS_WORKER_PORT"] = str(port)
            if simulate_failure:
                env["UPS_FAIL_START"] = "1"

            cmd = [
                sys.executable,
                "-m",
                "ups_gateway.worker",
                "--port",
                str(port),
                "--generation",
                gid,
            ]
            self.events.add(
                "worker_spawned",
                generation=gid,
                index=index,
                port=port,
                fail_mode=simulate_failure,
                reason=reason,
                cmd=" ".join(cmd),
                cwd=self.s.project_root,
            )
            try:
                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    cwd=self.s.project_root,
                    env=env,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    # 独立进程组，退役时可整组 SIGTERM/SIGKILL
                    start_new_session=True,
                )
            except OSError as exc:
                gen.state = "failed"
                self.counters["starts_failed"] += 1
                self.events.add(
                    "start_failed", generation=gid, error=f"spawn failed: {exc!r}"
                )
                raise StartFailed(f"无法拉起 worker 子进程: {exc}", gid=gid) from exc

            gen.process = proc
            gen.pid = proc.pid
            gen.watcher = asyncio.create_task(self._watch_process(gen), name=f"watch-{gid}")
            if proc.stdout is not None:
                asyncio.create_task(self._drain_stream(proc.stdout, gen, "stdout"))
            if proc.stderr is not None:
                asyncio.create_task(self._drain_stream(proc.stderr, gen, "stderr"))

            if not await self._wait_ready(gen):
                tail = list(gen.log_tail)
                await self._terminate(gen)
                gen.state = "failed"
                gen.ready = False
                self.counters["starts_failed"] += 1
                self.events.add(
                    "start_failed",
                    generation=gid,
                    pid=gen.pid,
                    fail_mode=simulate_failure,
                    returncode=gen.returncode,
                    log_tail=tail[-10:],
                )
                raise StartFailed(
                    (
                        f"worker {gid} 未在 {self.s.start_timeout:g}s 内就绪"
                        + ("（模拟启动失败）" if simulate_failure else "")
                    ),
                    gid=gid,
                    log_tail=tail,
                )

            gen.ready = True
            gen.state = "ready"
            self.counters["starts_ok"] += 1
            previous = self._active
            # 原子切换：此后新分派的连接全部钉到新一代
            self._active = gen
            self.events.add(
                "worker_ready", generation=gid, pid=gen.pid, port=port
            )
            self.events.add(
                "active_swapped",
                generation=gid,
                previous=previous.gid if previous is not None else None,
                waiting=self._waiting,
            )
            self._notify_waiters()

            if previous is not None and previous is not gen:
                # 旧代际退出时会关闭它已接手的全部前端连接
                await self._retire(previous)
            return gen

    async def stop(self) -> List[str]:
        """停止当前服务：先撤下 active（新连接转入排队），再退役所有在跑代际。"""
        async with self._control_lock:
            self.counters["stops"] += 1
            active = self._active
            self._active = None
            self.events.add(
                "stop_requested",
                active=active.gid if active is not None else None,
                waiting=self._waiting,
            )
            stopped: List[str] = []
            targets = [g for g in self.generations.values() if g.state in ("ready", "retiring", "spawning")]
            # active 优先
            if active is not None and active in targets:
                await self._retire(active)
                stopped.append(active.gid)
            for gen in targets:
                if gen is active:
                    continue
                await self._retire(gen)
                stopped.append(gen.gid)
            return stopped

    async def restart(self) -> Generation:
        await self.stop()
        return await self.start(reason="restart")

    async def shutdown(self) -> None:
        """进程退出前清理所有 worker 子进程。"""
        for gen in list(self.generations.values()):
            if gen.state in ("ready", "retiring", "spawning"):
                try:
                    await self._retire(gen)
                except Exception as exc:  # noqa: BLE001
                    self.events.add("shutdown_retire_error", generation=gen.gid, error=repr(exc))

    # ---------- 内部实现 ----------

    async def _drain_stream(self, stream: asyncio.StreamReader, gen: Generation, name: str) -> None:
        try:
            while True:
                line = await stream.readline()
                if not line:
                    break
                text = line.decode("utf-8", "replace").rstrip()
                if text:
                    gen.log_tail.append(f"[{name}] {text}")
        except Exception:  # noqa: BLE001
            pass

    async def _probe_health(self, gen: Generation) -> bool:
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(self.s.worker_host, gen.port), timeout=1.0
            )
        except (OSError, asyncio.TimeoutError):
            return False
        try:
            writer.write(
                b"GET /healthz HTTP/1.1\r\n"
                b"Host: 127.0.0.1\r\n"
                b"Connection: close\r\n\r\n"
            )
            await writer.drain()
            data = await asyncio.wait_for(reader.read(4096), timeout=1.5)
            head = data.split(b"\r\n", 1)[0]
            return head.startswith(b"HTTP/1.") and b" 200" in head and b'"ok":true' in data
        except (OSError, asyncio.TimeoutError):
            return False
        finally:
            try:
                writer.close()
            except Exception:  # noqa: BLE001
                pass

    async def _wait_ready(self, gen: Generation) -> bool:
        deadline = time.monotonic() + self.s.start_timeout
        while time.monotonic() < deadline:
            if gen.process is not None and gen.process.returncode is not None:
                self.events.add(
                    "worker_exited_early",
                    generation=gen.gid,
                    returncode=gen.process.returncode,
                )
                gen.returncode = gen.process.returncode
                return False
            if await self._probe_health(gen):
                return True
            await asyncio.sleep(self.s.health_interval)
        return False

    async def _watch_process(self, gen: Generation) -> None:
        """单个代际进程的退出守望者。

        若进程在非退役流程中自行退出（崩溃 / 被外部杀死），立即关闭它名下
        已接手的前端连接，并撤下 active，让新连接进入排队等待新进程。
        """
        proc = gen.process
        if proc is None:
            return
        try:
            rc = await proc.wait()
        except Exception as exc:  # noqa: BLE001
            rc = f"wait-error:{exc!r}"
        gen.returncode = rc if isinstance(rc, int) else None
        if gen.state == "retiring":
            # _retire 负责收尾与关连接，这里只记录
            self.events.add(
                "worker_exited",
                generation=gen.gid,
                pid=gen.pid,
                returncode=rc,
                phase="retiring",
            )
            return
        self.events.add(
            "worker_exited",
            generation=gen.gid,
            pid=gen.pid,
            returncode=rc,
            phase=gen.state,
        )
        await self._close_generation_connections(gen, reason=f"worker process exited rc={rc}")
        if gen.state not in ("failed",):
            gen.state = "crashed" if rc not in (0, -signal.SIGTERM, -signal.SIGKILL) else "stopped"
        if self._active is gen:
            self._active = None
            self.events.add("active_lost", generation=gen.gid)

    def report_session_end(
        self,
        gen: Generation,
        session: FrontSession,
        *,
        backend_first: bool,
    ) -> None:
        """relay 会话拆除时回报。

        用于补齐竞态计数：若后端方向先断、且代际正处于退出/退役窗口
        （进程 returncode 已出现或状态为 retiring/stopped/crashed），
        说明这条连接是被旧进程退出带走的，计入"代际退出关闭的连接"。
        正常 HTTP 应答完成时 worker 进程仍在 ready，不会误计。
        """
        if session.counted:
            return
        process_dead = gen.process is not None and gen.process.returncode is not None
        lifecycle_window = gen.state in ("retiring", "stopped", "crashed") or process_dead
        if backend_first and lifecycle_window:
            session.counted = True
            gen.closed_connections += 1
            self.counters["connections_closed_on_generation_exit"] += 1

    async def _retire(self, gen: Generation) -> None:
        if gen.state in ("stopped", "failed"):
            return
        gen.state = "retiring"
        self.events.add(
            "worker_stopping",
            generation=gen.gid,
            pid=gen.pid,
            active_connections=len(gen.sessions),
        )
        # 关键顺序：先关闭该代际已接手的全部前端连接（含发了一半的响应），
        # 再终止子进程。此时会话仍在注册表中，计数确定、无竞态漏记。
        await self._close_generation_connections(
            gen, reason="generation retired / replaced"
        )
        await self._terminate(gen)
        gen.state = "stopped"
        self.events.add(
            "worker_stopped",
            generation=gen.gid,
            pid=gen.pid,
            returncode=gen.returncode,
            closed_connections=gen.closed_connections,
        )

    async def _terminate(self, gen: Generation) -> None:
        proc = gen.process
        if proc is None:
            return
        if proc.returncode is None:
            try:
                # start_new_session=True 时子进程是新进程组组长，pid 即 pgid
                os.killpg(proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                try:
                    proc.terminate()
                except Exception:  # noqa: BLE001
                    pass
            except OSError:
                try:
                    proc.terminate()
                except Exception:  # noqa: BLE001
                    pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=self.s.stop_grace)
            except asyncio.TimeoutError:
                self.events.add("worker_sigkill", generation=gen.gid, grace_s=self.s.stop_grace)
                await self._kill(gen)
        else:
            try:
                gen.returncode = proc.returncode
            except Exception:  # noqa: BLE001
                pass

    async def _kill(self, gen: Generation) -> None:
        proc = gen.process
        if proc is None:
            return
        if proc.returncode is None:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                try:
                    proc.kill()
                except Exception:  # noqa: BLE001
                    pass
            except OSError:
                try:
                    proc.kill()
                except Exception:  # noqa: BLE001
                    pass
        try:
            await asyncio.wait_for(proc.wait(), timeout=5.0)
        except Exception:  # noqa: BLE001
            pass

    async def _close_generation_connections(self, gen: Generation, *, reason: str) -> None:
        """关闭并计数某代际名下所有仍注册的前端会话。幂等（按 session.counted）。"""
        sessions = list(gen.sessions)
        tasks = list(gen.pump_tasks)
        counted_now = 0
        for session in sessions:
            if not session.counted:
                session.counted = True
                session.force_closed = True
                gen.closed_connections += 1
                self.counters["connections_closed_on_generation_exit"] += 1
                counted_now += 1
            try:
                session.writer.close()
            except Exception:  # noqa: BLE001
                pass
        # 给关闭流程一个调度机会，然后 abort 仍未关闭的底层传输
        await asyncio.sleep(0.05)
        for session in sessions:
            transport = session.writer.transport
            if transport is not None and not transport.is_closing():
                try:
                    transport.abort()
                except Exception:  # noqa: BLE001
                    pass
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if sessions:
            self.events.add(
                "generation_connections_closed",
                generation=gen.gid,
                sessions=len(sessions),
                counted=counted_now,
                total_closed=gen.closed_connections,
                reason=reason,
            )
