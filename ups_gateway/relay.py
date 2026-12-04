"""前端 TCP 接入中继（固定端口，换代不变）。

这是一个与 HTTP 语义解耦的裸字节双向中继：
- 每个接入连接先在 Supervisor 的限量队列里排队；
- 拿到就绪代际后，建立到该代际回环 HTTP 端口的后端连接；
- 此后该前端连接与该代际 1:1 钉死，两个方向原样转发字节；
- 任何一方结束（尤其旧代际进程退出 / 被退役）都会拆除整条前端连接，
  半截响应就此截断，绝不会把剩余字节转到新代际续写。

队列满 / 等待超时由本模块直接回一个标准 HTTP 503（带 JSON 说明）后关闭。
"""
from __future__ import annotations

import asyncio
import itertools
import json
import time
from typing import Optional

from .config import Settings
from .events import EventLog
from .supervisor import (
    FrontSession,
    Generation,
    QueueFull,
    Supervisor,
    WaitTimeout,
)


def http_error_response(
    status: int,
    reason: str,
    code: str,
    message: str,
    *,
    retry_after: Optional[int] = None,
) -> bytes:
    body = json.dumps(
        {
            "ok": False,
            "error": code,
            "message": message,
            "ts": round(time.time(), 3),
        },
        ensure_ascii=False,
    ).encode("utf-8")
    head = [
        f"HTTP/1.1 {status} {reason}",
        "Content-Type: application/json; charset=utf-8",
        f"Content-Length: {len(body)}",
        "Connection: close",
        "Cache-Control: no-store",
    ]
    if retry_after is not None:
        head.append(f"Retry-After: {retry_after}")
    return ("\r\n".join(head) + "\r\n\r\n").encode("ascii") + body


async def _pump(
    src: asyncio.StreamReader,
    dst: asyncio.StreamWriter,
    *,
    chunk_size: int = 65536,
) -> None:
    """把 src 的字节持续拷到 dst；任一方向出错即结束本泵。"""
    try:
        while True:
            chunk = await src.read(chunk_size)
            if not chunk:
                break
            dst.write(chunk)
            await dst.drain()
    except asyncio.CancelledError:
        raise
    except (ConnectionResetError, BrokenPipeError, RuntimeError, OSError):
        # 对端关闭 / 连接重置都属于正常的会话结束
        pass
    finally:
        try:
            if not dst.is_closing():
                dst.close()
        except Exception:  # noqa: BLE001
            pass


class FrontRelay:
    def __init__(self, settings: Settings, supervisor: Supervisor, events: EventLog) -> None:
        self.s = settings
        self.sup = supervisor
        self.events = events
        self._conn_seq = itertools.count(1)
        self.server: Optional[asyncio.AbstractServer] = None

    async def start(self) -> asyncio.AbstractServer:
        # 关键：这个端口只在这里绑定一次，整个进程生命周期内不变。
        self.server = await asyncio.start_server(
            self.handle,
            host=self.s.front_host,
            port=self.s.front_port,
            backlog=512,
        )
        return self.server

    async def serve_forever(self) -> None:
        assert self.server is not None
        await self.server.serve_forever()

    async def stop(self) -> None:
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()

    async def _write_error_and_close(
        self,
        writer: asyncio.StreamWriter,
        payload: bytes,
        *,
        conn_id: int,
        code: str,
    ) -> None:
        try:
            writer.write(payload)
            await writer.drain()
        except OSError:
            pass
        try:
            writer.close()
        except Exception:  # noqa: BLE001
            pass
        self.events.add("front_error_response", conn=conn_id, code=code)

    async def handle(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        conn_id = next(self._conn_seq)
        peer = writer.get_extra_info("peername")
        peer_s = f"{peer[0]}:{peer[1]}" if peer else "unknown"

        # 1) 限量领取"未分派等待位"。满了立即拒绝（不占用等待队列）。
        try:
            self.sup.reserve_waiting()
        except QueueFull as exc:
            self.sup.record_queue_rejected()
            self.events.add(
                "queue_rejected",
                conn=conn_id,
                peer=peer_s,
                limit=exc.limit,
                waiting=self.sup.waiting_count(),
            )
            await self._write_error_and_close(
                writer,
                http_error_response(
                    503,
                    "Service Unavailable",
                    "queue_full",
                    f"UPS 接入队列已满（最多 {exc.limit} 个未分派连接）；"
                    "请稍后重试，或由客户端设置更短的超时。",
                    retry_after=1,
                ),
                conn_id=conn_id,
                code="queue_full",
            )
            return

        gen: Optional[Generation] = None
        session: Optional[FrontSession] = None
        backend_writer: Optional[asyncio.StreamWriter] = None
        up_task: Optional[asyncio.Task] = None
        down_task: Optional[asyncio.Task] = None
        backend_first = False

        try:
            # 2) 等待新进程就绪（有界）。此期间前端端口照常接受连接。
            try:
                gen = await self.sup.wait_for_active(self.s.wait_timeout)
            except WaitTimeout as exc:
                self.sup.release_waiting()
                self.sup.record_wait_timeout()
                self.events.add(
                    "wait_timeout",
                    conn=conn_id,
                    peer=peer_s,
                    timeout_s=exc.timeout,
                )
                await self._write_error_and_close(
                    writer,
                    http_error_response(
                        503,
                        "Service Unavailable",
                        "no_ready_worker",
                        f"{exc.timeout:g}s 内没有就绪的 UPS 工作进程；"
                        "前端端口始终在线并已接收本连接，可稍后重试。",
                        retry_after=2,
                    ),
                    conn_id=conn_id,
                    code="no_ready_worker",
                )
                return

            # 已分派：释放等待位，从此该连接钉死在 gen 上。
            self.sup.release_waiting()
            self.sup.note_dispatched(gen)
            self.events.add(
                "connection_dispatched",
                conn=conn_id,
                peer=peer_s,
                generation=gen.gid,
                pid=gen.pid,
                waiting=self.sup.waiting_count(),
            )

            # 3) 连接到这一代后端的回环 HTTP 端口（只连一次，不做任何重试/改写）。
            try:
                backend_reader, backend_writer = await asyncio.wait_for(
                    asyncio.open_connection(self.s.worker_host, gen.port),
                    timeout=3.0,
                )
            except (OSError, asyncio.TimeoutError) as exc:
                self.events.add(
                    "backend_connect_failed",
                    conn=conn_id,
                    generation=gen.gid,
                    error=repr(exc),
                )
                await self._write_error_and_close(
                    writer,
                    http_error_response(
                        502,
                        "Bad Gateway",
                        "backend_unreachable",
                        f"连接钉定的代际 {gen.gid}（pid={gen.pid}）不可达：{exc!r}",
                    ),
                    conn_id=conn_id,
                    code="backend_unreachable",
                )
                return

            session = FrontSession(sid=conn_id, writer=writer)
            gen.register_session(session)

            # 4) 双向裸转发。两个泵中任一个结束（后端退出 / 客户端断开），
            #    整条会话拆除——不迁移、不续写。
            up_task = asyncio.create_task(
                _pump(reader, backend_writer), name=f"conn-{conn_id}-front-to-worker"
            )
            down_task = asyncio.create_task(
                _pump(backend_reader, writer), name=f"conn-{conn_id}-worker-to-front"
            )
            gen.add_pump(up_task)
            gen.add_pump(down_task)

            done, pending = await asyncio.wait(
                {up_task, down_task}, return_when=asyncio.FIRST_COMPLETED
            )
            # 后端→前端方向先结束，意味着后端代际关闭了这条会话（进程退出/被退役）。
            # 若两个泵被退役流程同时取消，则计数已由 Supervisor 关连接路径幂等完成。
            backend_first = down_task in done and not up_task.done()
            for task in pending:
                task.cancel()
            await asyncio.gather(up_task, down_task, return_exceptions=True)
            first = next(iter(done)) if done else None
            self.events.add(
                "connection_pump_end",
                conn=conn_id,
                generation=gen.gid,
                ended_by=first.get_name() if first else "unknown",
                backend_first=backend_first,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            self.events.add("relay_handler_error", conn=conn_id, error=repr(exc))
        finally:
            # 先回报结束原因（幂等计数），再注销会话；每步独立容错，
            # 保证下面的 socket 关闭一定执行。
            if gen is not None and session is not None:
                try:
                    self.sup.report_session_end(
                        gen, session, backend_first=backend_first
                    )
                    gen.unregister_session(session)
                except Exception as exc:  # noqa: BLE001
                    self.events.add("session_cleanup_error", conn=conn_id, error=repr(exc))
            if gen is not None:
                if up_task is not None:
                    gen.discard_pump(up_task)
                if down_task is not None:
                    gen.discard_pump(down_task)
            if backend_writer is not None:
                try:
                    if not backend_writer.is_closing():
                        backend_writer.close()
                except Exception:  # noqa: BLE001
                    pass
            try:
                if not writer.is_closing():
                    writer.close()
            except Exception:  # noqa: BLE001
                pass
