"""前端 TCP 接入中继（固定端口，换代不变）。

这是一个与 HTTP 语义解耦的裸字节双向中继，接入生命周期分两个阶段：

1. 空连阶段（收到查询首字节之前）：连接只被保留在“空连池”里，**不占查询
   等待位**。空连池上限 `UPS_MAX_EMPTY_CONNECTIONS`；池满时提前关闭池内最早
   接入、仍未发数据的一条连接，以接纳新连接。单条空连最多等
   `UPS_FIRST_BYTE_TIMEOUT` 秒，超时直接关闭（不回 HTTP 响应）。
2. 查询阶段（收到首字节之后）：才占用“查询等待位”（上限 `UPS_MAX_WAITING`），
   排队期限从首字节到达时起算。排满回 503 queue_full；在 `UPS_WAIT_TIMEOUT`
   内没有就绪代际则回 503 no_ready_worker。分派时取**当时**的现役代际并 1:1
   钉死，首字节与后续字节按原顺序原样透传；旧代际退出/被退役时整条连接拆除，
   半截响应就地截断，绝不交给新代际续写。
"""
from __future__ import annotations

import asyncio
import itertools
import json
import time
from dataclasses import dataclass
from typing import Dict, Optional

from .config import Settings
from .events import EventLog
from .supervisor import (
    FrontSession,
    Generation,
    QueueFull,
    Supervisor,
    WaitTimeout,
)


@dataclass(eq=False)
class EmptyConnection:
    """已接入但尚未发送查询首字节的前端连接。"""

    conn_id: int
    writer: asyncio.StreamWriter
    peer: str
    evicted: bool = False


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
        # 空连池：尚未发首字节的前端连接（不占查询等待位），按接入先后排序。
        self._empty: Dict[int, EmptyConnection] = {}
        self._closing_empty: set[asyncio.StreamWriter] = set()
        self.sup.empty_connections_provider = lambda: len(self._empty)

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
        except (OSError, RuntimeError):
            pass
        try:
            writer.close()
        except Exception:  # noqa: BLE001
            pass
        self.events.add("front_error_response", conn=conn_id, code=code)

    def _admit_empty(self, conn: EmptyConnection) -> Optional[EmptyConnection]:
        """把连接放入空连池；若池已满，先关闭最早接入的一条空连。

        返回被淘汰的连接（若无则 None）。调用方负责关闭被淘汰连接。
        淘汰对象一定是"尚未发送任何查询字节"的连接，因此不会影响已进入
        查询排队的请求。
        """
        limit = max(1, self.s.max_empty_connections)
        evicted: Optional[EmptyConnection] = None
        if len(self._empty) >= limit and self._empty:
            oldest_id = next(iter(self._empty))
            evicted = self._empty.pop(oldest_id)
            evicted.evicted = True
            self.sup.record_empty_evicted()
        self._empty[conn.conn_id] = conn
        return evicted

    def _drop_empty(self, conn: EmptyConnection) -> None:
        if self._empty.get(conn.conn_id) is conn:
            del self._empty[conn.conn_id]

    async def _close_empty(self, conn: EmptyConnection, *, reason: str) -> None:
        """提前关闭一条尚未发数据的空连（不发 HTTP 响应，直接断开）。"""
        self._drop_empty(conn)
        try:
            conn.writer.close()
        except Exception:  # noqa: BLE001
            pass
        self.events.add(
            "empty_connection_closed",
            conn=conn.conn_id,
            peer=conn.peer,
            reason=reason,
            evicted=conn.evicted,
            empty_count=len(self._empty),
        )

    async def _watch_peer_gone(
        self, reader: asyncio.StreamReader, sink: list[bytes]
    ) -> None:
        """排队期间监视客户端断开；读到的后续字节先存入 sink 以免丢失。

        返回（即 EOF / 连接重置）表示客户端在等待分派时已放弃本查询。
        这些字节之后会按原顺序先于双向泵写给后端，因此不改变字节顺序。
        """
        try:
            while True:
                chunk = await reader.read(65536)
                if not chunk:
                    return
                sink.append(chunk)
        except (ConnectionResetError, RuntimeError, OSError):
            return

    async def handle(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        conn_id = next(self._conn_seq)
        peer = writer.get_extra_info("peername")
        peer_s = f"{peer[0]}:{peer[1]}" if peer else "unknown"

        # 1) 空连阶段：只保留前端连接，不占查询等待位。
        conn = EmptyConnection(conn_id=conn_id, writer=writer, peer=peer_s)
        evicted = self._admit_empty(conn)
        if evicted is not None:
            await self._close_empty(evicted, reason="evicted_for_new_connection")
        self.events.add(
            "empty_connection_accepted",
            conn=conn_id,
            peer=peer_s,
            empty_count=len(self._empty),
        )

        # 2) 有界等待首字节：超时或在等待期间被淘汰则直接关闭。
        try:
            first = await asyncio.wait_for(reader.read(65536), self.s.first_byte_timeout)
        except asyncio.TimeoutError:
            self._drop_empty(conn)
            try:
                writer.close()
            except Exception:  # noqa: BLE001
                pass
            self.sup.record_empty_timeout()
            self.events.add(
                "first_byte_timeout",
                conn=conn_id,
                peer=peer_s,
                timeout_s=self.s.first_byte_timeout,
                evicted=conn.evicted,
                empty_count=len(self._empty),
            )
            return
        except (ConnectionResetError, RuntimeError, OSError) as exc:
            self._drop_empty(conn)
            self.events.add(
                "empty_connection_closed",
                conn=conn_id,
                peer=peer_s,
                reason="client_closed",
                error=repr(exc),
                evicted=conn.evicted,
                empty_count=len(self._empty),
            )
            try:
                writer.close()
            except Exception:  # noqa: BLE001
                pass
            return

        if conn.evicted:
            # 在被淘汰的那一刻到首字节到达之间的竞态：该连接已被安排关闭。
            self._drop_empty(conn)
            self.events.add(
                "empty_connection_closed",
                conn=conn_id,
                peer=peer_s,
                reason="evicted_after_first_byte",
                evicted=True,
                empty_count=len(self._empty),
            )
            try:
                writer.close()
            except Exception:  # noqa: BLE001
                pass
            return

        self._drop_empty(conn)
        self.events.add(
            "first_byte_received",
            conn=conn_id,
            peer=peer_s,
            first_bytes=len(first),
            remaining_empty=len(self._empty),
        )
        if not first:
            # 客户端在发任何数据前关闭：正常结束，不占查询等待位。
            try:
                writer.close()
            except Exception:  # noqa: BLE001
                pass
            return
        self.sup.record_first_byte_query()
        first_byte_at = time.monotonic()

        # 3) 查询阶段：收到首字节后才占查询等待位；排满立即 503。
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
                    f"UPS 查询排队已满（最多 {exc.limit} 条已收到查询首字节、"
                    "等待就绪进程的连接）；请稍后重试，或由客户端设置更短的超时。",
                    retry_after=1,
                ),
                conn_id=conn_id,
                code="queue_full",
            )
            return

        # 查询等待位已占用；无论后续走哪条路径（分派、超时、异常、取消），
        # 都在 finally 里释放一次，保证计数不泄漏。
        waiting_held = True
        gen: Optional[Generation] = None
        session: Optional[FrontSession] = None
        backend_writer: Optional[asyncio.StreamWriter] = None
        up_task: Optional[asyncio.Task] = None
        down_task: Optional[asyncio.Task] = None
        backend_first = False
        buffered: list[bytes] = []   # 排队期间客户端已发送的后续字节（先于双向泵写出）

        try:
            # 4) 等待现役进程就绪，期限从收到首字节起算（有界）。
            #    等待期间同时监视客户端是否已关闭（例如只发首字节就断开），
            #    一旦断开立即释放查询等待位并结束，不占用排队名额到超时。
            wait_task = asyncio.create_task(
                self.sup.wait_for_active(
                    max(0.0, self.s.wait_timeout - (time.monotonic() - first_byte_at))
                ),
                name=f"conn-{conn_id}-wait-active",
            )
            peer_task = asyncio.create_task(
                self._watch_peer_gone(reader, buffered), name=f"conn-{conn_id}-watch-peer"
            )
            try:
                done, _ = await asyncio.wait(
                    {wait_task, peer_task}, return_when=asyncio.FIRST_COMPLETED
                )
                peer_gone = peer_task in done
                wait_done = wait_task in done
            finally:
                for task in (wait_task, peer_task):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(wait_task, peer_task, return_exceptions=True)

            if peer_gone and not wait_done:
                self.events.add(
                    "query_abandoned",
                    conn=conn_id,
                    peer=peer_s,
                    waiting_held=waiting_held,
                )
                return

            exc = wait_task.exception()
            if isinstance(exc, WaitTimeout):
                self.sup.record_wait_timeout()
                self.events.add(
                    "wait_timeout",
                    conn=conn_id,
                    peer=peer_s,
                    timeout_s=self.s.wait_timeout,
                    waited_s=round(time.monotonic() - first_byte_at, 3),
                )
                await self._write_error_and_close(
                    writer,
                    http_error_response(
                        503,
                        "Service Unavailable",
                        "no_ready_worker",
                        f"自收到查询首字节起 {self.s.wait_timeout:g}s 内没有就绪的 UPS 工作进程；"
                        "前端端口始终在线并已接收本连接，可稍后重试。",
                        retry_after=2,
                    ),
                    conn_id=conn_id,
                    code="no_ready_worker",
                )
                return
            if exc is not None:
                raise exc
            gen = wait_task.result()

            # 已分派：该连接从此钉死在**分派这一刻**的现役 gen 上。
            waiting_held = False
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

            # 5) 连接到这一代后端的回环 HTTP 端口（只连一次，不做任何重试/改写）。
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

            # 6) 把首字节及排队期间已收到的后续字节按原顺序先写给后端，
            #    再开始双向泵；顺序 = 客户端原始字节顺序，不重排、不改写。
            try:
                for chunk in [first, *buffered]:
                    backend_writer.write(chunk)
                await backend_writer.drain()
            except (ConnectionResetError, BrokenPipeError, RuntimeError, OSError) as exc:
                self.events.add(
                    "backend_first_bytes_failed",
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
                        f"向钉定的代际 {gen.gid}（pid={gen.pid}）透传首字节失败：{exc!r}",
                    ),
                    conn_id=conn_id,
                    code="backend_unreachable",
                )
                return

            # 7) 双向裸转发。两个泵中任一个结束（后端退出 / 客户端断开），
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
            ended_by = next(iter(done)) if done else None
            self.events.add(
                "connection_pump_end",
                conn=conn_id,
                generation=gen.gid,
                ended_by=ended_by.get_name() if ended_by else "unknown",
                backend_first=backend_first,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            self.events.add("relay_handler_error", conn=conn_id, error=repr(exc))
        finally:
            # 查询等待位兜底释放：覆盖超时分支、异常与任务取消（计数不泄漏）。
            if waiting_held:
                self.sup.release_waiting()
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
