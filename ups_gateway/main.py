"""进程入口：启动固定端口中继 + FastAPI 控制面，并按环境自动拉起第一代 worker。

运行：python -m ups_gateway.main

信号与关停说明（重要）：
uvicorn 0.55 的 Server.serve() 用 capture_signals() 接管 SIGTERM/SIGINT，
在优雅关停结束后会恢复"进入前的处理器"并重新抛出捕获到的信号，以保留
进程被信号终止的语义。若进入前是默认处理器，重抛会直接杀死本进程，
导致我们来不及在 finally 里回收 worker 子进程。
因此这里在 asyncio 启动前预装一个只置标志、不退出的处理器：uvicorn 会把
它当作原始处理器保存并在最后恢复，重抛的信号由它接住，serve() 正常返回，
随后 finally 依次停中继、退役全部 worker 代际，进程以 0 退出。
"""
from __future__ import annotations

import asyncio
import signal
import sys
from typing import Optional

import uvicorn

from .config import Settings
from .control import create_control_app
from .events import EventLog
from .relay import FrontRelay
from .supervisor import Supervisor

_SHUTDOWN_REQUESTED = False


def _install_signal_handlers() -> None:
    """预装信号处理器（仅主线程有效；非主线程调用时 signal.signal 会抛错）。"""

    def _handler(signum: int, frame: object) -> None:  # noqa: ARG001
        global _SHUTDOWN_REQUESTED
        _SHUTDOWN_REQUESTED = True

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _handler)
        except (ValueError, OSError):
            # 非主线程或环境不支持：交给运行时默认行为 / uvicorn
            pass


async def run() -> int:
    settings = Settings.from_env()
    events = EventLog()
    supervisor = Supervisor(settings, events)
    relay = FrontRelay(settings, supervisor, events)

    # 先绑定永远不变的前端端口；绑定失败直接退出（端口被占用等）。
    try:
        await relay.start()
    except OSError as exc:
        print(
            f"[gateway] 前端端口 {settings.front_host}:{settings.front_port} 绑定失败: {exc!r}",
            file=sys.stderr,
            flush=True,
        )
        return 2
    events.add(
        "gateway_listening",
        front_host=settings.front_host,
        front_port=settings.front_port,
        control_port=settings.control_port,
        max_empty_connections=settings.max_empty_connections,
        first_byte_timeout_s=settings.first_byte_timeout,
        max_waiting=settings.max_waiting,
        wait_timeout_s=settings.wait_timeout,
        autostart=settings.autostart,
    )
    print(
        f"[gateway] UPS 前端 TCP 端口已固定监听 {settings.front_host}:{settings.front_port} "
        f"(空连上限 {settings.max_empty_connections}，首字节超时 {settings.first_byte_timeout:g}s；"
        f"查询排队上限 {settings.max_waiting}，排队超时 {settings.wait_timeout:g}s)",
        flush=True,
    )

    app = create_control_app(supervisor, events)
    uvicorn_config = uvicorn.Config(
        app,
        host=settings.control_host,
        port=settings.control_port,
        log_level="info",
        access_log=False,
    )
    control_server = uvicorn.Server(uvicorn_config)

    if settings.autostart:
        try:
            gen = await supervisor.start(reason="autostart")
            events.add("autostart_ok", generation=gen.gid, pid=gen.pid)
            print(
                f"[gateway] 第一代 UPS worker 就绪: {gen.gid} pid={gen.pid} "
                f"127.0.0.1:{gen.port}",
                flush=True,
            )
        except Exception as exc:  # noqa: BLE001
            # 自动启动失败也不能拖垮接入端口与控制面：端口继续服务，
            # 连接进入排队，等待运维通过 /control/start 恢复。
            events.add("autostart_failed", error=repr(exc))
            print(
                f"[gateway] 自动启动 worker 失败（控制面仍可用）: {exc!r}",
                file=sys.stderr,
                flush=True,
            )

    relay_task = asyncio.create_task(relay.serve_forever(), name="front-relay")

    try:
        if _SHUTDOWN_REQUESTED:
            # 信号在 uvicorn 接管前（如自动拉起期间）到达：不再启动控制面服务循环。
            events.add("shutdown_before_serve")
        else:
            # uvicorn 内部接管 SIGTERM/SIGINT，优雅关停后会重抛信号；
            # 由于我们预装了兜底处理器，这里会正常返回而不是被信号杀死。
            await control_server.serve()
    finally:
        relay_task.cancel()
        try:
            await relay_task
        except BaseException:  # noqa: BLE001 - 取消即预期
            pass
        await relay.stop()
        # 回收全部 worker 子进程；退役流程会关闭各代际名下已接手的前端连接。
        await supervisor.shutdown()
        events.add("gateway_shutdown")
        print("[gateway] 已停止中继与全部 worker 子进程，退出", flush=True)
    return 0


def main() -> Optional[int]:
    _install_signal_handlers()
    try:
        return asyncio.run(run())
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
