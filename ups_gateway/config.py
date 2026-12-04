"""环境变量配置。所有时间单位为秒。"""
from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


def _float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


def _bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on", "y")


@dataclass(frozen=True)
class Settings:
    # 前端 UPS 查询端口（更换后端进程时这个端口始终由本进程持有，绝不重新绑定）
    front_host: str
    front_port: int
    # FastAPI 控制面端口
    control_host: str
    control_port: int
    # 后端 UPS 子进程只监听回环地址，端口由 supervisor 分配空闲端口
    worker_host: str
    # 尚未发送查询首字节的"空连"上限（只保留前端连接，不占查询等待位）
    max_empty_connections: int
    # 空连等待首字节的最长时间，超时直接关闭
    first_byte_timeout: float
    # 已收到首字节、正在等待分派的查询排队上限
    max_waiting: int
    # 查询排队等待"就绪代际"的最长时间（从收到首字节起算），超时返回 503
    wait_timeout: float
    # 启动子进程后等待 /healthz 就绪的最长时间
    start_timeout: float
    health_interval: float
    # 旧进程优雅退出宽限，超时 SIGKILL
    stop_grace: float
    # 网关启动后是否自动拉起第一代 worker
    autostart: bool
    # 拉起 `python -m ups_gateway.worker` 时的工作目录 / PYTHONPATH 根
    project_root: str

    @classmethod
    def from_env(cls) -> "Settings":
        root = os.environ.get("UPS_PROJECT_ROOT") or os.getcwd()
        return cls(
            front_host=os.environ.get("UPS_FRONT_HOST", "0.0.0.0"),
            front_port=_int("UPS_FRONT_PORT", 8080),
            control_host=os.environ.get("UPS_CONTROL_HOST", "0.0.0.0"),
            control_port=_int("UPS_CONTROL_PORT", 8000),
            worker_host=os.environ.get("UPS_WORKER_HOST", "127.0.0.1"),
            max_empty_connections=_int("UPS_MAX_EMPTY_CONNECTIONS", 64),
            first_byte_timeout=_float("UPS_FIRST_BYTE_TIMEOUT", 10.0),
            max_waiting=_int("UPS_MAX_WAITING", 64),
            wait_timeout=_float("UPS_WAIT_TIMEOUT", 10.0),
            start_timeout=_float("UPS_START_TIMEOUT", 15.0),
            health_interval=_float("UPS_HEALTH_POLL_INTERVAL", 0.25),
            stop_grace=_float("UPS_STOP_GRACE", 4.0),
            autostart=_bool("UPS_AUTOSTART", True),
            project_root=os.path.abspath(root),
        )
