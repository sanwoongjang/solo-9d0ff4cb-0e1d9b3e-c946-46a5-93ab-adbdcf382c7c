"""UPS 样例查询 HTTP 子进程。

由 ups_gateway.supervisor 以独立子进程方式拉起，只监听 127.0.0.1 的分配端口。
- GET /healthz      就绪探测
- GET /ups/status   返回 UPS 样例状态 + 本进程 PID / 代际号（换代后 PID 必然变化）
- GET /ups/partial  分块慢速响应，用于演练"旧进程退出时半截响应被截断、
                     绝不会交给新进程续写"
- 环境变量 UPS_FAIL_START=1 时启动即非零退出，模拟启动失败。
"""
from __future__ import annotations

import argparse
import asyncio
import os
import time

from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse, StreamingResponse
import uvicorn

GENERATION_ID = os.environ.get("UPS_GENERATION_ID", "gen-unknown")
PID = os.getpid()
STARTED_WALL = time.time()

app = FastAPI(title="UPS sample worker", version="1.0.0")


def _sample_ups() -> dict:
    # 固定样例数据；少量随时间波动，让两次查询可区分但不影响断言
    return {
        "model": "APC Smart-UPS SMT3000 (样例)",
        "manufacturer": "SampleUPS",
        "state": "online",
        "on_battery": False,
        "battery": {
            "capacity_pct": 97,
            "runtime_min": 42,
            "voltage_v": 54.2,
            "temperature_c": 27.5,
            "replace_due": False,
        },
        "output": {
            "voltage_v": 230.1,
            "frequency_hz": 50.0,
            "load_w": 1820,
            "load_pct": 61,
            "current_a": 7.9,
        },
        "input": {"voltage_v": 229.4, "frequency_hz": 50.0, "brownout": False},
        "alarms": [],
    }


@app.get("/healthz")
async def healthz() -> dict:
    return {"ok": True, "pid": PID, "generation": GENERATION_ID, "uptime_s": round(time.time() - STARTED_WALL, 3)}


@app.get("/ups/status")
async def ups_status() -> JSONResponse:
    payload = {
        "service": "ups-status",
        "sample": True,
        "generation": GENERATION_ID,
        "pid": PID,
        "started_at": round(STARTED_WALL, 3),
        "queried_at": round(time.time(), 3),
        "ups": _sample_ups(),
    }
    # 显式响应头也带 PID/代际，方便裸 TCP 中继场景下核对连接钉定关系
    return JSONResponse(
        payload,
        headers={"X-Ups-Pid": str(PID), "X-Ups-Generation": GENERATION_ID},
    )


@app.get("/ups/partial")
async def ups_partial(
    chunks: int = Query(default=40, ge=1, le=1000),
    delay: float = Query(default=0.25, ge=0.0, le=30.0),
) -> StreamingResponse:
    """慢速分块流：每块带 seq 与本进程 pid/代际，最后一块才是 done 标记。"""

    async def stream():
        for seq in range(chunks):
            yield (
                '{"seq":%d,"pid":%d,"generation":"%s","pad":"%s"}\n'
                % (seq, PID, GENERATION_ID, "x" * 48)
            ).encode("utf-8")
            await asyncio.sleep(delay)
        yield b'{"done":true,"pid":%d,"generation":"%s"}\n' % (
            PID,
            GENERATION_ID.encode("utf-8"),
        )

    return StreamingResponse(
        stream(),
        media_type="application/x-ndjson",
        headers={
            "X-Ups-Pid": str(PID),
            "X-Ups-Generation": GENERATION_ID,
            "X-Stream-Chunks": str(chunks),
        },
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="UPS sample HTTP worker subprocess")
    parser.add_argument("--port", type=int, required=True, help="loopback HTTP port")
    parser.add_argument("--generation", default=GENERATION_ID, help="generation id")
    args = parser.parse_args()

    if os.environ.get("UPS_FAIL_START") == "1":
        # 模拟 UPS 硬件握手 / 端口占用等启动失败：打印原因后非零退出。
        print(
            f"[worker {args.generation} pid={os.getpid()}] "
            "simulated startup failure: UPS controller handshake timeout "
            "(UPS_FAIL_START=1)",
            file=__import__("sys").stderr,
            flush=True,
        )
        raise SystemExit(3)

    print(
        f"[worker {args.generation} pid={os.getpid()}] listening on 127.0.0.1:{args.port}",
        flush=True,
    )
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
