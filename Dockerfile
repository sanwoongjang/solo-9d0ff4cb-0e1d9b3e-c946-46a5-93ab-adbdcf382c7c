FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# 先拷贝依赖清单以利用 Docker 层缓存
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# 接入服务（固定端口中继 + FastAPI 控制面）与 UPS worker 子进程
COPY ups_gateway /app/ups_gateway

# 8080: UPS 查询前端 TCP 端口（worker 换代期间始终由网关持有，保持不变）
# 8000: FastAPI 启停 / 模拟失败控制面
EXPOSE 8080 8000

# 非 root 运行
RUN useradd --create-home --uid 10001 ups \
    && chown -R ups:ups /app
USER ups

HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=10 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).status == 200 else 1)"

# 入口进程同时承载前端中继与控制面，并在启动时自动拉起第一代 UPS worker
CMD ["python", "-m", "ups_gateway.main"]
