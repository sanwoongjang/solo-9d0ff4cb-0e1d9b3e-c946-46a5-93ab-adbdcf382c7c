"""UPS 固定端口接入服务。

- relay:   绑定永不更换的前端 TCP 端口，把连接按"代际"钉死转发给本地 HTTP 子进程
- control: FastAPI 启停 / 模拟启动失败控制面（与 relay 同进程、同事件循环）
- worker:  被 supervisor 拉起的本地 HTTP 子进程，应答 UPS 样例状态与进程号
"""

__version__ = "1.0.0"
