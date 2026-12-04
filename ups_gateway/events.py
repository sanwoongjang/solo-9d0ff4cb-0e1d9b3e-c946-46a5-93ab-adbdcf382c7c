"""环形事件日志：记录换代、排队、拒绝、连接关闭等关键动作，供 /control/events 核对。"""
from __future__ import annotations

import collections
import itertools
import time
from typing import Any, Deque, Dict, List


class EventLog:
    def __init__(self, maxlen: int = 300) -> None:
        self._events: Deque[Dict[str, Any]] = collections.deque(maxlen=maxlen)
        self._seq = itertools.count(1)

    def add(self, kind: str, **fields: Any) -> Dict[str, Any]:
        event = {
            "seq": next(self._seq),
            "wall": round(time.time(), 3),
            "mono": round(time.monotonic(), 3),
            "kind": kind,
            **fields,
        }
        self._events.append(event)
        return event

    def list(self, limit: int = 100) -> List[Dict[str, Any]]:
        items = list(self._events)
        return items[-limit:] if limit and limit > 0 else items
