"""Difusión de eventos de la Central a los navegadores conectados por WebSocket."""

from __future__ import annotations

import asyncio
import json
import threading
from typing import Any


class EventHub:
    def __init__(self, queue_size: int = 500) -> None:
        self._queues: set[asyncio.Queue[str]] = set()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._lock = threading.Lock()
        self._queue_size = queue_size

    def bind(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    def subscribe(self) -> asyncio.Queue[str]:
        queue: asyncio.Queue[str] = asyncio.Queue(self._queue_size)
        with self._lock:
            self._queues.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[str]) -> None:
        with self._lock:
            self._queues.discard(queue)

    @staticmethod
    def _offer(queue: asyncio.Queue[str], message: str) -> None:
        if queue.full():  # cliente lento: se descarta lo más antiguo
            queue.get_nowait()
        queue.put_nowait(message)

    def publish(self, kind: str, payload: dict[str, Any]) -> None:
        """Seguro desde cualquier hilo."""
        loop = self._loop
        if loop is None or loop.is_closed():
            return
        message = json.dumps({"kind": kind, "data": payload}, default=str, ensure_ascii=False)
        with self._lock:
            queues = list(self._queues)
        for queue in queues:
            loop.call_soon_threadsafe(self._offer, queue, message)
