"""Bloqueo temporal tras varios fallos de autenticación (fuerza bruta)."""

from __future__ import annotations

import threading
import time
from collections import defaultdict, deque
from collections.abc import Callable


class LockoutTracker:
    """Cuenta fallos por clave (CP o IP) en una ventana deslizante.

    Con ``max_failures`` fallos dentro de ``window_s`` la clave queda bloqueada
    ``lockout_s`` segundos. Un éxito limpia el contador.
    """

    def __init__(
        self,
        max_failures: int = 5,
        window_s: float = 300.0,
        lockout_s: float = 300.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.max_failures = max_failures
        self.window_s = window_s
        self.lockout_s = lockout_s
        self._clock = clock
        self._failures: dict[str, deque[float]] = defaultdict(deque)
        self._blocked_until: dict[str, float] = {}
        self._lock = threading.Lock()

    def blocked_for(self, key: str) -> float:
        """Segundos de bloqueo que quedan (0 si no está bloqueado)."""
        with self._lock:
            until = self._blocked_until.get(key)
            if until is None:
                return 0.0
            remaining = until - self._clock()
            if remaining <= 0:
                del self._blocked_until[key]
                return 0.0
            return remaining

    def failure(self, key: str) -> bool:
        """Registra un fallo. Devuelve ``True`` si este fallo provoca el bloqueo."""
        now = self._clock()
        with self._lock:
            attempts = self._failures[key]
            attempts.append(now)
            while attempts and now - attempts[0] > self.window_s:
                attempts.popleft()
            if len(attempts) >= self.max_failures:
                self._blocked_until[key] = now + self.lockout_s
                attempts.clear()
                return True
            return False

    def success(self, key: str) -> None:
        with self._lock:
            self._failures.pop(key, None)
