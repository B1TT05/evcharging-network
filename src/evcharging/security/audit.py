"""Auditoría de seguridad.

Cada evento se guarda en la tabla ``audit_events`` (consultable desde la API)
y, opcionalmente, en un fichero JSON Lines apto para un SIEM. Nunca se
registran secretos (tokens ni claves).
"""

from __future__ import annotations

import json
import logging
import threading
from collections.abc import Callable
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)


class AuditEvent(StrEnum):
    CP_REGISTERED = "CP_REGISTERED"
    CP_REGISTER_REJECTED = "CP_REGISTER_REJECTED"
    CP_UNREGISTERED = "CP_UNREGISTERED"
    CP_LOCATION_CHANGED = "CP_LOCATION_CHANGED"
    CP_TOKEN_ROTATED = "CP_TOKEN_ROTATED"  # noqa: S105
    AUTH_SUCCESS = "AUTH_SUCCESS"
    AUTH_FAILED = "AUTH_FAILED"
    AUTH_BLOCKED = "AUTH_BLOCKED"
    KEY_ISSUED = "KEY_ISSUED"
    KEY_REVOKED = "KEY_REVOKED"
    ENCRYPTION_ERROR = "ENCRYPTION_ERROR"
    CP_STATUS_CHANGED = "CP_STATUS_CHANGED"
    CP_STOPPED = "CP_STOPPED"
    CP_RESUMED = "CP_RESUMED"
    CHARGE_AUTHORIZED = "CHARGE_AUTHORIZED"
    CHARGE_DENIED = "CHARGE_DENIED"
    CHARGE_COMPLETED = "CHARGE_COMPLETED"
    WEATHER_ALERT = "WEATHER_ALERT"
    WEATHER_CLEARED = "WEATHER_CLEARED"
    API_UNAUTHORIZED = "API_UNAUTHORIZED"


Sink = Callable[[dict[str, Any]], None]


class AuditLogger:
    def __init__(self, source: str, path: Path | None = None, sink: Sink | None = None) -> None:
        self.source = source
        self._sink = sink
        self._path = path
        self._lock = threading.Lock()
        if path is not None:
            path.parent.mkdir(parents=True, exist_ok=True)

    def record(
        self,
        event: AuditEvent,
        *,
        ip: str | None = None,
        cp_id: str | None = None,
        driver_id: str | None = None,
        **detail: Any,
    ) -> dict[str, Any]:
        entry: dict[str, Any] = {
            "ts": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "source": self.source,
            "event": event.value,
            "ip": ip,
            "cp_id": cp_id,
            "driver_id": driver_id,
            "detail": detail or None,
        }
        if self._path is not None:
            line = json.dumps(entry, ensure_ascii=False, default=str)
            with self._lock, self._path.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")
        if self._sink is not None:
            try:
                self._sink(entry)
            except Exception:
                log.exception("No se pudo guardar el evento de auditoría en BD")
        return entry
