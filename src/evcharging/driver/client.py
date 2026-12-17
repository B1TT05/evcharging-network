"""EV Driver: aplicación del conductor (Kafka).

* Publica peticiones en ``evc.driver.requests``.
* Escucha su topic privado ``evc.driver.<id>.events`` (autorización, progreso,
  ticket, incidencias) y el estado público de la red ``evc.cp.status``.
* Modo fichero: ejecuta una lista de servicios uno tras otro, esperando al
  ticket de cada uno y una pausa entre ellos.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from evcharging.common import topics
from evcharging.common.bus import KafkaBus

log = logging.getLogger(__name__)

FINAL_EVENTS = {"ticket", "denied", "cancelled"}


class DriverClient:
    def __init__(
        self,
        driver_id: str,
        bus: KafkaBus,
        on_event: Callable[[dict[str, Any]], None] | None = None,
        central_timeout_s: float = 10.0,
    ) -> None:
        self.driver_id = driver_id
        self.bus = bus
        self.on_event = on_event or (lambda _e: None)
        self.central_timeout_s = central_timeout_s
        self.stop_event = threading.Event()
        self.network: dict[str, dict[str, Any]] = {}
        self.last_status_at = 0.0
        self.tickets: list[dict[str, Any]] = []
        self._events: list[dict[str, Any]] = []
        self._cond = threading.Condition()
        self._threads: list[threading.Thread] = []

    # ------------------------------------------------------------ Kafka
    def start(self) -> None:
        self.bus.ensure_topics([topics.driver_topic(self.driver_id)])
        group = f"evc-driver-{self.driver_id}"
        self._threads = [
            threading.Thread(
                target=self.bus.consume,
                args=(
                    [topics.driver_topic(self.driver_id)],
                    group,
                    self._on_message,
                    self.stop_event,
                    "earliest",
                ),
                daemon=True,
                name="driver-events",
            ),
            threading.Thread(
                target=self.bus.consume,
                args=(
                    [topics.CP_STATUS],
                    f"{group}-status-{int(time.time())}",
                    self._on_status,
                    self.stop_event,
                    "latest",
                ),
                daemon=True,
                name="driver-status",
            ),
        ]
        for thread in self._threads:
            thread.start()

    def close(self, timeout: float = 10.0) -> None:
        """Detiene los consumidores y espera a que abandonen sus grupos."""
        self.stop_event.set()
        for thread in self._threads:
            thread.join(timeout)

    def _on_status(self, _topic: str, _key: str | None, value: dict[str, Any]) -> None:
        self.network = {cp["cp_id"]: cp for cp in value.get("cps", [])}
        self.last_status_at = time.monotonic()

    def _on_message(self, _topic: str, _key: str | None, value: dict[str, Any]) -> None:
        if value.get("type") == "ticket":
            self.tickets.append(value)
        with self._cond:
            self._events.append(value)
            self._cond.notify_all()
        self.on_event(value)

    @property
    def central_alive(self) -> bool:
        return time.monotonic() - self.last_status_at < self.central_timeout_s

    def available(self) -> list[dict[str, Any]]:
        return sorted(
            (cp for cp in self.network.values() if cp.get("available")), key=lambda c: c["cp_id"]
        )

    # ------------------------------------------------------------ peticiones
    def request(self, cp_id: str) -> float:
        """Publica la petición y devuelve su instante (para filtrar respuestas)."""
        now = time.time()
        self.bus.publish(
            topics.DRIVER_REQUESTS,
            {
                "type": "request_charge",
                "driver_id": self.driver_id,
                "cp_id": cp_id,
                "ts": now,
            },
            key=self.driver_id,
        )
        self.bus.flush(5)
        return now

    def wait_final(
        self,
        cp_id: str,
        response_timeout_s: float,
        since: int,
        requested_at: float | None = None,
    ) -> dict[str, Any] | None:
        """Espera el desenlace de una petición: ticket, denegación o cancelación.

        Ignora eventos anteriores a la petición (p. ej. reenviados tras un
        reinicio). Sin respuesta en ``response_timeout_s`` devuelve ``None``.
        Una vez autorizada espera al ticket mientras la Central siga viva.
        """
        not_before = (requested_at or time.time()) - 2
        deadline = time.monotonic() + response_timeout_s
        session_id: str | None = None
        while not self.stop_event.is_set():
            with self._cond:
                for event in self._events[since:]:
                    if event.get("cp_id") != cp_id or event.get("ts", not_before) < not_before:
                        continue
                    kind = event.get("type")
                    event_session = event.get("session_id") or event.get("id")
                    if kind == "authorized":
                        session_id = str(event.get("session_id"))
                    elif (kind == "denied" and session_id is None) or (
                        kind in ("ticket", "cancelled") and event_session == session_id
                    ):
                        return event
                since = len(self._events)
                self._cond.wait(0.5)
            if session_id is not None and self.central_alive:
                deadline = time.monotonic() + response_timeout_s
            if time.monotonic() > deadline:
                return None
        return None

    def event_count(self) -> int:
        with self._cond:
            return len(self._events)

    def run_services(
        self,
        cp_ids: list[str],
        response_timeout_s: float,
        pause_s: float,
        report: Callable[[str], None],
    ) -> list[dict[str, Any] | None]:
        results: list[dict[str, Any] | None] = []
        for i, cp_id in enumerate(cp_ids, 1):
            if self.stop_event.is_set():
                break
            report(f"Servicio {i}/{len(cp_ids)}: solicitando recarga en {cp_id}")
            mark = self.event_count()
            requested_at = self.request(cp_id)
            outcome = self.wait_final(cp_id, response_timeout_s, mark, requested_at)
            if outcome is None:
                report("Imposible conectar con la CENTRAL: sin respuesta a la petición")
            results.append(outcome)
            if i < len(cp_ids):
                self.stop_event.wait(pause_s)
        return results


def read_services(path: Path) -> list[str]:
    services = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if line:
            services.append(line)
    return services
