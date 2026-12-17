"""Arranque de la Central: une la lógica con Kafka, PostgreSQL, sockets y HTTP."""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

import uvicorn

from evcharging.central.api import create_app
from evcharging.central.core import Central, CentralConfig
from evcharging.central.events import EventHub
from evcharging.central.monitor_server import MonitorServer
from evcharging.common import topics
from evcharging.common.bus import KafkaBus
from evcharging.common.config import CentralSettings, KafkaSettings, TLSSettings
from evcharging.db.engine import make_engine, upgrade
from evcharging.db.store import Store
from evcharging.security.audit import AuditLogger
from evcharging.security.crypto import KeyVault
from evcharging.security.lockout import LockoutTracker
from evcharging.security.tls import server_context

log = logging.getLogger(__name__)

REQUEST_TTL_S = 30.0


class CentralService:
    def __init__(self, settings: CentralSettings, kafka: KafkaSettings, tls: TLSSettings) -> None:
        if settings.master_key is None:
            raise SystemExit("Falta EVC_MASTER_KEY (genérala con: evcharging keys master)")
        if not settings.operator_keys:
            log.warning("Sin EVC_OPERATOR_KEYS: las acciones de operador quedan deshabilitadas")
        self.settings = settings
        self.tls = tls
        upgrade(settings.database_url)
        self.store = Store(make_engine(settings.database_url))
        self.bus = KafkaBus(kafka.client_config(), client_id="evc-central")
        self.hub = EventHub()
        self.audit = AuditLogger("central", settings.audit_log_path, sink=self.store.add_audit)
        self.central = Central(
            store=self.store,
            vault=KeyVault(settings.master_key.get_secret_value()),
            bus=self.bus,
            audit=self.audit,
            config=CentralConfig(
                price_per_kwh=settings.price_per_kwh,
                heartbeat_timeout_s=settings.heartbeat_timeout_s,
            ),
            lockout=LockoutTracker(settings.auth_max_failures, 300, settings.auth_lockout_s),
            events=self.hub.publish,
        )
        self.stop_event = threading.Event()
        self._known_driver_topics: set[str] = set()
        self._kafka_ok = False
        tls_ctx = (
            server_context(tls.cert, tls.key, tls.ca, tls.require_client_cert)  # type: ignore[arg-type]
            if tls.server_enabled
            else None
        )
        self.monitor_server = MonitorServer(
            self.central, settings.tcp_host, settings.tcp_port, tls_ctx
        )

    # ---------------------------------------------------------------- Kafka
    def _on_driver_request(self, _topic: str, _key: str | None, value: dict[str, Any]) -> None:
        if value.get("type") != "request_charge":
            return
        ts = value.get("ts")
        if isinstance(ts, (int, float)) and time.time() - ts > REQUEST_TTL_S:
            log.info("Petición caducada de %s descartada", value.get("driver_id"))
            return
        driver_id = str(value.get("driver_id", ""))
        topic = topics.driver_topic(driver_id)
        if topic not in self._known_driver_topics:
            self.bus.ensure_topics([topic])
            self._known_driver_topics.add(topic)
        self.central.request_charge(driver_id, str(value.get("cp_id", "")))

    def _on_telemetry(self, _topic: str, _key: str | None, value: dict[str, Any]) -> None:
        self.central.telemetry(value)

    def _status_loop(self) -> None:
        last_sync = 0.0
        last_health = 0.0
        while not self.stop_event.is_set():
            try:
                self.central.tick()
                now = time.monotonic()
                if now - last_sync > 5:
                    self.central.sync_registry()
                    last_sync = now
                if now - last_health > 5:
                    self._kafka_ok = self.bus.healthy(timeout=2)
                    last_health = now
                self.bus.publish(topics.CP_STATUS, self.central.public_status())
            except Exception:
                log.exception("Error en el bucle periódico")
            self.stop_event.wait(self.settings.status_publish_interval_s)

    def health(self) -> dict[str, bool]:
        return {
            "database": self.store.ping(),
            "kafka": self._kafka_ok,
            "monitor_server": self.monitor_server.ready.is_set(),
        }

    # ---------------------------------------------------------------- arranque
    def _thread(self, target: Any, name: str, *args: Any) -> None:
        threading.Thread(target=target, args=args, name=name, daemon=True).start()

    def run(self) -> None:
        self.central.load()
        try:
            self.bus.ensure_topics([topics.DRIVER_REQUESTS, topics.CP_TELEMETRY, topics.CP_STATUS])
        except Exception as exc:
            log.warning("No se pudieron crear los topics todavía: %s", exc)
        self._thread(self.monitor_server.serve_forever, "monitor-server")
        self._thread(
            self.bus.consume,
            "kafka-requests",
            [topics.DRIVER_REQUESTS],
            "evc-central-requests",
            self._on_driver_request,
            self.stop_event,
        )
        self._thread(
            self.bus.consume,
            "kafka-telemetry",
            [topics.CP_TELEMETRY],
            "evc-central-telemetry",
            self._on_telemetry,
            self.stop_event,
        )
        self._thread(self._status_loop, "status-loop")

        app = create_app(
            self.central,
            self.hub,
            operator_keys=[k.get_secret_value() for k in self.settings.operator_keys],
            weather_key=self.settings.weather_key.get_secret_value()
            if self.settings.weather_key
            else None,
            health=self.health,
            cors_origins=self.settings.cors_origins,
        )
        https = self.tls.server_enabled and self.settings.http_tls
        log.info(
            "API y panel en %s://%s:%s",
            "https" if https else "http",
            self.settings.http_host,
            self.settings.http_port,
        )
        try:
            uvicorn.run(
                app,
                host=self.settings.http_host,
                port=self.settings.http_port,
                log_level="warning",
                ssl_certfile=str(self.tls.cert) if https else None,
                ssl_keyfile=str(self.tls.key) if https else None,
            )
        finally:
            self.stop_event.set()
            self.monitor_server.stop()
            self.bus.close()
