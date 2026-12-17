"""Despliegue completo dentro del proceso de pruebas: Registry (HTTPS), Central
(socket TLS), Engine y Monitor reales. El bus y la BD se inyectan: en memoria +
SQLite para las pruebas rápidas, Kafka + PostgreSQL para las de integración."""

from __future__ import annotations

import socket
import threading
import time
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import uvicorn

from evcharging.central.core import Central, CentralConfig
from evcharging.central.monitor_server import MonitorServer
from evcharging.common.bus import Publisher
from evcharging.cp.engine import Engine, EngineServer, SessionJournal
from evcharging.cp.monitor import Monitor, MonitorConfig
from evcharging.cp.registry_client import CredentialStore, RegistryClient
from evcharging.db.engine import make_engine, upgrade
from evcharging.db.store import Store
from evcharging.registry.api import create_app as registry_app
from evcharging.security import pki
from evcharging.security.audit import AuditLogger
from evcharging.security.crypto import KeyVault, generate_key
from evcharging.security.tls import client_context, server_context

ENROLLMENT = "clave-de-alta"


def free_port() -> int:
    with closing(socket.socket()) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_until(condition: Callable[[], Any], timeout: float = 20.0, what: str = "") -> Any:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = condition()
        if value:
            return value
        time.sleep(0.05)
    raise AssertionError(f"Tiempo agotado esperando: {what}")


@dataclass
class ChargingPointProcess:
    cp_id: str
    engine: Engine
    engine_server: EngineServer
    monitor: Monitor

    def stop(self) -> None:
        self.monitor.stop_event.set()
        self.engine_server.stop_event.set()


@dataclass
class System:
    base: Path
    db_url: str
    bus: Publisher
    flush: Callable[[], bool] = lambda: True
    cps: dict[str, ChargingPointProcess] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.certs = self.base / "certs"
        pki.create_ca(self.certs)
        pki.issue(self.certs, "server", ["localhost", "127.0.0.1"])
        upgrade(self.db_url)
        self.store = Store(make_engine(self.db_url))
        self.vault = KeyVault(generate_key())
        self.central = Central(
            self.store,
            self.vault,
            self.bus,
            AuditLogger("central", None, sink=self.store.add_audit),
            CentralConfig(price_per_kwh=0.5, heartbeat_timeout_s=6, reservation_timeout_s=60),
        )
        self.central.load()
        tls = server_context(self.certs / "server.pem", self.certs / "server-key.pem")
        self.monitor_server = MonitorServer(self.central, "127.0.0.1", 0, tls)
        threading.Thread(target=self.monitor_server.serve_forever, daemon=True).start()
        self.monitor_server.ready.wait(5)
        self._start_registry()
        self._stop = threading.Event()
        threading.Thread(target=self._ticker, daemon=True).start()

    def _start_registry(self) -> None:
        port = free_port()
        app = registry_app(
            self.store,
            self.vault,
            AuditLogger("registry", None, sink=self.store.add_audit),
            [ENROLLMENT],
            ["operador"],
        )
        config = uvicorn.Config(
            app,
            host="127.0.0.1",
            port=port,
            log_level="warning",
            ssl_certfile=str(self.certs / "server.pem"),
            ssl_keyfile=str(self.certs / "server-key.pem"),
        )
        self.registry_server = uvicorn.Server(config)
        threading.Thread(target=self.registry_server.run, daemon=True).start()
        wait_until(lambda: self.registry_server.started, 10, "Registry")
        self.registry_url = f"https://localhost:{port}"

    def _ticker(self) -> None:
        while not self._stop.is_set():
            self.central.tick()
            self.central.sync_registry()
            self._stop.wait(0.5)

    def add_cp(self, cp_id: str, location: str = "Alicante") -> ChargingPointProcess:
        engine = Engine(
            cp_id,
            self.bus,
            SessionJournal(self.base / "state", cp_id),
            power_kw=36,
            time_acceleration=60,
            flush=self.flush,
        )
        server = EngineServer(engine, "127.0.0.1", 0)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        server.ready.wait(5)

        def charging() -> None:
            while not server.stop_event.is_set():
                engine.tick(0.25)
                server.stop_event.wait(0.25)

        threading.Thread(target=charging, daemon=True).start()
        monitor = Monitor(
            MonitorConfig(
                cp_id=cp_id,
                location=location,
                engine_host="127.0.0.1",
                engine_port=server.bound_port,
                central_host="localhost",
                central_port=self.monitor_server.bound_port,
                enrollment_key=ENROLLMENT,
                heartbeat_interval_s=0.5,
            ),
            RegistryClient(self.registry_url, self.certs / "ca.pem"),
            CredentialStore(self.base / "state", cp_id),
            client_context(self.certs / "ca.pem"),
        )
        threading.Thread(target=monitor.run, daemon=True).start()
        process = ChargingPointProcess(cp_id, engine, server, monitor)
        self.cps[cp_id] = process
        return process

    def status(self, cp_id: str) -> str | None:
        info = self.central.get(cp_id)
        return info["status"] if info else None

    def wait_status(self, cp_id: str, status: str, timeout: float = 20) -> None:
        wait_until(lambda: self.status(cp_id) == status, timeout, f"{cp_id} en {status}")

    def close(self) -> None:
        self._stop.set()
        for cp in self.cps.values():
            cp.stop()
        self.monitor_server.stop()
        self.registry_server.should_exit = True
