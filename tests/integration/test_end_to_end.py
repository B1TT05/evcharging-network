"""Integración con Kafka (KRaft) y PostgreSQL reales en contenedores."""

from __future__ import annotations

import threading
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import create_engine, text

from evcharging.common import topics
from evcharging.common.bus import KafkaBus
from evcharging.driver.client import DriverClient
from tests.system import System, wait_until

pytestmark = pytest.mark.integration


@pytest.fixture
def system(tmp_path: Path, kafka_bootstrap: str, postgres_url: str) -> Iterator[System]:
    # Base de datos y prefijo de grupos propios por prueba
    schema = f"t{uuid.uuid4().hex[:8]}"
    admin = create_engine(postgres_url, isolation_level="AUTOCOMMIT")
    with admin.connect() as conn:
        conn.execute(text(f"CREATE DATABASE {schema}"))
    admin.dispose()
    db_url = postgres_url.rsplit("/", 1)[0] + f"/{schema}"

    bus = KafkaBus({"bootstrap.servers": kafka_bootstrap}, client_id="central-test")
    sys = System(tmp_path, db_url, bus, flush=lambda: bus.flush(5) == 0)
    bus.ensure_topics([topics.DRIVER_REQUESTS, topics.CP_TELEMETRY, topics.CP_STATUS])
    stop = threading.Event()
    # Los consumidores leen desde el principio (en un Kafka recién arrancado el
    # primer reparto de particiones puede tardar más que la primera petición) y
    # descartan lo publicado por pruebas anteriores, como hace la Central.
    started = time.time() - 1

    def fresh(
        handler: Callable[[dict[str, Any]], None],
    ) -> Callable[[str, str | None, dict[str, Any]], None]:
        def wrapped(_t: str, _k: str | None, v: dict[str, Any]) -> None:
            if float(v.get("ts", 0)) >= started:
                handler(v)

        return wrapped

    def on_request(v: dict[str, Any]) -> None:
        bus.ensure_topics([topics.driver_topic(v["driver_id"])])
        sys.central.request_charge(v["driver_id"], v["cp_id"])

    threads = [
        threading.Thread(
            target=bus.consume, args=([topic], group, fresh(handler), stop, "earliest"), daemon=True
        )
        for topic, group, handler in (
            (topics.DRIVER_REQUESTS, f"{schema}-req", on_request),
            (topics.CP_TELEMETRY, f"{schema}-tel", sys.central.telemetry),
        )
    ]
    for thread in threads:
        thread.start()

    def publish_status() -> None:
        while not stop.is_set():
            bus.publish(topics.CP_STATUS, sys.central.public_status())
            stop.wait(0.5)

    threading.Thread(target=publish_status, daemon=True).start()
    sys.kafka_stop = stop  # type: ignore[attr-defined]
    yield sys
    stop.set()
    sys.close()
    for thread in threads:
        thread.join(10)
    bus.close()


def driver(kafka_bootstrap: str, driver_id: str) -> DriverClient:
    bus = KafkaBus({"bootstrap.servers": kafka_bootstrap}, client_id=driver_id)
    client = DriverClient(driver_id, bus)
    client.start()
    wait_until(lambda: client.central_alive, 30, "estado de la red en el conductor")
    return client


def test_driver_gets_ticket_over_kafka(system: System, kafka_bootstrap: str) -> None:
    cp = system.add_cp("CP_01", "Valencia")
    system.wait_status("CP_01", "AVAILABLE")
    d1 = driver(kafka_bootstrap, f"D{uuid.uuid4().hex[:6]}")
    wait_until(lambda: any(c["cp_id"] == "CP_01" for c in d1.available()), 15, "CP disponible")

    mark = d1.event_count()
    d1.request("CP_01")
    wait_until(lambda: cp.engine.status == "RESERVED", 30, "reserva")
    cp.engine.plug()
    wait_until(lambda: any(e["type"] == "progress" for e in d1._events), 30, "progreso")
    cp.engine.unplug()
    outcome = d1.wait_final("CP_01", 30, mark)
    assert outcome is not None
    assert outcome["type"] == "ticket"
    assert outcome["energy_kwh"] > 0
    session = system.store.list_sessions(driver_id=d1.driver_id)[0]
    assert session.status == "COMPLETED"
    assert float(session.amount_eur) == outcome["amount_eur"]
    d1.close()
    d1.bus.close()


def test_driver_file_mode_and_denials(system: System, kafka_bootstrap: str) -> None:
    cp = system.add_cp("CP_01")
    system.wait_status("CP_01", "AVAILABLE")
    d1 = driver(kafka_bootstrap, f"D{uuid.uuid4().hex[:6]}")

    def auto_plug() -> None:
        while not d1.stop_event.is_set():
            if cp.engine.status == "RESERVED" and cp.engine.plug():
                d1.stop_event.wait(1.5)
                cp.engine.unplug()
            d1.stop_event.wait(0.2)

    threading.Thread(target=auto_plug, daemon=True).start()
    results = d1.run_services(["CP_01", "CP_99", "CP_01"], 30, 0.5, lambda _m: None)
    assert [r["type"] if r else None for r in results] == ["ticket", "denied", "ticket"]
    assert len(d1.tickets) == 2
    d1.close()
    d1.bus.close()


def test_engine_crash_mid_charge_is_billed_after_restart(
    system: System, kafka_bootstrap: str
) -> None:
    from evcharging.cp.engine import Engine, SessionJournal

    cp = system.add_cp("CP_01")
    system.wait_status("CP_01", "AVAILABLE")
    d1 = driver(kafka_bootstrap, f"D{uuid.uuid4().hex[:6]}")
    mark = d1.event_count()
    d1.request("CP_01")
    wait_until(lambda: cp.engine.status == "RESERVED", 30)
    cp.engine.plug()
    wait_until(lambda: cp.engine.session and cp.engine.session.energy_kwh > 0.5, 30)
    # El Engine "muere": su hilo de carga sigue, pero simulamos un proceso nuevo
    cp.engine_server.stop_event.set()
    system.wait_status("CP_01", "FAULTED", 20)
    restarted = Engine(
        "CP_01", system.bus, SessionJournal(system.base / "state", "CP_01"), flush=system.flush
    )
    assert restarted.session is not None
    assert restarted.session.ended
    restarted.handle(
        __import__("evcharging.common.protocol", fromlist=["Message"]).Message.of(
            "KEY", cp.engine.key, cp.engine.key_version
        )
    )
    outcome = d1.wait_final("CP_01", 30, mark)
    assert outcome is not None
    assert outcome["type"] == "ticket"
    assert outcome["status"] == "INTERRUPTED"
    assert outcome["energy_kwh"] > 0.5
    d1.close()
    d1.bus.close()
