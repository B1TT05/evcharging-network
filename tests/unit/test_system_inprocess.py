"""Sistema completo en un proceso (TLS real, sockets reales, bus en memoria)."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from evcharging.common import topics
from evcharging.common.bus import InMemoryBus
from tests.system import System, wait_until


@pytest.fixture
def system(tmp_path: Path) -> Iterator[System]:
    bus = InMemoryBus()
    sys = System(tmp_path, f"sqlite:///{tmp_path / 'sys.db'}", bus)
    bus.subscribe(topics.CP_TELEMETRY, lambda _t, _k, v: sys.central.telemetry(v))
    bus.subscribe(
        topics.DRIVER_REQUESTS,
        lambda _t, _k, v: sys.central.request_charge(v["driver_id"], v["cp_id"]),
    )
    yield sys
    sys.close()


def request(system: System, driver: str, cp_id: str) -> None:
    system.bus.publish(
        topics.DRIVER_REQUESTS, {"type": "request_charge", "driver_id": driver, "cp_id": cp_id}
    )


def events(system: System, driver: str) -> list[dict[str, Any]]:
    assert isinstance(system.bus, InMemoryBus)
    return system.bus.values(topics.driver_topic(driver))


def test_register_authenticate_charge_and_ticket(system: System) -> None:
    cp = system.add_cp("CP_01", "Elche")
    system.wait_status("CP_01", "AVAILABLE")
    assert system.store.get_cp("CP_01").location == "Elche"  # type: ignore[union-attr]
    assert cp.monitor.credentials.path.stat().st_mode & 0o077 == 0

    request(system, "D1", "CP_01")
    wait_until(lambda: cp.engine.status == "RESERVED", what="reserva en el Engine")
    cp.engine.plug()
    system.wait_status("CP_01", "CHARGING")
    wait_until(lambda: any(e["type"] == "progress" for e in events(system, "D1")))
    cp.engine.unplug()
    ticket = wait_until(
        lambda: next((e for e in events(system, "D1") if e["type"] == "ticket"), None),
        what="ticket",
    )
    assert ticket["energy_kwh"] > 0 and ticket["status"] == "COMPLETED"
    assert ticket["amount_eur"] == pytest.approx(ticket["energy_kwh"] * 0.5, abs=0.01)
    system.wait_status("CP_01", "AVAILABLE")


def test_engine_crash_reports_fault_and_recovery(system: System) -> None:
    cp = system.add_cp("CP_01")
    system.wait_status("CP_01", "AVAILABLE")
    cp.engine.set_fault(True)
    system.wait_status("CP_01", "FAULTED")
    cp.engine.set_fault(False)
    system.wait_status("CP_01", "AVAILABLE")


def test_revocation_rekeys_automatically(system: System) -> None:
    cp = system.add_cp("CP_01")
    system.wait_status("CP_01", "AVAILABLE")
    first = cp.engine.key
    assert system.central.revoke_key("CP_01")
    wait_until(lambda: cp.engine.key not in (None, first), what="clave nueva en el Engine")
    system.wait_status("CP_01", "AVAILABLE")
    assert cp.engine.key_version == 2
    events_ = [a["event"] for a in system.store.list_audit(cp_id="CP_01")]
    assert "KEY_REVOKED" in events_ and "KEY_ISSUED" in events_


def test_wrong_key_is_detected_and_recovered(system: System) -> None:
    cp = system.add_cp("CP_01")
    system.wait_status("CP_01", "AVAILABLE")
    request(system, "D1", "CP_01")
    wait_until(lambda: cp.engine.status == "RESERVED")
    cp.engine.plug()
    cp.engine.corrupt_key()
    wait_until(lambda: system.central.cps["CP_01"].crypto_error, what="error de cifrado")
    wait_until(lambda: any("no entiende" in n for n in cp.engine.notices), what="aviso al Engine")
    cp.engine.restore_key()
    wait_until(lambda: not system.central.cps["CP_01"].crypto_error, what="recuperación")
    cp.engine.unplug()


def test_operator_stop_reaches_engine(system: System) -> None:
    cp = system.add_cp("CP_01")
    system.wait_status("CP_01", "AVAILABLE")
    system.central.stop("CP_01")
    wait_until(lambda: cp.engine.status == "STOPPED", what="Engine parado")
    system.central.resume("CP_01")
    wait_until(lambda: cp.engine.status == "OK", what="Engine reanudado")
    system.wait_status("CP_01", "AVAILABLE")


def test_monitor_loss_marks_disconnected(system: System) -> None:
    cp = system.add_cp("CP_01")
    system.wait_status("CP_01", "AVAILABLE")
    cp.monitor.stop_event.set()
    system.wait_status("CP_01", "DISCONNECTED", timeout=15)
