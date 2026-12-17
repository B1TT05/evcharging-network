from __future__ import annotations

from pathlib import Path

import pytest

from evcharging.common import topics
from evcharging.common.bus import InMemoryBus
from evcharging.common.protocol import Message
from evcharging.cp.engine import Engine, SessionJournal
from evcharging.security.crypto import DecryptionError, decrypt_json, generate_key

KEY = generate_key()


def make(tmp_path: Path, bus: InMemoryBus | None = None, flush_ok: bool = True) -> Engine:
    engine = Engine(
        "CP_01",
        bus or InMemoryBus(),
        SessionJournal(tmp_path, "CP_01"),
        power_kw=36.0,
        time_acceleration=100.0,
        flush=lambda: flush_ok,
    )
    engine.sent: list[str] = []  # type: ignore[misc]
    engine.send_to_monitor = lambda m: engine.sent.append(m.encode()) or True  # type: ignore[attr-defined,func-returns-value]
    return engine


def telemetry(bus: InMemoryBus, key: str = KEY) -> list[dict[str, object]]:
    return [decrypt_json(str(v["data"]), key) for v in bus.values(topics.CP_TELEMETRY)]


def test_status_transitions(tmp_path: Path) -> None:
    e = make(tmp_path)
    assert e.status == "OK"
    e.handle(Message.of("KEY", KEY, 1))
    e.handle(Message.of("START", "D1", "s1", 0.4))
    assert e.status == "RESERVED"
    assert e.plug()
    assert e.status == "CHARGING"
    e.set_fault(True)
    assert e.status == "KO"
    e.set_fault(False)
    e.handle(Message.of("STOP"))
    assert e.status == "STOPPED"
    e.handle(Message.of("RESUME"))
    assert e.status == "OK"


def test_charge_publishes_encrypted_telemetry_and_end(tmp_path: Path) -> None:
    bus = InMemoryBus()
    e = make(tmp_path, bus)
    e.handle(Message.of("KEY", KEY, 3))
    e.handle(Message.of("START", "D1", "s1", 0.4))
    e.plug()
    e.tick(1)
    e.tick(1)
    e.unplug()
    raw = bus.values(topics.CP_TELEMETRY)
    assert all("energy_kwh" not in str(v) for v in raw)
    assert raw[0]["key_version"] == 3
    msgs = telemetry(bus)
    assert [m["ended"] for m in msgs] == [False, False, True]
    assert msgs[-1]["energy_kwh"] == pytest.approx(2.0, abs=0.31)  # 36 kW * 2 s * 100 / 3600
    assert e.session is None and not e.journal.path.exists()
    with pytest.raises(DecryptionError):
        decrypt_json(str(raw[0]["data"]), generate_key())


def test_no_key_means_no_charge_and_no_plaintext(tmp_path: Path) -> None:
    bus = InMemoryBus()
    e = make(tmp_path, bus)
    e.handle(Message.of("START", "D1", "s1", 0.4))
    assert not e.plug()
    assert "NEED_KEY" in e.sent  # type: ignore[attr-defined]
    assert bus.values(topics.CP_TELEMETRY) == []


def test_stop_during_charge_ends_session_with_reason(tmp_path: Path) -> None:
    bus = InMemoryBus()
    e = make(tmp_path, bus)
    e.handle(Message.of("KEY", KEY, 1))
    e.handle(Message.of("START", "D1", "s1", 0.4))
    e.plug()
    e.tick(1)
    e.handle(Message.of("STOP"))
    last = telemetry(bus)[-1]
    assert last["ended"] and last["reason"] == "Parada ordenada por la Central"


def test_fault_while_reserved_drops_reservation(tmp_path: Path) -> None:
    e = make(tmp_path)
    e.handle(Message.of("KEY", KEY, 1))
    e.handle(Message.of("START", "D1", "s1", 0.4))
    e.set_fault(True)
    assert e.session is None


def test_cancel_and_start_rules(tmp_path: Path) -> None:
    e = make(tmp_path)
    e.handle(Message.of("KEY", KEY, 1))
    e.handle(Message.of("STOP"))
    e.handle(Message.of("START", "D1", "s1", 0.4))
    assert e.session is None  # parado: no acepta reservas
    e.handle(Message.of("RESUME"))
    e.handle(Message.of("START", "D1", "s1", 0.4))
    e.handle(Message.of("START", "D2", "s2", 0.4))
    assert e.session is not None and e.session.driver_id == "D1"
    e.handle(Message.of("CANCEL", "otra", "x"))
    assert e.session is not None
    e.handle(Message.of("CANCEL", "s1", "timeout"))
    assert e.session is None


def test_crash_recovery_sends_pending_end(tmp_path: Path) -> None:
    bus = InMemoryBus()
    e = make(tmp_path, bus)
    e.handle(Message.of("KEY", KEY, 1))
    e.handle(Message.of("START", "D1", "s1", 0.4))
    e.plug()
    e.tick(1)
    energy = e.session.energy_kwh  # type: ignore[union-attr]
    # El proceso muere aquí. Al volver:
    restarted = make(tmp_path, bus)
    assert restarted.session is not None and restarted.session.ended
    restarted.tick(1)  # sin clave todavía: no se puede notificar
    assert len(telemetry(bus)) == 1
    restarted.handle(Message.of("KEY", KEY, 1))
    last = telemetry(bus)[-1]
    assert last["ended"] and last["energy_kwh"] == round(energy, 3)
    assert last["reason"] == "Engine reiniciado durante la carga"
    assert not restarted.journal.path.exists()


def test_end_is_retried_until_kafka_confirms(tmp_path: Path) -> None:
    bus = InMemoryBus()
    e = make(tmp_path, bus, flush_ok=False)
    e.handle(Message.of("KEY", KEY, 1))
    e.handle(Message.of("START", "D1", "s1", 0.4))
    e.plug()
    e.unplug()
    assert e.session is not None and e.journal.path.exists()
    e._flush = lambda: True  # Kafka vuelve
    e.tick(1)
    assert e.session is None


def test_corrupt_and_restore_key(tmp_path: Path) -> None:
    bus = InMemoryBus()
    e = make(tmp_path, bus)
    e.handle(Message.of("KEY", KEY, 1))
    e.corrupt_key()
    assert e.key != KEY
    e.restore_key()
    assert e.key == KEY
    e.handle(Message.of("KEY_REVOKED"))
    assert e.key is None
