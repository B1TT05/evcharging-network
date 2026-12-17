from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pytest

from evcharging.central.core import Central, CentralConfig
from evcharging.central.model import CPStatus, StopReason
from evcharging.common import topics
from evcharging.common.bus import InMemoryBus
from evcharging.common.protocol import Message
from evcharging.db.store import Store
from evcharging.security.audit import AuditLogger
from evcharging.security.crypto import (
    KeyVault,
    encrypt_json,
    generate_key,
    generate_token,
    hash_token,
)
from evcharging.security.lockout import LockoutTracker


@dataclass
class FakeLink:
    peer: str = "10.0.0.5"
    sent: list[str] = field(default_factory=list)
    closed: bool = False
    reachable: bool = True

    def send(self, message: Message | str) -> bool:
        if not self.reachable or self.closed:
            return False
        self.sent.append(message.encode() if isinstance(message, Message) else message)
        return True

    def close(self) -> None:
        self.closed = True

    def kinds(self) -> list[str]:
        return [s.split("#")[0] for s in self.sent]


@dataclass
class Harness:
    central: Central
    store: Store
    vault: KeyVault
    bus: InMemoryBus
    clock: list[float]
    events: list[tuple[str, dict[str, Any]]]
    tokens: dict[str, str] = field(default_factory=dict)
    keys: dict[str, str] = field(default_factory=dict)

    def register(self, cp_id: str, location: str = "Alicante") -> str:
        token, key = generate_token(), generate_key()
        self.store.create_cp(cp_id, location, hash_token(token), self.vault.seal(key))
        self.tokens[cp_id], self.keys[cp_id] = token, key
        return token

    def connect(self, cp_id: str, status: str = "OK") -> FakeLink:
        link = FakeLink()
        result = self.central.authenticate(link, cp_id, self.tokens[cp_id], link.peer)
        assert result.ok, result.reason
        self.central.after_auth(cp_id)
        self.central.engine_status(cp_id, status)
        return link

    def telemetry(self, cp_id: str, key: str | None = None, **data: Any) -> None:
        payload = {"cp_id": cp_id, **data}
        self.central.telemetry(
            {"cp_id": cp_id, "data": encrypt_json(payload, key or self.keys[cp_id])}
        )

    def driver_events(self, driver_id: str) -> list[dict[str, Any]]:
        return self.bus.values(topics.driver_topic(driver_id))

    def last_driver_event(self, driver_id: str) -> dict[str, Any]:
        return self.driver_events(driver_id)[-1]


@pytest.fixture
def h(store: Store, vault: KeyVault, audit: AuditLogger) -> Harness:
    clock = [1000.0]
    events: list[tuple[str, dict[str, Any]]] = []
    bus = InMemoryBus()
    central = Central(
        store,
        vault,
        bus,
        audit,
        CentralConfig(price_per_kwh=0.40, heartbeat_timeout_s=10, reservation_timeout_s=60),
        lockout=LockoutTracker(max_failures=3, window_s=60, lockout_s=120, clock=lambda: clock[0]),
        events=lambda kind, payload: events.append((kind, payload)),
        clock=lambda: clock[0],
    )
    return Harness(central, store, vault, bus, clock, events)


def _charge(h: Harness, cp_id: str = "CP_01", driver: str = "D1") -> str:
    h.central.request_charge(driver, cp_id)
    event = h.last_driver_event(driver)
    assert event["type"] == "authorized", event
    return str(event["session_id"])


# --------------------------------------------------------------------- arranque
def test_load_shows_registered_cps_as_disconnected(h: Harness) -> None:
    h.register("CP_01")
    h.register("CP_02", "Madrid")
    assert h.central.load() == 2
    snapshot = {cp["cp_id"]: cp for cp in h.central.snapshot()}
    assert snapshot["CP_02"]["location"] == "Madrid"
    assert all(cp["status"] == "DISCONNECTED" for cp in snapshot.values())


def test_stop_reasons_survive_restart(h: Harness, audit: AuditLogger) -> None:
    h.register("CP_01")
    h.central.load()
    h.central.stop("CP_01")
    fresh = Central(h.store, h.vault, InMemoryBus(), audit)
    fresh.load()
    assert fresh.cps["CP_01"].stop_reasons == {StopReason.MANUAL}


# --------------------------------------------------------------------- autenticación
def test_authentication_success_and_failures(h: Harness) -> None:
    h.register("CP_01")
    link = FakeLink()
    assert not h.central.authenticate(link, "CP_99", "x", "1.1.1.1").ok
    bad = h.central.authenticate(link, "CP_01", "token-falso", "1.1.1.1")
    assert not bad.ok and bad.reason == "Token inválido"
    ok = h.central.authenticate(link, "CP_01", h.tokens["CP_01"], "1.1.1.1")
    assert ok.ok
    assert h.central.cps["CP_01"].status == CPStatus.AVAILABLE
    events = [a["event"] for a in h.store.list_audit()]
    assert "AUTH_SUCCESS" in events and events.count("AUTH_FAILED") == 2


def test_brute_force_is_blocked_then_released(h: Harness) -> None:
    h.register("CP_01")
    for _ in range(3):
        h.central.authenticate(FakeLink(), "CP_01", "mal", "6.6.6.6")
    blocked = h.central.authenticate(FakeLink(), "CP_01", h.tokens["CP_01"], "6.6.6.6")
    assert not blocked.ok and "Bloqueado" in (blocked.reason or "")
    assert any(a["event"] == "AUTH_BLOCKED" for a in h.store.list_audit())
    h.clock[0] += 121
    assert h.central.authenticate(FakeLink(), "CP_01", h.tokens["CP_01"], "6.6.6.6").ok


def test_new_connection_replaces_old_one(h: Harness) -> None:
    h.register("CP_01")
    first = h.connect("CP_01")
    second = h.connect("CP_01")
    assert first.closed and not second.closed
    h.central.disconnected("CP_01", first)  # el cierre del enlace viejo no desconecta el CP
    assert h.central.cps["CP_01"].status == CPStatus.AVAILABLE


def test_revoked_key_rejects_authentication(h: Harness) -> None:
    h.register("CP_01")
    h.store.revoke_key("CP_01")
    result = h.central.authenticate(FakeLink(), "CP_01", h.tokens["CP_01"], "1.1.1.1")
    assert not result.ok and "revocada" in (result.reason or "")


# --------------------------------------------------------------------- recarga completa
def test_full_charge_produces_ticket(h: Harness) -> None:
    h.register("CP_01")
    link = h.connect("CP_01")
    session_id = _charge(h)
    assert link.sent[-1] == f"START#D1#{session_id}#0.4"
    assert h.central.cps["CP_01"].status == CPStatus.RESERVED

    h.central.engine_status("CP_01", "OK")  # el Engine aún no ha procesado la reserva
    assert h.central.cps["CP_01"].status == CPStatus.RESERVED

    h.telemetry("CP_01", session_id=session_id, driver_id="D1", energy_kwh=1.0)
    h.telemetry("CP_01", session_id=session_id, driver_id="D1", energy_kwh=2.5)
    cp = h.central.cps["CP_01"]
    assert cp.status == CPStatus.CHARGING and cp.energy_kwh == 2.5 and cp.amount_eur == 1.0
    progress = [e for e in h.driver_events("D1") if e["type"] == "progress"]
    assert [p["energy_kwh"] for p in progress] == [1.0, 2.5]

    h.telemetry("CP_01", session_id=session_id, driver_id="D1", energy_kwh=10.004, ended=True)
    ticket = h.last_driver_event("D1")
    assert ticket["type"] == "ticket"
    assert ticket["energy_kwh"] == 10.004 and ticket["amount_eur"] == 4.0
    assert ticket["status"] == "COMPLETED"
    assert h.central.cps["CP_01"].status == CPStatus.AVAILABLE
    assert h.central.cps["CP_01"].session_id is None
    assert h.store.kpis()["revenue_eur"] == 4.0
    assert any(kind == "ticket" for kind, _ in h.events)


def test_duplicate_end_message_produces_single_ticket(h: Harness) -> None:
    h.register("CP_01")
    h.connect("CP_01")
    sid = _charge(h)
    for _ in range(3):
        h.telemetry("CP_01", session_id=sid, driver_id="D1", energy_kwh=3, ended=True)
    assert sum(e["type"] == "ticket" for e in h.driver_events("D1")) == 1


def test_progress_never_decreases_energy(h: Harness) -> None:
    h.register("CP_01")
    h.connect("CP_01")
    sid = _charge(h)
    h.telemetry("CP_01", session_id=sid, energy_kwh=5)
    h.telemetry("CP_01", session_id=sid, energy_kwh=3)  # reordenado / repetido
    assert h.store.get_session(sid).energy_kwh == 5  # type: ignore[union-attr]


def test_interrupted_charge_ticket_has_reason(h: Harness) -> None:
    h.register("CP_01")
    h.connect("CP_01")
    sid = _charge(h)
    h.telemetry(
        "CP_01", session_id=sid, energy_kwh=1.2, ended=True, reason="Avería del punto de recarga"
    )
    ticket = h.last_driver_event("D1")
    assert ticket["status"] == "INTERRUPTED"
    assert ticket["end_reason"] == "Avería del punto de recarga"


@pytest.mark.parametrize(
    ("setup", "reason"),
    [
        (lambda h: None, "desconocido"),
        (lambda h: h.register("CP_01"), "desconectado"),
        (lambda h: (h.register("CP_01"), h.connect("CP_01"), h.central.stop("CP_01")), "parado"),
        (lambda h: (h.register("CP_01"), h.connect("CP_01", "KO")), "no disponible"),
        (
            lambda h: (
                h.register("CP_01"),
                h.connect("CP_01"),
                h.central.weather_report("CP_01", "Teruel", -3, True),
            ),
            "meteorológica",
        ),
        (
            lambda h: (
                h.register("CP_01"),
                h.connect("CP_01"),
                h.central.request_charge("D9", "CP_01"),
            ),
            "ocupado",
        ),
    ],
)
def test_requests_are_denied_with_reason(h: Harness, setup: Any, reason: str) -> None:
    setup(h)
    h.central.request_charge("D1", "CP_01")
    event = h.last_driver_event("D1")
    assert event["type"] == "denied"
    assert reason in event["reason"].lower()


def test_invalid_driver_id_is_ignored(h: Harness) -> None:
    h.central.request_charge("../../etc", "CP_01")
    assert not h.bus.messages


def test_unreachable_cp_cancels_session(h: Harness) -> None:
    h.register("CP_01")
    link = h.connect("CP_01")
    link.reachable = False
    h.central.request_charge("D1", "CP_01")
    assert h.last_driver_event("D1")["type"] == "denied"
    assert h.store.list_sessions()[0].status == "CANCELLED"
    assert h.central.cps["CP_01"].session_id is None


def test_reservation_expires_if_vehicle_never_plugs(h: Harness) -> None:
    h.register("CP_01")
    link = h.connect("CP_01")
    sid = _charge(h)
    h.clock[0] += 30
    for _ in range(4):  # latidos para que no caduque la conexión
        h.central.heartbeat("CP_01")
        h.clock[0] += 9
    h.central.heartbeat("CP_01")
    h.central.tick()
    assert h.last_driver_event("D1")["type"] == "cancelled"
    assert link.sent[-1].startswith(f"CANCEL#{sid}")
    assert h.central.cps["CP_01"].status == CPStatus.AVAILABLE


# --------------------------------------------------------------------- latidos y averías
def test_missing_heartbeat_marks_disconnected(h: Harness) -> None:
    h.register("CP_01")
    link = h.connect("CP_01")
    h.clock[0] += 11
    h.central.tick()
    assert h.central.cps["CP_01"].status == CPStatus.DISCONNECTED
    assert link.closed


def test_fault_during_charge_notifies_driver(h: Harness) -> None:
    h.register("CP_01")
    h.connect("CP_01")
    sid = _charge(h)
    h.telemetry("CP_01", session_id=sid, energy_kwh=1)
    h.central.engine_status("CP_01", "KO")
    assert h.central.cps["CP_01"].status == CPStatus.FAULTED
    assert h.last_driver_event("D1")["type"] == "incident"
    h.central.engine_status("CP_01", "KO")
    assert sum(e["type"] == "incident" for e in h.driver_events("D1")) == 1


def test_unknown_engine_status_is_rejected(h: Harness) -> None:
    h.register("CP_01")
    h.connect("CP_01")
    assert not h.central.engine_status("CP_01", "BAILANDO")


# --------------------------------------------------------------------- cifrado
def test_wrong_key_flags_crypto_error_once_and_recovers(h: Harness) -> None:
    h.register("CP_01")
    link = h.connect("CP_01")
    sid = _charge(h)
    wrong = generate_key()
    h.telemetry("CP_01", key=wrong, session_id=sid, energy_kwh=1)
    h.telemetry("CP_01", key=wrong, session_id=sid, energy_kwh=2)
    assert h.central.cps["CP_01"].crypto_error
    assert link.kinds().count("CRYPTO_ERROR") == 1
    assert [a["event"] for a in h.store.list_audit(event="ENCRYPTION_ERROR")] == [
        "ENCRYPTION_ERROR"
    ]
    h.central.request_charge("D2", "CP_01")
    assert h.last_driver_event("D2")["type"] == "denied"
    h.telemetry("CP_01", session_id=sid, energy_kwh=3)
    assert not h.central.cps["CP_01"].crypto_error
    assert link.sent[-1] == "CRYPTO_OK"


def test_unencrypted_or_spoofed_telemetry_is_rejected(h: Harness) -> None:
    h.register("CP_01")
    h.register("CP_02")
    h.connect("CP_01")
    h.connect("CP_02")
    sid = _charge(h)
    h.central.telemetry({"cp_id": "CP_01", "energy_kwh": 99})
    # CP_02 intenta hablar en nombre de CP_01 con su propia clave
    payload = {"cp_id": "CP_01", "session_id": sid, "energy_kwh": 99}
    h.central.telemetry({"cp_id": "CP_01", "data": encrypt_json(payload, h.keys["CP_02"])})
    assert h.store.get_session(sid).energy_kwh == 0  # type: ignore[union-attr]


def test_revocation_stops_cp_until_new_key(h: Harness) -> None:
    h.register("CP_01")
    link = h.connect("CP_01")
    assert h.central.revoke_key("CP_01", "admin-ip")
    cp = h.central.cps["CP_01"]
    assert StopReason.KEY_REVOKED in cp.stop_reasons and cp.status == CPStatus.STOPPED
    assert "KEY_REVOKED" in link.kinds()
    assert not h.central.authenticate(link, "CP_01", h.tokens["CP_01"], "1.1.1.1").ok
    # El Registry emite una clave nueva cuando el CP se re-autentica allí
    new_key = generate_key()
    h.store.issue_key("CP_01", h.vault.seal(new_key))
    h.keys["CP_01"] = new_key
    assert h.central.authenticate(link, "CP_01", h.tokens["CP_01"], "1.1.1.1").ok
    assert not cp.stop_reasons and cp.status == CPStatus.AVAILABLE
    assert not h.central.revoke_key("CP_99")


# --------------------------------------------------------------------- operador y clima
def test_manual_stop_and_resume(h: Harness) -> None:
    h.register("CP_01")
    link = h.connect("CP_01")
    h.central.stop("CP_01")
    h.central.engine_status("CP_01", "OK")  # la parada de la Central manda
    assert h.central.cps["CP_01"].status == CPStatus.STOPPED
    assert h.central.resume("CP_01")
    assert h.central.cps["CP_01"].status == CPStatus.AVAILABLE
    assert "STOP" in link.kinds() and link.kinds()[-1] == "RESUME"


def test_manual_resume_does_not_cancel_weather_stop(h: Harness) -> None:
    h.register("CP_01")
    h.connect("CP_01")
    h.central.weather_report("CP_01", "Teruel", -5, True)
    h.central.stop("CP_01")
    assert not h.central.resume("CP_01")
    assert h.central.cps["CP_01"].stop_reasons == {StopReason.WEATHER}
    h.central.weather_report("CP_01", "Teruel", 4, False)
    assert h.central.cps["CP_01"].status == CPStatus.AVAILABLE


def test_weather_alert_during_charge_waits_until_finished(h: Harness) -> None:
    h.register("CP_01")
    h.connect("CP_01")
    sid = _charge(h)
    h.telemetry("CP_01", session_id=sid, energy_kwh=1)
    h.central.weather_report("CP_01", "Teruel", -2, True)
    cp = h.central.cps["CP_01"]
    assert cp.pending_weather_stop and cp.status == CPStatus.CHARGING
    h.telemetry("CP_01", session_id=sid, energy_kwh=2, ended=True)
    assert cp.status == CPStatus.STOPPED and cp.stop_reasons == {StopReason.WEATHER}


def test_stop_all_and_resume_all(h: Harness) -> None:
    for cp in ("CP_01", "CP_02"):
        h.register(cp)
        h.connect(cp)
    assert h.central.stop_all() == 2
    assert {c["status"] for c in h.central.snapshot()} == {"STOPPED"}
    assert h.central.resume_all() == 2


def test_sync_registry_adds_moves_and_removes(h: Harness) -> None:
    h.register("CP_01")
    h.central.load()
    h.register("CP_02")
    h.store.set_location("CP_01", "Elche")
    h.central.sync_registry()
    assert set(h.central.cps) == {"CP_01", "CP_02"}
    assert h.central.cps["CP_01"].location == "Elche"
    h.store.delete_cp("CP_02")
    h.central.sync_registry()
    assert set(h.central.cps) == {"CP_01"}


def test_public_status_hides_private_fields(h: Harness) -> None:
    h.register("CP_01")
    h.connect("CP_01")
    _charge(h)
    cp = h.central.public_status()["cps"][0]
    assert "driver_id" not in cp and "ip" not in cp and not cp["available"]
