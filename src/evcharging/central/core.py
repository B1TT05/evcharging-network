"""Lógica de negocio de la Central, independiente de sockets, Kafka y HTTP.

Recibe eventos (autenticación de un Monitor, estado del Engine, telemetría,
peticiones de conductores, órdenes del operador, avisos de clima) y produce
efectos a través de puertos inyectados: enlaces con Monitores, bus de mensajes,
almacenamiento, auditoría y eventos para el panel. Así se puede probar entera
sin infraestructura.
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Protocol

from evcharging.central.model import ENGINE_STATUS, CPRuntime, CPStatus, StopReason, valid_id
from evcharging.common import topics
from evcharging.common.bus import Publisher
from evcharging.common.protocol import Kind, Message
from evcharging.db.store import SessionRecord, Store
from evcharging.security.audit import AuditEvent, AuditLogger
from evcharging.security.crypto import DecryptionError, KeyVault, decrypt_json, verify_token
from evcharging.security.lockout import LockoutTracker

log = logging.getLogger(__name__)


class MonitorLink(Protocol):
    """Conexión con el Monitor de un CP."""

    peer: str

    def send(self, message: Message | str) -> bool: ...

    def close(self) -> None: ...


EventSink = Callable[[str, dict[str, Any]], None]


@dataclass(frozen=True)
class AuthResult:
    ok: bool
    reason: str | None = None


@dataclass
class CentralConfig:
    price_per_kwh: float = 0.35
    heartbeat_timeout_s: float = 10.0
    reservation_timeout_s: float = 90.0


class Central:
    def __init__(
        self,
        store: Store,
        vault: KeyVault,
        bus: Publisher,
        audit: AuditLogger,
        config: CentralConfig | None = None,
        lockout: LockoutTracker | None = None,
        events: EventSink | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.store = store
        self.vault = vault
        self.bus = bus
        self.audit = audit
        self.config = config or CentralConfig()
        self.lockout = lockout or LockoutTracker()
        self._events = events
        self._clock = clock
        self._lock = threading.RLock()
        self.cps: dict[str, CPRuntime] = {}
        self.links: dict[str, MonitorLink] = {}
        self.drivers: dict[str, dict[str, Any]] = {}
        self.logs: deque[dict[str, Any]] = deque(maxlen=200)
        self.weather: dict[str, Any] = {"ok": None, "message": "Sin datos del servicio de clima"}
        self._keys: dict[str, str] = {}

    # ------------------------------------------------------------------ utilidades
    def _emit(self, kind: str, payload: dict[str, Any]) -> None:
        if self._events is not None:
            try:
                self._events(kind, payload)
            except Exception:
                log.exception("Error notificando evento %s", kind)

    def _log(self, level: str, message: str, cp_id: str | None = None) -> None:
        entry = {"ts": time.time(), "level": level, "message": message, "cp_id": cp_id}
        self.logs.append(entry)
        getattr(log, "warning" if level == "warning" else "error" if level == "error" else "info")(
            message
        )
        self._emit("log", entry)

    def _changed(self, cp: CPRuntime) -> None:
        self._emit("cp", cp.to_dict())

    def _driver(self, driver_id: str, state: str, cp_id: str | None, message: str = "") -> None:
        info = {
            "driver_id": driver_id,
            "state": state,
            "cp_id": cp_id,
            "message": message,
            "ts": time.time(),
        }
        self.drivers[driver_id] = info
        self._emit("driver", info)

    def _to_driver(self, driver_id: str, payload: dict[str, Any]) -> None:
        payload = {"ts": time.time(), **payload}
        self.bus.publish(topics.driver_topic(driver_id), payload, key=driver_id)

    def _send(self, cp_id: str, message: Message) -> bool:
        link = self.links.get(cp_id)
        return bool(link and link.send(message))

    def _persist(self, cp: CPRuntime, seen: bool = False) -> None:
        try:
            self.store.save_runtime(
                cp.cp_id, cp.status.value, [r.value for r in cp.stop_reasons], seen=seen
            )
        except Exception:
            log.exception("No se pudo guardar el estado de %s", cp.cp_id)

    def _set_status(self, cp: CPRuntime, status: CPStatus) -> None:
        if cp.stop_reasons and status == CPStatus.AVAILABLE:
            status = CPStatus.STOPPED
        if cp.status == status:
            return
        previous = cp.status
        cp.status = status
        self.audit.record(
            AuditEvent.CP_STATUS_CHANGED,
            cp_id=cp.cp_id,
            previous=previous.value,
            current=status.value,
        )
        level = "error" if status == CPStatus.FAULTED else "info"
        self._log(level, f"{cp.cp_id}: {previous.value} -> {status.value}", cp.cp_id)
        self._persist(cp)

    def _clear_session(self, cp: CPRuntime) -> None:
        cp.session_id = None
        cp.driver_id = None
        cp.reserved_at = None
        cp.energy_kwh = 0.0
        cp.amount_eur = 0.0

    # ------------------------------------------------------------------ arranque
    def load(self) -> int:
        """Carga los CPs registrados (todos como DESCONECTADO) y las sesiones abiertas."""
        records = self.store.list_cps()
        with self._lock:
            for rec in records:
                cp = CPRuntime(
                    cp_id=rec.id,
                    location=rec.location,
                    price_per_kwh=float(rec.price_per_kwh or self.config.price_per_kwh),
                    stop_reasons={StopReason(r) for r in rec.stop_reasons if r in StopReason},
                )
                self.cps[rec.id] = cp
            for session in self.store.open_sessions():
                runtime = self.cps.get(session.cp_id)
                if runtime is not None:
                    runtime.session_id = session.id
                    runtime.driver_id = session.driver_id
                    runtime.energy_kwh = float(session.energy_kwh)
                    runtime.amount_eur = float(session.amount_eur)
                    runtime.reserved_at = self._clock()
        self._log("info", f"Central iniciada con {len(records)} puntos de recarga registrados")
        return len(records)

    def _ensure_cp(self, cp_id: str) -> CPRuntime | None:
        """Devuelve el CP, cargándolo de BD si se registró después de arrancar."""
        cp = self.cps.get(cp_id)
        if cp is not None:
            return cp
        rec = self.store.get_cp(cp_id)
        if rec is None:
            return None
        cp = CPRuntime(
            cp_id=rec.id,
            location=rec.location,
            price_per_kwh=float(rec.price_per_kwh or self.config.price_per_kwh),
            stop_reasons={StopReason(r) for r in rec.stop_reasons if r in StopReason},
        )
        self.cps[cp_id] = cp
        return cp

    # ------------------------------------------------------------------ monitores
    def authenticate(self, link: MonitorLink, cp_id: str, token: str, ip: str) -> AuthResult:
        for key in (f"cp:{cp_id}", f"ip:{ip}"):
            remaining = self.lockout.blocked_for(key)
            if remaining:
                self.audit.record(
                    AuditEvent.AUTH_BLOCKED, ip=ip, cp_id=cp_id, remaining_s=round(remaining)
                )
                return AuthResult(False, f"Bloqueado temporalmente ({int(remaining)} s)")

        reason: str | None = None
        rec = self.store.get_cp(cp_id) if valid_id(cp_id) else None
        if rec is None:
            reason = "CP no registrado"
        elif not verify_token(token, rec.token_hash):
            reason = "Token inválido"
        elif not rec.sealed_key:
            reason = "Clave revocada: el CP debe re-autenticarse en el Registry"
        if reason or rec is None:
            self.audit.record(AuditEvent.AUTH_FAILED, ip=ip, cp_id=cp_id, reason=reason)
            self._log("warning", f"Autenticación rechazada de {cp_id} desde {ip}: {reason}", cp_id)
            for key in (f"cp:{cp_id}", f"ip:{ip}"):
                if self.lockout.failure(key):
                    self.audit.record(
                        AuditEvent.AUTH_BLOCKED,
                        ip=ip,
                        cp_id=cp_id,
                        lockout_s=self.lockout.lockout_s,
                        key=key,
                    )
            return AuthResult(False, reason)

        self.lockout.success(f"cp:{cp_id}")
        self.lockout.success(f"ip:{ip}")
        assert rec.sealed_key is not None
        key = self.vault.open(rec.sealed_key)
        resume_after_rekey = False
        with self._lock:
            self._keys[cp_id] = key
            cp = self._ensure_cp(cp_id)
            assert cp is not None
            cp.location = rec.location
            old = self.links.get(cp_id)
            self.links[cp_id] = link
            cp.authenticated = True
            cp.ip = ip
            cp.crypto_error = False
            cp.last_seen = self._clock()
            if StopReason.KEY_REVOKED in cp.stop_reasons:
                cp.stop_reasons.discard(StopReason.KEY_REVOKED)
                resume_after_rekey = True
            self._set_status(cp, CPStatus.STOPPED if cp.stop_reasons else CPStatus.AVAILABLE)
            self._persist(cp, seen=True)
            self._changed(cp)
        if old is not None and old is not link:
            old.close()
        self.audit.record(AuditEvent.AUTH_SUCCESS, ip=ip, cp_id=cp_id, key_version=rec.key_version)
        self._log("info", f"{cp_id} autenticado desde {ip} ({rec.location})", cp_id)
        if resume_after_rekey:
            self._log("info", f"{cp_id}: nueva clave en uso, sale de la revocación", cp_id)
        return AuthResult(True)

    def after_auth(self, cp_id: str) -> None:
        """Órdenes pendientes tras ``AUTH_OK`` (p. ej. un CP que debe seguir parado)."""
        with self._lock:
            cp = self.cps.get(cp_id)
            if cp is not None and cp.stop_reasons:
                self._send(cp_id, Message.of(Kind.STOP))
            elif cp is not None:
                self._send(cp_id, Message.of(Kind.RESUME))

    def heartbeat(self, cp_id: str) -> None:
        with self._lock:
            cp = self.cps.get(cp_id)
            if cp is not None:
                cp.last_seen = self._clock()

    def engine_status(self, cp_id: str, raw: str) -> bool:
        status = ENGINE_STATUS.get(raw.strip().upper())
        if status is None:
            return False
        with self._lock:
            cp = self.cps.get(cp_id)
            if cp is None:
                return False
            cp.last_seen = self._clock()
            previous = cp.status
            if (
                status in (CPStatus.AVAILABLE, CPStatus.STOPPED)
                and cp.session_id
                and previous == CPStatus.RESERVED
                and cp.reserved_at is not None
            ):
                # El Engine aún no ha procesado la reserva: conservamos RESERVED.
                status = CPStatus.RESERVED
            self._set_status(cp, status)
            faulted_driver = (
                cp.driver_id
                if status == CPStatus.FAULTED and previous != CPStatus.FAULTED
                else None
            )
            self._changed(cp)
        if faulted_driver:
            self._to_driver(
                faulted_driver,
                {
                    "type": "incident",
                    "cp_id": cp_id,
                    "session_id": cp.session_id,
                    "reason": f"Avería en {cp_id}: suministro interrumpido",
                },
            )
            self._driver(faulted_driver, "INTERRUPTED", cp_id, "Avería del punto de recarga")
        return True

    def disconnected(self, cp_id: str, link: MonitorLink) -> None:
        with self._lock:
            if self.links.get(cp_id) is not link:
                return
            del self.links[cp_id]
            cp = self.cps.get(cp_id)
            if cp is None:
                return
            cp.authenticated = False
            self._set_status(cp, CPStatus.DISCONNECTED)
            self._changed(cp)
        self._log("warning", f"Monitor de {cp_id} desconectado", cp_id)

    def tick(self) -> None:
        """Tareas periódicas: latidos caducados y reservas sin enchufar."""
        now = self._clock()
        expired_links: list[MonitorLink] = []
        expired_reservations: list[tuple[str, str, str]] = []
        with self._lock:
            for cp in self.cps.values():
                if cp.authenticated and now - cp.last_seen > self.config.heartbeat_timeout_s:
                    cp.authenticated = False
                    self._set_status(cp, CPStatus.DISCONNECTED)
                    self._log(
                        "warning",
                        f"{cp.cp_id} sin latido > "
                        f"{self.config.heartbeat_timeout_s:.0f} s: DESCONECTADO",
                        cp.cp_id,
                    )
                    link = self.links.pop(cp.cp_id, None)
                    if link is not None:
                        expired_links.append(link)
                    self._changed(cp)
                if (
                    cp.session_id
                    and cp.driver_id
                    and cp.reserved_at is not None
                    and cp.status != CPStatus.CHARGING
                    and cp.energy_kwh == 0
                    and now - cp.reserved_at > self.config.reservation_timeout_s
                ):
                    expired_reservations.append((cp.cp_id, cp.session_id, cp.driver_id))
        for link in expired_links:
            link.close()
        for cp_id, session_id, driver_id in expired_reservations:
            self.cancel_reservation(
                cp_id, session_id, driver_id, "El vehículo no se enchufó a tiempo"
            )

    # ------------------------------------------------------------------ conductores
    def request_charge(self, driver_id: str, cp_id: str) -> None:
        if not valid_id(driver_id):
            log.warning("Petición con driver_id inválido descartada: %r", driver_id)
            return
        reason: str | None = None
        price = self.config.price_per_kwh
        with self._lock:
            self._driver(driver_id, "REQUESTING", cp_id)
            cp = self._ensure_cp(cp_id) if valid_id(cp_id) else None
            if cp is None:
                reason = "Punto de recarga desconocido"
            elif not cp.authenticated or cp.status == CPStatus.DISCONNECTED:
                reason = "Punto de recarga desconectado"
            elif StopReason.KEY_REVOKED in cp.stop_reasons:
                reason = "Punto de recarga fuera de servicio (credenciales revocadas)"
            elif cp.crypto_error:
                reason = "Punto de recarga con error de comunicación"
            elif StopReason.WEATHER in cp.stop_reasons or cp.weather_alert:
                reason = f"Alerta meteorológica ({cp.temperature_c} °C)"
            elif cp.stop_reasons:
                reason = "Punto de recarga parado por la Central"
            elif cp.busy:
                reason = "Punto de recarga ocupado"
            elif cp.status != CPStatus.AVAILABLE:
                reason = f"Punto de recarga no disponible ({cp.status.value})"
            if reason is None and cp is not None:
                price = cp.price_per_kwh
                session_id = str(uuid.uuid4())
                cp.session_id = session_id
                cp.driver_id = driver_id
                cp.reserved_at = self._clock()
                cp.energy_kwh = cp.amount_eur = 0.0
                self._set_status(cp, CPStatus.RESERVED)
        if reason is not None:
            self._deny(driver_id, cp_id, reason)
            return
        assert cp is not None
        try:
            self.store.open_session(session_id, cp_id, driver_id, Decimal(str(price)))
        except Exception:
            log.exception("No se pudo crear la sesión")
            with self._lock:
                self._clear_session(cp)
                self._set_status(cp, CPStatus.AVAILABLE)
            self._deny(driver_id, cp_id, "Error interno de la Central")
            return
        if not self._send(cp_id, Message.of(Kind.START, driver_id, session_id, price)):
            self.store.close_session(session_id, None, "CANCELLED", "CP no alcanzable")
            with self._lock:
                self._clear_session(cp)
                self._changed(cp)
            self._deny(driver_id, cp_id, "No se pudo contactar con el punto de recarga")
            return
        self.audit.record(
            AuditEvent.CHARGE_AUTHORIZED, cp_id=cp_id, driver_id=driver_id, session_id=session_id
        )
        self._to_driver(
            driver_id,
            {
                "type": "authorized",
                "cp_id": cp_id,
                "session_id": session_id,
                "price_per_kwh": price,
                "message": "Recarga autorizada: conecte el vehículo",
            },
        )
        self._driver(driver_id, "AUTHORIZED", cp_id, "Esperando a que se conecte el vehículo")
        self._log("info", f"Recarga autorizada: {driver_id} en {cp_id}", cp_id)
        self._changed(cp)

    def _deny(self, driver_id: str, cp_id: str, reason: str) -> None:
        self.audit.record(AuditEvent.CHARGE_DENIED, cp_id=cp_id, driver_id=driver_id, reason=reason)
        self._to_driver(driver_id, {"type": "denied", "cp_id": cp_id, "reason": reason})
        self._driver(driver_id, "DENIED", cp_id, reason)
        self._log("warning", f"Recarga denegada a {driver_id} en {cp_id}: {reason}", cp_id)

    def cancel_reservation(self, cp_id: str, session_id: str, driver_id: str, reason: str) -> None:
        record = self.store.close_session(session_id, None, "CANCELLED", reason)
        with self._lock:
            cp = self.cps.get(cp_id)
            if cp is not None and cp.session_id == session_id:
                self._clear_session(cp)
                self._set_status(
                    cp, CPStatus.AVAILABLE if cp.authenticated else CPStatus.DISCONNECTED
                )
                self._changed(cp)
        self._send(cp_id, Message.of(Kind.CANCEL, session_id, reason))
        if record is not None:
            self._to_driver(
                driver_id,
                {"type": "cancelled", "cp_id": cp_id, "session_id": session_id, "reason": reason},
            )
            self._driver(driver_id, "CANCELLED", cp_id, reason)
            self._log("warning", f"Reserva de {driver_id} en {cp_id} cancelada: {reason}", cp_id)

    # ------------------------------------------------------------------ telemetría
    def _key_for(self, cp_id: str, refresh: bool = False) -> str | None:
        if not refresh and cp_id in self._keys:
            return self._keys[cp_id]
        rec = self.store.get_cp(cp_id)
        if rec is None or not rec.sealed_key:
            self._keys.pop(cp_id, None)
            return None
        key = self.vault.open(rec.sealed_key)
        self._keys[cp_id] = key
        return key

    def _decrypt(self, cp_id: str, ciphertext: str) -> dict[str, Any] | None:
        for refresh in (False, True):
            key = self._key_for(cp_id, refresh=refresh)
            if key is None:
                continue
            try:
                return decrypt_json(ciphertext, key)
            except DecryptionError:
                continue
        return None

    def telemetry(self, envelope: dict[str, Any]) -> None:
        cp_id = envelope.get("cp_id")
        if not valid_id(cp_id):
            return
        assert isinstance(cp_id, str)
        ciphertext = envelope.get("data")
        data = self._decrypt(cp_id, ciphertext) if isinstance(ciphertext, str) else None
        if data is None or data.get("cp_id") != cp_id:
            self._crypto_error(cp_id)
            return
        with self._lock:
            cp = self._ensure_cp(cp_id)
            if cp is not None and cp.crypto_error:
                cp.crypto_error = False
                self._log("info", f"Comunicación cifrada con {cp_id} restablecida", cp_id)
                self._send(cp_id, Message.of(Kind.CRYPTO_OK))
                self._changed(cp)
        session_id = data.get("session_id")
        if not isinstance(session_id, str):
            return
        try:
            energy = Decimal(str(data.get("energy_kwh", 0)))
        except ArithmeticError:
            return
        if energy < 0:
            return
        if data.get("ended"):
            self._finish(cp_id, session_id, energy, data.get("reason"))
        else:
            self._progress(cp_id, session_id, energy)

    def _crypto_error(self, cp_id: str) -> None:
        with self._lock:
            cp = self.cps.get(cp_id)
            if cp is None or cp.crypto_error:
                return
            cp.crypto_error = True
            ip = cp.ip
            self._changed(cp)
        self.audit.record(AuditEvent.ENCRYPTION_ERROR, ip=ip, cp_id=cp_id)
        self._log(
            "error",
            f"Imposible conectar con {cp_id}: mensajes no comprensibles "
            "(clave incorrecta o revocada)",
            cp_id,
        )
        self._send(cp_id, Message.of(Kind.CRYPTO_ERROR))

    def _progress(self, cp_id: str, session_id: str, energy: Decimal) -> None:
        record = self.store.progress_session(session_id, energy)
        if record is None or record.cp_id != cp_id:
            return
        with self._lock:
            cp = self.cps.get(cp_id)
            if cp is not None:
                cp.session_id = session_id
                cp.driver_id = record.driver_id
                cp.energy_kwh = float(record.energy_kwh)
                cp.amount_eur = float(record.amount_eur)
                if cp.status in (CPStatus.RESERVED, CPStatus.AVAILABLE):
                    self._set_status(cp, CPStatus.CHARGING)
                self._changed(cp)
        self._to_driver(
            record.driver_id,
            {
                "type": "progress",
                "cp_id": cp_id,
                "session_id": session_id,
                "energy_kwh": float(record.energy_kwh),
                "amount_eur": float(record.amount_eur),
            },
        )
        self._driver(
            record.driver_id, "CHARGING", cp_id, f"{record.energy_kwh} kWh · {record.amount_eur} €"
        )

    def _finish(self, cp_id: str, session_id: str, energy: Decimal, reason: Any) -> None:
        reason_txt = str(reason)[:200] if reason else None
        status = "INTERRUPTED" if reason_txt else "COMPLETED"
        record = self.store.close_session(session_id, energy, status, reason_txt)
        if record is None or record.cp_id != cp_id:
            return  # duplicado (entrega al menos una vez) o sesión ajena
        apply_weather_stop = False
        with self._lock:
            cp = self.cps.get(cp_id)
            if cp is not None and cp.session_id == session_id:
                self._clear_session(cp)
                apply_weather_stop = cp.pending_weather_stop
                cp.pending_weather_stop = False
                if cp.status in (CPStatus.CHARGING, CPStatus.RESERVED):
                    self._set_status(cp, CPStatus.AVAILABLE)
                self._changed(cp)
        self._ticket(record)
        if apply_weather_stop:
            self.stop(cp_id, StopReason.WEATHER)

    def _ticket(self, record: SessionRecord) -> None:
        ticket = {"type": "ticket", **record.to_dict()}
        self._to_driver(record.driver_id, ticket)
        self.audit.record(
            AuditEvent.CHARGE_COMPLETED,
            cp_id=record.cp_id,
            driver_id=record.driver_id,
            session_id=record.id,
            energy_kwh=float(record.energy_kwh),
            amount_eur=float(record.amount_eur),
            status=record.status,
        )
        self._driver(
            record.driver_id,
            "FINISHED",
            record.cp_id,
            f"Ticket: {record.energy_kwh} kWh · {record.amount_eur} €",
        )
        self._emit("ticket", ticket)
        self._log(
            "info",
            f"Ticket {record.id[:8]} para {record.driver_id} en {record.cp_id}: "
            f"{record.energy_kwh} kWh, {record.amount_eur} €"
            + (f" ({record.end_reason})" if record.end_reason else ""),
            record.cp_id,
        )

    # ------------------------------------------------------------------ operador
    def stop(self, cp_id: str, reason: StopReason = StopReason.MANUAL) -> bool:
        with self._lock:
            cp = self.cps.get(cp_id) or self._ensure_cp(cp_id)
            if cp is None:
                return False
            already = reason in cp.stop_reasons
            cp.stop_reasons.add(reason)
            if cp.status != CPStatus.DISCONNECTED:
                self._set_status(cp, CPStatus.STOPPED)
            self._persist(cp)
            self._changed(cp)
        sent = self._send(cp_id, Message.of(Kind.STOP))
        if not already:
            self.audit.record(AuditEvent.CP_STOPPED, cp_id=cp_id, reason=reason.value)
            self._log(
                "warning",
                f"{cp_id} PARADO ({reason.value})"
                + ("" if sent else "; se aplicará cuando se conecte"),
                cp_id,
            )
        return True

    def resume(self, cp_id: str, reason: StopReason = StopReason.MANUAL) -> bool:
        with self._lock:
            cp = self.cps.get(cp_id)
            if cp is None:
                return False
            cp.stop_reasons.discard(reason)
            pending = sorted(r.value for r in cp.stop_reasons)
            if not pending and cp.status == CPStatus.STOPPED:
                self._set_status(cp, CPStatus.AVAILABLE)
            self._persist(cp)
            self._changed(cp)
        if pending:
            self._log("warning", f"{cp_id} sigue parado por: {', '.join(pending)}", cp_id)
            return False
        self._send(cp_id, Message.of(Kind.RESUME))
        self.audit.record(AuditEvent.CP_RESUMED, cp_id=cp_id, reason=reason.value)
        self._log("info", f"{cp_id} REANUDADO", cp_id)
        return True

    def stop_all(self) -> int:
        return sum(self.stop(cp_id) for cp_id in list(self.cps))

    def resume_all(self) -> int:
        return sum(self.resume(cp_id) for cp_id in list(self.cps))

    def revoke_key(self, cp_id: str, actor_ip: str | None = None) -> bool:
        if not self.store.revoke_key(cp_id):
            return False
        with self._lock:
            self._keys.pop(cp_id, None)
        self.audit.record(AuditEvent.KEY_REVOKED, ip=actor_ip, cp_id=cp_id)
        self.stop(cp_id, StopReason.KEY_REVOKED)
        self._send(cp_id, Message.of(Kind.KEY_REVOKED))
        self._log(
            "warning",
            f"Clave de {cp_id} REVOCADA: fuera de servicio hasta obtener "
            "una clave nueva del Registry",
            cp_id,
        )
        return True

    # ------------------------------------------------------------------ clima
    def weather_report(self, cp_id: str, city: str, temperature_c: float, alert: bool) -> bool:
        with self._lock:
            cp = self.cps.get(cp_id)
            if cp is None:
                return False
            was_alert = cp.weather_alert
            cp.temperature_c = round(temperature_c, 1)
            cp.weather_city = city
            cp.weather_alert = alert
            charging = cp.status == CPStatus.CHARGING or cp.busy
            self._changed(cp)
        if alert and not was_alert:
            self.audit.record(
                AuditEvent.WEATHER_ALERT, cp_id=cp_id, city=city, temperature_c=temperature_c
            )
            if charging:
                with self._lock:
                    cp.pending_weather_stop = True
                    self._changed(cp)
                self._log(
                    "warning",
                    f"Alerta meteorológica en {cp_id} ({temperature_c} °C): "
                    "se parará al terminar el suministro en curso",
                    cp_id,
                )
            else:
                self.stop(cp_id, StopReason.WEATHER)
        elif not alert and was_alert:
            self.audit.record(
                AuditEvent.WEATHER_CLEARED, cp_id=cp_id, city=city, temperature_c=temperature_c
            )
            with self._lock:
                cp.pending_weather_stop = False
            self.resume(cp_id, StopReason.WEATHER)
        return True

    def weather_service_status(self, ok: bool, message: str) -> None:
        changed = self.weather.get("ok") != ok
        self.weather = {"ok": ok, "message": message, "ts": time.time()}
        if changed:
            self._log("info" if ok else "error", f"Servicio de clima: {message}")
        self._emit("weather", self.weather)

    # ------------------------------------------------------------------ consultas
    def snapshot(self) -> list[dict[str, Any]]:
        with self._lock:
            return [cp.to_dict() for cp in sorted(self.cps.values(), key=lambda c: c.cp_id)]

    def public_status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "type": "status",
                "ts": time.time(),
                "cps": [cp.public_dict() for cp in self.cps.values()],
            }

    def get(self, cp_id: str) -> dict[str, Any] | None:
        with self._lock:
            cp = self.cps.get(cp_id)
            return cp.to_dict() if cp else None

    def locations(self) -> list[dict[str, str]]:
        with self._lock:
            return [{"cp_id": cp.cp_id, "location": cp.location} for cp in self.cps.values()]

    def sync_registry(self) -> None:
        """Incorpora altas, bajas y cambios de ubicación hechos en el Registry."""
        records = {rec.id: rec for rec in self.store.list_cps()}
        removed: list[str] = []
        with self._lock:
            for cp_id, rec in records.items():
                cp = self.cps.get(cp_id)
                if cp is None:
                    self._ensure_cp(cp_id)
                    self._changed(self.cps[cp_id])
                    self._log("info", f"Nuevo punto de recarga registrado: {cp_id}", cp_id)
                elif cp.location != rec.location:
                    cp.location = rec.location
                    self._changed(cp)
            removed = [cp_id for cp_id in self.cps if cp_id not in records]
        for cp_id in removed:
            self.forget(cp_id)
            self._log("warning", f"{cp_id} dado de baja en el Registry", cp_id)

    def forget(self, cp_id: str) -> None:
        """El CP ya no existe en BD (dado de baja en el Registry)."""
        with self._lock:
            self.cps.pop(cp_id, None)
            self._keys.pop(cp_id, None)
            link = self.links.pop(cp_id, None)
        if link is not None:
            link.close()
        self._emit("cp_removed", {"cp_id": cp_id})
