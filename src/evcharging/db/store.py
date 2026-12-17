"""Acceso a datos. Todas las operaciones son transacciones cortas e independientes."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from sqlalchemy import Engine, delete, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from evcharging.db.engine import make_sessionmaker
from evcharging.db.models import AuditRecord, ChargingPoint, ChargingSession, utcnow

KWH = Decimal("0.001")
EUR = Decimal("0.01")


class AlreadyExistsError(Exception):
    pass


class NotFoundError(Exception):
    pass


def money(energy_kwh: Decimal, price: Decimal) -> Decimal:
    return (energy_kwh * price).quantize(EUR, rounding=ROUND_HALF_UP)


@dataclass(frozen=True)
class CPRecord:
    id: str
    location: str
    registry_status: str
    token_hash: str
    sealed_key: str | None
    key_version: int
    price_per_kwh: Decimal | None
    stop_reasons: tuple[str, ...]
    last_status: str
    registered_at: datetime

    @classmethod
    def of(cls, cp: ChargingPoint) -> CPRecord:
        return cls(
            id=cp.id,
            location=cp.location,
            registry_status=cp.registry_status,
            token_hash=cp.token_hash,
            sealed_key=cp.sealed_key,
            key_version=cp.key_version,
            price_per_kwh=cp.price_per_kwh,
            stop_reasons=tuple(cp.stop_reasons or ()),
            last_status=cp.last_status,
            registered_at=cp.registered_at,
        )


@dataclass(frozen=True)
class SessionRecord:
    id: str
    cp_id: str
    driver_id: str
    status: str
    price_per_kwh: Decimal
    energy_kwh: Decimal
    amount_eur: Decimal
    started_at: datetime
    ended_at: datetime | None
    end_reason: str | None

    @classmethod
    def of(cls, s: ChargingSession) -> SessionRecord:
        return cls(
            id=s.id,
            cp_id=s.cp_id,
            driver_id=s.driver_id,
            status=s.status,
            price_per_kwh=s.price_per_kwh,
            energy_kwh=s.energy_kwh,
            amount_eur=s.amount_eur,
            started_at=s.started_at,
            ended_at=s.ended_at,
            end_reason=s.end_reason,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "cp_id": self.cp_id,
            "driver_id": self.driver_id,
            "status": self.status,
            "price_per_kwh": float(self.price_per_kwh),
            "energy_kwh": float(self.energy_kwh),
            "amount_eur": float(self.amount_eur),
            "started_at": self.started_at.isoformat(),
            "ended_at": self.ended_at.isoformat() if self.ended_at else None,
            "end_reason": self.end_reason,
        }


OPEN_STATUSES = ("AUTHORIZED", "CHARGING")


class Store:
    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self._sessions = make_sessionmaker(engine)

    @contextmanager
    def tx(self) -> Iterator[Session]:
        with self._sessions.begin() as session:
            yield session

    def ping(self) -> bool:
        try:
            with self.engine.connect() as conn:
                conn.exec_driver_sql("SELECT 1")
            return True
        except Exception:
            return False

    # ------------------------------------------------------------ charging points
    def create_cp(self, cp_id: str, location: str, token_hash: str, sealed_key: str) -> CPRecord:
        try:
            with self.tx() as s:
                cp = ChargingPoint(
                    id=cp_id,
                    location=location,
                    registry_status="registered",
                    token_hash=token_hash,
                    sealed_key=sealed_key,
                    key_version=1,
                    stop_reasons=[],
                    last_status="DISCONNECTED",
                )
                s.add(cp)
                s.flush()
                return CPRecord.of(cp)
        except IntegrityError as exc:
            raise AlreadyExistsError(cp_id) from exc

    def get_cp(self, cp_id: str) -> CPRecord | None:
        with self.tx() as s:
            cp = s.get(ChargingPoint, cp_id)
            return CPRecord.of(cp) if cp else None

    def list_cps(self) -> list[CPRecord]:
        with self.tx() as s:
            return [
                CPRecord.of(cp)
                for cp in s.scalars(select(ChargingPoint).order_by(ChargingPoint.id))
            ]

    def delete_cp(self, cp_id: str) -> bool:
        with self.tx() as s:
            result = s.execute(delete(ChargingPoint).where(ChargingPoint.id == cp_id))
            return bool(getattr(result, "rowcount", 0))

    def _update_cp(self, cp_id: str, **values: Any) -> bool:
        with self.tx() as s:
            result = s.execute(
                update(ChargingPoint)
                .where(ChargingPoint.id == cp_id)
                .values(updated_at=utcnow(), **values)
            )
            return bool(getattr(result, "rowcount", 0))

    def set_location(self, cp_id: str, location: str) -> bool:
        return self._update_cp(cp_id, location=location)

    def set_token_hash(self, cp_id: str, token_hash: str) -> bool:
        return self._update_cp(cp_id, token_hash=token_hash)

    def set_registry_status(self, cp_id: str, status: str) -> bool:
        return self._update_cp(cp_id, registry_status=status)

    def issue_key(self, cp_id: str, sealed_key: str) -> int:
        """Guarda una clave nueva y devuelve su versión."""
        with self.tx() as s:
            cp = s.get(ChargingPoint, cp_id, with_for_update=True)
            if cp is None:
                raise NotFoundError(cp_id)
            cp.sealed_key = sealed_key
            cp.key_version += 1
            cp.registry_status = "active"
            cp.updated_at = utcnow()
            return cp.key_version

    def revoke_key(self, cp_id: str) -> bool:
        return self._update_cp(cp_id, sealed_key=None, registry_status="revoked")

    def save_runtime(
        self,
        cp_id: str,
        status: str,
        stop_reasons: list[str] | None = None,
        seen: bool = False,
    ) -> None:
        values: dict[str, Any] = {"last_status": status}
        if stop_reasons is not None:
            values["stop_reasons"] = sorted(stop_reasons)
        if seen:
            values["last_seen_at"] = utcnow()
        with self.tx() as s:
            s.execute(update(ChargingPoint).where(ChargingPoint.id == cp_id).values(**values))

    # ------------------------------------------------------------ sessions
    def open_session(
        self, session_id: str, cp_id: str, driver_id: str, price: Decimal
    ) -> SessionRecord:
        with self.tx() as s:
            row = ChargingSession(
                id=session_id,
                cp_id=cp_id,
                driver_id=driver_id,
                status="AUTHORIZED",
                price_per_kwh=price,
                energy_kwh=Decimal("0"),
                amount_eur=Decimal("0"),
            )
            s.add(row)
            s.flush()
            return SessionRecord.of(row)

    def get_session(self, session_id: str) -> SessionRecord | None:
        with self.tx() as s:
            row = s.get(ChargingSession, session_id)
            return SessionRecord.of(row) if row else None

    def progress_session(self, session_id: str, energy_kwh: Decimal) -> SessionRecord | None:
        """Actualiza la energía de una sesión abierta. Ignora sesiones ya cerradas."""
        with self.tx() as s:
            row = s.get(ChargingSession, session_id, with_for_update=True)
            if row is None or row.status not in OPEN_STATUSES:
                return None
            energy = max(energy_kwh.quantize(KWH), row.energy_kwh)
            row.status = "CHARGING"
            row.energy_kwh = energy
            row.amount_eur = money(energy, row.price_per_kwh)
            return SessionRecord.of(row)

    def close_session(
        self,
        session_id: str,
        energy_kwh: Decimal | None,
        status: str,
        reason: str | None = None,
    ) -> SessionRecord | None:
        """Cierra la sesión una sola vez (idempotente): devuelve ``None`` si ya estaba cerrada."""
        with self.tx() as s:
            row = s.get(ChargingSession, session_id, with_for_update=True)
            if row is None or row.status not in OPEN_STATUSES:
                return None
            if energy_kwh is not None:
                row.energy_kwh = max(energy_kwh.quantize(KWH), row.energy_kwh)
            row.amount_eur = money(row.energy_kwh, row.price_per_kwh)
            row.status = status
            row.end_reason = reason[:200] if reason else None
            row.ended_at = utcnow()
            return SessionRecord.of(row)

    def open_sessions(self) -> list[SessionRecord]:
        with self.tx() as s:
            rows = s.scalars(
                select(ChargingSession).where(ChargingSession.status.in_(OPEN_STATUSES))
            )
            return [SessionRecord.of(r) for r in rows]

    def list_sessions(
        self, limit: int = 50, cp_id: str | None = None, driver_id: str | None = None
    ) -> list[SessionRecord]:
        with self.tx() as s:
            q = select(ChargingSession).order_by(ChargingSession.started_at.desc()).limit(limit)
            if cp_id:
                q = q.where(ChargingSession.cp_id == cp_id)
            if driver_id:
                q = q.where(ChargingSession.driver_id == driver_id)
            return [SessionRecord.of(r) for r in s.scalars(q)]

    def kpis(self, since: datetime | None = None) -> dict[str, float | int]:
        since = since or datetime.now(UTC) - timedelta(hours=24)
        with self.tx() as s:
            count, energy, amount = s.execute(
                select(
                    func.count(ChargingSession.id),
                    func.coalesce(func.sum(ChargingSession.energy_kwh), 0),
                    func.coalesce(func.sum(ChargingSession.amount_eur), 0),
                ).where(
                    ChargingSession.started_at >= since,
                    ChargingSession.status.in_(("COMPLETED", "INTERRUPTED")),
                )
            ).one()
            return {
                "sessions": int(count),
                "energy_kwh": round(float(energy), 3),
                "revenue_eur": round(float(amount), 2),
            }

    # ------------------------------------------------------------ audit
    def add_audit(self, entry: dict[str, Any]) -> None:
        with self.tx() as s:
            s.add(
                AuditRecord(
                    ts=datetime.fromisoformat(entry["ts"]),
                    source=entry["source"],
                    event=entry["event"],
                    ip=entry.get("ip"),
                    cp_id=entry.get("cp_id"),
                    driver_id=entry.get("driver_id"),
                    detail=entry.get("detail"),
                )
            )

    def list_audit(
        self, limit: int = 100, event: str | None = None, cp_id: str | None = None
    ) -> list[dict[str, Any]]:
        with self.tx() as s:
            q = select(AuditRecord).order_by(AuditRecord.id.desc()).limit(limit)
            if event:
                q = q.where(AuditRecord.event == event)
            if cp_id:
                q = q.where(AuditRecord.cp_id == cp_id)
            return [
                {
                    "id": r.id,
                    "ts": r.ts.isoformat(),
                    "source": r.source,
                    "event": r.event,
                    "ip": r.ip,
                    "cp_id": r.cp_id,
                    "driver_id": r.driver_id,
                    "detail": r.detail,
                }
                for r in s.scalars(q)
            ]
