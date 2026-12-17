"""Modelo de datos (SQLAlchemy 2). Compartido por Central y Registry."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

from sqlalchemy import JSON, CheckConstraint, ForeignKey, Index, Integer, Numeric, String, Text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship
from sqlalchemy.types import DateTime, TypeDecorator


class UTCDateTime(TypeDecorator[datetime]):
    """Fechas siempre en UTC con zona (SQLite no guarda la zona)."""

    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value: datetime | None, dialect: object) -> datetime | None:
        if value is not None and value.tzinfo is None:
            raise ValueError("Se requiere datetime con zona horaria")
        return value.astimezone(UTC) if value is not None else None

    def process_result_value(self, value: datetime | None, dialect: object) -> datetime | None:
        if value is not None and value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value


def utcnow() -> datetime:
    return datetime.now(UTC)


class Base(DeclarativeBase):
    pass


class ChargingPoint(Base):
    __tablename__ = "charging_points"
    __table_args__ = (
        CheckConstraint(
            "registry_status IN ('registered', 'active', 'revoked')", name="ck_cp_registry_status"
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    location: Mapped[str] = mapped_column(String(120))
    registry_status: Mapped[str] = mapped_column(String(16), default="registered")
    token_hash: Mapped[str] = mapped_column(String(64))
    sealed_key: Mapped[str | None] = mapped_column(Text, nullable=True)
    key_version: Mapped[int] = mapped_column(Integer, default=0)
    price_per_kwh: Mapped[Decimal | None] = mapped_column(Numeric(8, 4), nullable=True)
    stop_reasons: Mapped[list[str]] = mapped_column(JSON, default=list)
    last_status: Mapped[str] = mapped_column(String(16), default="DISCONNECTED")
    last_seen_at: Mapped[datetime | None] = mapped_column(UTCDateTime, nullable=True)
    registered_at: Mapped[datetime] = mapped_column(UTCDateTime, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(UTCDateTime, default=utcnow, onupdate=utcnow)

    sessions: Mapped[list[ChargingSession]] = relationship(
        back_populates="charging_point", cascade="all, delete-orphan", passive_deletes=True
    )


class ChargingSession(Base):
    __tablename__ = "charging_sessions"
    __table_args__ = (
        Index("ix_sessions_cp_started", "cp_id", "started_at"),
        Index("ix_sessions_driver_started", "driver_id", "started_at"),
        CheckConstraint(
            "status IN ('AUTHORIZED', 'CHARGING', 'COMPLETED', 'INTERRUPTED', 'CANCELLED')",
            name="ck_session_status",
        ),
        CheckConstraint("energy_kwh >= 0 AND amount_eur >= 0", name="ck_session_non_negative"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    cp_id: Mapped[str] = mapped_column(
        ForeignKey("charging_points.id", ondelete="CASCADE"), index=True
    )
    driver_id: Mapped[str] = mapped_column(String(32))
    status: Mapped[str] = mapped_column(String(16), default="AUTHORIZED")
    price_per_kwh: Mapped[Decimal] = mapped_column(Numeric(8, 4))
    energy_kwh: Mapped[Decimal] = mapped_column(Numeric(10, 3), default=Decimal("0"))
    amount_eur: Mapped[Decimal] = mapped_column(Numeric(10, 2), default=Decimal("0"))
    started_at: Mapped[datetime] = mapped_column(UTCDateTime, default=utcnow)
    ended_at: Mapped[datetime | None] = mapped_column(UTCDateTime, nullable=True)
    end_reason: Mapped[str | None] = mapped_column(String(200), nullable=True)

    charging_point: Mapped[ChargingPoint] = relationship(back_populates="sessions")


class AuditRecord(Base):
    __tablename__ = "audit_events"
    __table_args__ = (Index("ix_audit_ts", "ts"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    ts: Mapped[datetime] = mapped_column(UTCDateTime, default=utcnow)
    source: Mapped[str] = mapped_column(String(16))
    event: Mapped[str] = mapped_column(String(32), index=True)
    ip: Mapped[str | None] = mapped_column(String(64), nullable=True)
    cp_id: Mapped[str | None] = mapped_column(String(32), nullable=True, index=True)
    driver_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    detail: Mapped[dict[str, object] | None] = mapped_column(JSON, nullable=True)
