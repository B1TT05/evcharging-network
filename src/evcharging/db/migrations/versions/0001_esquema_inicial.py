"""Esquema inicial: puntos de recarga, sesiones de carga y auditoría.

Revision ID: 0001
Revises:
Create Date: 2026-12-17
"""

import sqlalchemy as sa
from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

TS = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.create_table(
        "charging_points",
        sa.Column("id", sa.String(32), primary_key=True),
        sa.Column("location", sa.String(120), nullable=False),
        sa.Column("registry_status", sa.String(16), nullable=False),
        sa.Column("token_hash", sa.String(64), nullable=False),
        sa.Column("sealed_key", sa.Text(), nullable=True),
        sa.Column("key_version", sa.Integer(), nullable=False),
        sa.Column("price_per_kwh", sa.Numeric(8, 4), nullable=True),
        sa.Column("stop_reasons", sa.JSON(), nullable=False),
        sa.Column("last_status", sa.String(16), nullable=False),
        sa.Column("last_seen_at", TS, nullable=True),
        sa.Column("registered_at", TS, nullable=False),
        sa.Column("updated_at", TS, nullable=False),
        sa.CheckConstraint(
            "registry_status IN ('registered', 'active', 'revoked')", name="ck_cp_registry_status"
        ),
    )
    op.create_table(
        "charging_sessions",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column(
            "cp_id",
            sa.String(32),
            sa.ForeignKey("charging_points.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("driver_id", sa.String(32), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("price_per_kwh", sa.Numeric(8, 4), nullable=False),
        sa.Column("energy_kwh", sa.Numeric(10, 3), nullable=False),
        sa.Column("amount_eur", sa.Numeric(10, 2), nullable=False),
        sa.Column("started_at", TS, nullable=False),
        sa.Column("ended_at", TS, nullable=True),
        sa.Column("end_reason", sa.String(200), nullable=True),
        sa.CheckConstraint(
            "status IN ('AUTHORIZED', 'CHARGING', 'COMPLETED', 'INTERRUPTED', 'CANCELLED')",
            name="ck_session_status",
        ),
        sa.CheckConstraint("energy_kwh >= 0 AND amount_eur >= 0", name="ck_session_non_negative"),
    )
    op.create_index("ix_charging_sessions_cp_id", "charging_sessions", ["cp_id"])
    op.create_index("ix_sessions_cp_started", "charging_sessions", ["cp_id", "started_at"])
    op.create_index("ix_sessions_driver_started", "charging_sessions", ["driver_id", "started_at"])

    op.create_table(
        "audit_events",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("ts", TS, nullable=False),
        sa.Column("source", sa.String(16), nullable=False),
        sa.Column("event", sa.String(32), nullable=False),
        sa.Column("ip", sa.String(64), nullable=True),
        sa.Column("cp_id", sa.String(32), nullable=True),
        sa.Column("driver_id", sa.String(32), nullable=True),
        sa.Column("detail", sa.JSON(), nullable=True),
    )
    op.create_index("ix_audit_ts", "audit_events", ["ts"])
    op.create_index("ix_audit_events_event", "audit_events", ["event"])
    op.create_index("ix_audit_events_cp_id", "audit_events", ["cp_id"])


def downgrade() -> None:
    op.drop_table("audit_events")
    op.drop_table("charging_sessions")
    op.drop_table("charging_points")
