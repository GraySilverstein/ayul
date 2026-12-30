"""Phase 6: Kiosk authentication credentials, one-active-claim index, and auth audit events.

Revision ID: 20261230_0002
Revises: 20261230_0001
Create Date: 2026-12-30 14:00:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "20261230_0002"
down_revision: str | None = "20261230_0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("kiosks", sa.Column("api_key_prefix", sa.String(length=16), nullable=True))
    op.add_column("kiosks", sa.Column("api_key_hash", sa.String(length=128), nullable=True))
    op.add_column(
        "kiosks", sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.create_index("ix_kiosks_api_key_prefix", "kiosks", ["api_key_prefix"], unique=False)

    op.add_column(
        "scans",
        sa.Column(
            "payload_schema_version",
            sa.String(length=32),
            nullable=False,
            server_default=sa.text("'1.0'"),
        ),
    )
    op.add_column(
        "scans", sa.Column("payload_checksum_sha256", sa.String(length=64), nullable=True)
    )

    op.create_index(
        "uq_scan_claims_one_active_per_scan",
        "scan_claims",
        ["scan_id"],
        unique=True,
        postgresql_where=sa.text("status = 'pending'"),
    )

    op.create_table(
        "auth_audit_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("kiosk_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("kiosk_code", sa.String(length=64), nullable=True),
        sa.Column("event_type", sa.String(length=64), nullable=False),
        sa.Column("reason", sa.String(length=255), nullable=True),
        sa.Column("ip_address", sa.String(length=64), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["kiosk_id"], ["kiosks.id"], ondelete="SET NULL"),
    )
    op.create_index(
        "ix_auth_audit_events_kiosk_created",
        "auth_audit_events",
        ["kiosk_code", "created_at"],
    )


def downgrade() -> None:
    op.drop_table("auth_audit_events")
    op.drop_index("uq_scan_claims_one_active_per_scan", table_name="scan_claims")
    op.drop_column("scans", "payload_checksum_sha256")
    op.drop_column("scans", "payload_schema_version")
    op.drop_index("ix_kiosks_api_key_prefix", table_name="kiosks")
    op.drop_column("kiosks", "revoked_at")
    op.drop_column("kiosks", "api_key_hash")
    op.drop_column("kiosks", "api_key_prefix")
