"""Phase 8.4: Dedicated durable analysis_jobs table for longitudinal orchestration.

Revision ID: 20261230_0005
Revises: 20261230_0004
Create Date: 2026-12-30 14:55:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "20261230_0005"
down_revision: str | None = "20261230_0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "analysis_jobs",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("user_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("trigger_scan_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("analysis_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("max_retries", sa.Integer(), nullable=False, server_default=sa.text("5")),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("scheduled_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("locked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("attempt_count >= 0", name="ck_analysis_jobs_attempt_non_negative"),
        sa.ForeignKeyConstraint(["user_id"], ["users.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["trigger_scan_id"], ["scans.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["analysis_id"], ["longitudinal_analyses.id"], ondelete="SET NULL"),
        sa.UniqueConstraint("idempotency_key", name="uq_analysis_jobs_idempotency_key"),
    )
    op.create_index(
        "ix_analysis_jobs_status_scheduled", "analysis_jobs", ["status", "scheduled_at"]
    )
    op.create_index(
        "ix_analysis_jobs_user_created",
        "analysis_jobs",
        ["user_id", sa.text("created_at DESC")],
    )
    op.create_index("ix_analysis_jobs_status_locked", "analysis_jobs", ["status", "locked_at"])


def downgrade() -> None:
    op.drop_table("analysis_jobs")
