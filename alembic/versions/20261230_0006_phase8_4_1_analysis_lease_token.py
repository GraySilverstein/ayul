"""Phase 8.4.1: Add lease_token column to analysis_jobs for atomic lease fencing.

Revision ID: 20261230_0006
Revises: 20261230_0005
Create Date: 2026-12-30 15:05:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "20261230_0006"
down_revision: str | None = "20261230_0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("analysis_jobs", sa.Column("lease_token", sa.String(length=64), nullable=True))


def downgrade() -> None:
    op.drop_column("analysis_jobs", "lease_token")
