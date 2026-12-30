"""Phase 8.4.4: Add execution_generation and dispatched_generation to analysis_jobs.

Revision ID: 20261230_0007
Revises: 20261230_0006
Create Date: 2026-12-30 15:20:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "20261230_0007"
down_revision: str | None = "20261230_0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "analysis_jobs",
        sa.Column(
            "execution_generation",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
        ),
    )
    op.add_column(
        "analysis_jobs",
        sa.Column("dispatched_generation", sa.Integer(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("analysis_jobs", "dispatched_generation")
    op.drop_column("analysis_jobs", "execution_generation")
