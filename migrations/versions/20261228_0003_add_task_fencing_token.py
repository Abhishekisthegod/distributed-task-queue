"""Add non-negative monotonic fencing_token BIGINT column to tasks.

Revision ID: 20261228_0003
Revises: 20261228_0002
Create Date: 2026-12-28 23:17:00+05:30
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "20261228_0003"
down_revision: str | None = "20261228_0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    with op.batch_alter_table("tasks") as batch_op:
        batch_op.add_column(
            sa.Column(
                "fencing_token",
                sa.BigInteger(),
                server_default=sa.text("0"),
                nullable=False,
            )
        )
        batch_op.create_check_constraint(
            "ck_tasks_fencing_token",
            "fencing_token >= 0",
        )


def downgrade() -> None:
    with op.batch_alter_table("tasks") as batch_op:
        batch_op.drop_constraint("ck_tasks_fencing_token", type_="check")
        batch_op.drop_column("fencing_token")
