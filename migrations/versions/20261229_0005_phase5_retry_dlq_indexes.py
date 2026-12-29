"""Add DLQ replay_count and Phase 5 partial indexes for scheduler and lease reaper.

Revision ID: 20261229_0005
Revises: 20261228_0004
Create Date: 2026-12-29 02:15:00+05:30
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "20261229_0005"
down_revision: str | None = "20261228_0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    with op.batch_alter_table("dead_letter_tasks") as batch_op:
        batch_op.add_column(
            sa.Column(
                "replay_count",
                sa.Integer(),
                server_default=sa.text("0"),
                nullable=False,
            )
        )
        batch_op.create_check_constraint(
            "ck_dlq_replay_count",
            "replay_count >= 0",
        )

    op.create_index(
        "ix_tasks_running_lease_expires",
        "tasks",
        ["lease_expires_at"],
        postgresql_where=sa.text("status = 'RUNNING' AND lease_expires_at IS NOT NULL"),
        sqlite_where=sa.text("status = 'RUNNING' AND lease_expires_at IS NOT NULL"),
    )
    op.create_index(
        "ix_tasks_due_next_run",
        "tasks",
        ["status", "next_run_at"],
        postgresql_where=sa.text(
            "status IN ('PENDING', 'QUEUED', 'RETRYING') AND next_run_at IS NOT NULL"
        ),
        sqlite_where=sa.text(
            "status IN ('PENDING', 'QUEUED', 'RETRYING') AND next_run_at IS NOT NULL"
        ),
    )
    op.create_index(
        "ix_tasks_queued_outbox",
        "tasks",
        ["created_at"],
        postgresql_where=sa.text(
            "status = 'QUEUED' AND enqueued_at IS NULL AND next_run_at IS NULL"
        ),
        sqlite_where=sa.text("status = 'QUEUED' AND enqueued_at IS NULL AND next_run_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_tasks_queued_outbox", table_name="tasks")
    op.drop_index("ix_tasks_due_next_run", table_name="tasks")
    op.drop_index("ix_tasks_running_lease_expires", table_name="tasks")

    with op.batch_alter_table("dead_letter_tasks") as batch_op:
        batch_op.drop_constraint("ck_dlq_replay_count", type_="check")
        batch_op.drop_column("replay_count")
