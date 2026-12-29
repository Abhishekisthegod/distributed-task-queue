"""Initial schema: workers, tasks, task_attempts, dead_letter_tasks, task_events.

Revision ID: 20261228_0001
Revises:
Create Date: 2026-12-28 21:05:00+05:30
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "20261228_0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

JSONType = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")
AutoBigInt = sa.BigInteger().with_variant(sa.Integer(), "sqlite")


def upgrade() -> None:
    op.create_table(
        "workers",
        sa.Column("id", sa.String(length=128), nullable=False),
        sa.Column("hostname", sa.String(length=255), nullable=False),
        sa.Column("pid", sa.Integer(), nullable=False),
        sa.Column(
            "status",
            sa.String(length=32),
            server_default=sa.text("'STARTING'"),
            nullable=False,
        ),
        sa.Column("max_concurrency", sa.Integer(), nullable=False),
        sa.Column(
            "active_tasks_count",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column("queues", JSONType, nullable=False),
        sa.Column(
            "tasks_succeeded",
            sa.BigInteger(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column(
            "tasks_failed",
            sa.BigInteger(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column(
            "last_heartbeat_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("stopped_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("cpu_percent", sa.Float(), nullable=True),
        sa.Column("memory_mb", sa.Float(), nullable=True),
        sa.Column("version", sa.String(length=64), nullable=True),
        sa.CheckConstraint(
            "status IN ('STARTING', 'ACTIVE', 'DRAINING', 'STOPPED', 'UNHEALTHY')",
            name="ck_workers_status",
        ),
        sa.CheckConstraint("max_concurrency >= 1", name="ck_workers_max_concurrency"),
        sa.CheckConstraint("active_tasks_count >= 0", name="ck_workers_active_tasks_count"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_workers_status_heartbeat", "workers", ["status", "last_heartbeat_at"])

    op.create_table(
        "tasks",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("task_type", sa.String(length=128), nullable=False),
        sa.Column("payload", JSONType, nullable=False),
        sa.Column(
            "priority",
            sa.String(length=16),
            server_default=sa.text("'MEDIUM'"),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(length=32),
            server_default=sa.text("'PENDING'"),
            nullable=False,
        ),
        sa.Column("idempotency_key", sa.String(length=255), nullable=True),
        sa.Column("max_retries", sa.Integer(), server_default=sa.text("3"), nullable=False),
        sa.Column("retry_count", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("current_attempt", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "base_backoff_seconds",
            sa.Float(),
            server_default=sa.text("2.0"),
            nullable=False,
        ),
        sa.Column("timeout_seconds", sa.Integer(), server_default=sa.text("300"), nullable=False),
        sa.Column("scheduled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("next_run_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("enqueued_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("assigned_worker_id", sa.String(length=128), nullable=True),
        sa.Column("lease_token", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("result", JSONType, nullable=True),
        sa.Column("error_type", sa.String(length=128), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("correlation_id", sa.String(length=128), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint("priority IN ('HIGH', 'MEDIUM', 'LOW')", name="ck_tasks_priority"),
        sa.CheckConstraint(
            "status IN ('PENDING', 'QUEUED', 'RUNNING', 'RETRYING', "
            "'SUCCEEDED', 'DEAD_LETTER', 'CANCELLED')",
            name="ck_tasks_status",
        ),
        sa.CheckConstraint("max_retries >= 0", name="ck_tasks_max_retries"),
        sa.CheckConstraint("retry_count >= 0", name="ck_tasks_retry_count"),
        sa.CheckConstraint("current_attempt >= 0", name="ck_tasks_current_attempt"),
        sa.CheckConstraint("timeout_seconds > 0", name="ck_tasks_timeout_seconds"),
        sa.CheckConstraint("base_backoff_seconds > 0", name="ck_tasks_base_backoff_seconds"),
        sa.ForeignKeyConstraint(["assigned_worker_id"], ["workers.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "uq_tasks_idempotency_key",
        "tasks",
        ["idempotency_key"],
        unique=True,
        postgresql_where=sa.text("idempotency_key IS NOT NULL"),
        sqlite_where=sa.text("idempotency_key IS NOT NULL"),
    )
    op.create_index(
        "ix_tasks_outbox_pending",
        "tasks",
        ["created_at"],
        postgresql_where=sa.text("status IN ('PENDING', 'RETRYING') AND enqueued_at IS NULL"),
        sqlite_where=sa.text("status IN ('PENDING', 'RETRYING') AND enqueued_at IS NULL"),
    )
    op.create_index(
        "ix_tasks_retrying_next_run",
        "tasks",
        ["next_run_at"],
        postgresql_where=sa.text("status = 'RETRYING'"),
        sqlite_where=sa.text("status = 'RETRYING'"),
    )
    op.create_index(
        "ix_tasks_running_worker",
        "tasks",
        ["assigned_worker_id"],
        postgresql_where=sa.text("status = 'RUNNING'"),
        sqlite_where=sa.text("status = 'RUNNING'"),
    )
    op.create_index(
        "ix_tasks_status_priority_created", "tasks", ["status", "priority", "created_at"]
    )
    op.create_index("ix_tasks_type_status", "tasks", ["task_type", "status"])

    op.create_table(
        "task_attempts",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("task_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("worker_id", sa.String(length=128), nullable=True),
        sa.Column("lease_token", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column(
            "status",
            sa.String(length=32),
            server_default=sa.text("'RUNNING'"),
            nullable=False,
        ),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("duration_ms", sa.Integer(), nullable=True),
        sa.Column("error_type", sa.String(length=128), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("error_traceback", sa.Text(), nullable=True),
        sa.Column("is_retryable", sa.Boolean(), nullable=True),
        sa.CheckConstraint(
            "status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT', "
            "'LEASE_EXPIRED', 'PREEMPTED', 'CANCELLED')",
            name="ck_task_attempts_status",
        ),
        sa.CheckConstraint("attempt_number >= 1", name="ck_task_attempts_number"),
        sa.ForeignKeyConstraint(["task_id"], ["tasks.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("task_id", "attempt_number", name="uq_task_attempts_task_number"),
    )
    op.create_index("ix_task_attempts_task_started", "task_attempts", ["task_id", "started_at"])

    op.create_table(
        "dead_letter_tasks",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("task_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("task_type", sa.String(length=128), nullable=False),
        sa.Column("priority", sa.String(length=16), nullable=False),
        sa.Column("payload", JSONType, nullable=False),
        sa.Column("failure_reason", sa.String(length=64), nullable=False),
        sa.Column("last_error_type", sa.String(length=128), nullable=True),
        sa.Column("last_error_message", sa.Text(), nullable=True),
        sa.Column("last_error_traceback", sa.Text(), nullable=True),
        sa.Column("total_attempts", sa.Integer(), nullable=False),
        sa.Column(
            "dlq_status",
            sa.String(length=32),
            server_default=sa.text("'UNRESOLVED'"),
            nullable=False,
        ),
        sa.Column(
            "failed_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("resolved_by", sa.String(length=128), nullable=True),
        sa.Column("notes", sa.Text(), nullable=True),
        sa.CheckConstraint("priority IN ('HIGH', 'MEDIUM', 'LOW')", name="ck_dlq_priority"),
        sa.CheckConstraint(
            "failure_reason IN ('MAX_RETRIES_EXCEEDED', 'NON_RETRYABLE_ERROR', "
            "'POISON_PILL', 'TIMEOUT_EXHAUSTED')",
            name="ck_dlq_failure_reason",
        ),
        sa.CheckConstraint(
            "dlq_status IN ('UNRESOLVED', 'REPLAYED', 'DISCARDED')",
            name="ck_dlq_status",
        ),
        sa.ForeignKeyConstraint(["task_id"], ["tasks.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("task_id", name="uq_dead_letter_tasks_task_id"),
    )
    op.create_index("ix_dlq_status_failed_at", "dead_letter_tasks", ["dlq_status", "failed_at"])
    op.create_index("ix_dlq_type_status", "dead_letter_tasks", ["task_type", "dlq_status"])

    op.create_table(
        "task_events",
        sa.Column("id", AutoBigInt, autoincrement=True, nullable=False),
        sa.Column("task_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("event_type", sa.String(length=64), nullable=False),
        sa.Column("worker_id", sa.String(length=128), nullable=True),
        sa.Column("metadata", JSONType, nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint(
            "event_type IN ('CREATED', 'ENQUEUED', 'CLAIMED', 'STARTED', 'RETRY_SCHEDULED', "
            "'PREEMPTED', 'LEASE_EXPIRED', 'STALE_WRITE_REJECTED', 'SUCCEEDED', 'FAILED', "
            "'MOVED_TO_DLQ', 'REPLAYED', 'DISCARDED', 'CANCELLED')",
            name="ck_task_events_event_type",
        ),
        sa.ForeignKeyConstraint(["task_id"], ["tasks.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_task_events_task_created", "task_events", ["task_id", "created_at"])
    op.create_index("ix_task_events_created_at", "task_events", ["created_at"])


def downgrade() -> None:
    op.drop_index("ix_task_events_created_at", table_name="task_events")
    op.drop_index("ix_task_events_task_created", table_name="task_events")
    op.drop_table("task_events")

    op.drop_index("ix_dlq_type_status", table_name="dead_letter_tasks")
    op.drop_index("ix_dlq_status_failed_at", table_name="dead_letter_tasks")
    op.drop_table("dead_letter_tasks")

    op.drop_index("ix_task_attempts_task_started", table_name="task_attempts")
    op.drop_table("task_attempts")

    op.drop_index("ix_tasks_type_status", table_name="tasks")
    op.drop_index("ix_tasks_status_priority_created", table_name="tasks")
    op.drop_index("ix_tasks_running_worker", table_name="tasks")
    op.drop_index("ix_tasks_retrying_next_run", table_name="tasks")
    op.drop_index("ix_tasks_outbox_pending", table_name="tasks")
    op.drop_index("uq_tasks_idempotency_key", table_name="tasks")
    op.drop_table("tasks")

    op.drop_index("ix_workers_status_heartbeat", table_name="workers")
    op.drop_table("workers")
