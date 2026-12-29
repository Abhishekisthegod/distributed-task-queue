"""SQLAlchemy 2.0 ORM models for the Distributed Task Queue.

Engineering decision:
    Status/priority columns use VARCHAR + CHECK constraints (instead of native
    PostgreSQL ENUM types) because altering native ENUM types during migrations
    is error-prone. Application-level Python StrEnums enforce type safety.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from dtq.domain.enums import (
    AttemptStatus,
    DLQStatus,
    FailureReason,
    TaskEventType,
    TaskPriority,
    TaskStatus,
    WorkerStatus,
)

JSONType = JSON().with_variant(JSONB(astext_type=Text()), "postgresql")
AutoBigInt = BigInteger().with_variant(Integer(), "sqlite")


def utc_now() -> datetime:
    """Return timezone-aware current UTC timestamp."""
    return datetime.now(UTC)


def _in_clause(enum_cls: type[StrEnum]) -> str:
    return ", ".join(f"'{member.value}'" for member in enum_cls)


class Base(DeclarativeBase):
    """Base declarative class for all ORM models."""


class Worker(Base):
    """Registered worker process and latest reported health telemetry."""

    __tablename__ = "workers"
    __table_args__ = (
        CheckConstraint(
            f"status IN ({_in_clause(WorkerStatus)})",
            name="ck_workers_status",
        ),
        CheckConstraint("max_concurrency >= 1", name="ck_workers_max_concurrency"),
        CheckConstraint("active_tasks_count >= 0", name="ck_workers_active_tasks_count"),
        Index("ix_workers_status_heartbeat", "status", "last_heartbeat_at"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    hostname: Mapped[str] = mapped_column(String(255), nullable=False)
    pid: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=WorkerStatus.STARTING.value,
        server_default=text(f"'{WorkerStatus.STARTING.value}'"),
    )
    max_concurrency: Mapped[int] = mapped_column(Integer, nullable=False)
    active_tasks_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    queues: Mapped[list[str]] = mapped_column(JSONType, nullable=False)
    tasks_succeeded: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default=text("0")
    )
    tasks_failed: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default=text("0")
    )
    last_heartbeat_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )
    stopped_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    cpu_percent: Mapped[float | None] = mapped_column(Float, nullable=True)
    memory_mb: Mapped[float | None] = mapped_column(Float, nullable=True)
    version: Mapped[str | None] = mapped_column(String(64), nullable=True)

    assigned_tasks: Mapped[list[Task]] = relationship(back_populates="assigned_worker")


class Task(Base):
    """Durable source-of-truth task record with lease fencing fields."""

    __tablename__ = "tasks"
    __table_args__ = (
        CheckConstraint(
            f"priority IN ({_in_clause(TaskPriority)})",
            name="ck_tasks_priority",
        ),
        CheckConstraint(
            f"status IN ({_in_clause(TaskStatus)})",
            name="ck_tasks_status",
        ),
        CheckConstraint("max_retries >= 0", name="ck_tasks_max_retries"),
        CheckConstraint("retry_count >= 0", name="ck_tasks_retry_count"),
        CheckConstraint("current_attempt >= 0", name="ck_tasks_current_attempt"),
        CheckConstraint("fencing_token >= 0", name="ck_tasks_fencing_token"),
        CheckConstraint("timeout_seconds > 0", name="ck_tasks_timeout_seconds"),
        CheckConstraint("base_backoff_seconds > 0", name="ck_tasks_base_backoff_seconds"),
        Index(
            "uq_tasks_idempotency_key",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
            sqlite_where=text("idempotency_key IS NOT NULL"),
        ),
        Index(
            "ix_tasks_outbox_pending",
            "created_at",
            postgresql_where=text("status IN ('PENDING', 'RETRYING') AND enqueued_at IS NULL"),
            sqlite_where=text("status IN ('PENDING', 'RETRYING') AND enqueued_at IS NULL"),
        ),
        Index(
            "ix_tasks_retrying_next_run",
            "next_run_at",
            postgresql_where=text("status = 'RETRYING'"),
            sqlite_where=text("status = 'RETRYING'"),
        ),
        Index(
            "ix_tasks_running_worker",
            "assigned_worker_id",
            postgresql_where=text("status = 'RUNNING'"),
            sqlite_where=text("status = 'RUNNING'"),
        ),
        Index(
            "ix_tasks_running_lease_expires",
            "lease_expires_at",
            postgresql_where=text("status = 'RUNNING' AND lease_expires_at IS NOT NULL"),
            sqlite_where=text("status = 'RUNNING' AND lease_expires_at IS NOT NULL"),
        ),
        Index(
            "ix_tasks_due_next_run",
            "status",
            "next_run_at",
            postgresql_where=text(
                "status IN ('PENDING', 'QUEUED', 'RETRYING') AND next_run_at IS NOT NULL"
            ),
            sqlite_where=text(
                "status IN ('PENDING', 'QUEUED', 'RETRYING') AND next_run_at IS NOT NULL"
            ),
        ),
        Index(
            "ix_tasks_queued_outbox",
            "created_at",
            postgresql_where=text(
                "status = 'QUEUED' AND enqueued_at IS NULL AND next_run_at IS NULL"
            ),
            sqlite_where=text("status = 'QUEUED' AND enqueued_at IS NULL AND next_run_at IS NULL"),
        ),
        Index("ix_tasks_status_priority_created", "status", "priority", "created_at"),
        Index("ix_tasks_type_status", "task_type", "status"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    task_type: Mapped[str] = mapped_column(String(128), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONType, nullable=False, default=dict)
    priority: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=TaskPriority.MEDIUM.value,
        server_default=text(f"'{TaskPriority.MEDIUM.value}'"),
    )
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=TaskStatus.PENDING.value,
        server_default=text(f"'{TaskStatus.PENDING.value}'"),
    )
    idempotency_key: Mapped[str | None] = mapped_column(String(255), nullable=True)
    request_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)

    # Execution policy
    max_retries: Mapped[int] = mapped_column(
        Integer, nullable=False, default=3, server_default=text("3")
    )
    retry_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    current_attempt: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    base_backoff_seconds: Mapped[float] = mapped_column(
        Float, nullable=False, default=2.0, server_default=text("2.0")
    )
    timeout_seconds: Mapped[int] = mapped_column(
        Integer, nullable=False, default=300, server_default=text("300")
    )

    # Scheduling & lifecycle timestamps
    scheduled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    next_run_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    enqueued_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    # Lease fencing fields to reject stale worker updates
    assigned_worker_id: Mapped[str | None] = mapped_column(
        String(128), ForeignKey("workers.id", ondelete="SET NULL"), nullable=True
    )
    lease_token: Mapped[uuid.UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    fencing_token: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    # Outcome & diagnostics
    result: Mapped[dict[str, Any] | None] = mapped_column(JSONType, nullable=True)
    error_type: Mapped[str | None] = mapped_column(String(128), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    correlation_id: Mapped[str | None] = mapped_column(String(128), nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=func.now(),
    )

    assigned_worker: Mapped[Worker | None] = relationship(back_populates="assigned_tasks")
    attempts: Mapped[list[TaskAttempt]] = relationship(
        back_populates="task", cascade="all, delete-orphan"
    )
    dlq_entry: Mapped[DeadLetterTask | None] = relationship(
        back_populates="task", cascade="all, delete-orphan", uselist=False
    )
    events: Mapped[list[TaskEvent]] = relationship(
        back_populates="task", cascade="all, delete-orphan"
    )


class TaskAttempt(Base):
    """Append-only execution history record for each attempt of a task."""

    __tablename__ = "task_attempts"
    __table_args__ = (
        UniqueConstraint("task_id", "attempt_number", name="uq_task_attempts_task_number"),
        CheckConstraint(
            f"status IN ({_in_clause(AttemptStatus)})",
            name="ck_task_attempts_status",
        ),
        CheckConstraint("attempt_number >= 1", name="ck_task_attempts_number"),
        CheckConstraint("fencing_token >= 0", name="ck_task_attempts_fencing_token"),
        Index("ix_task_attempts_task_started", "task_id", "started_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    task_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("tasks.id", ondelete="CASCADE"), nullable=False
    )
    attempt_number: Mapped[int] = mapped_column(Integer, nullable=False)
    worker_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_token: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    fencing_token: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=AttemptStatus.RUNNING.value,
        server_default=text(f"'{AttemptStatus.RUNNING.value}'"),
    )
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    duration_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)
    error_type: Mapped[str | None] = mapped_column(String(128), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    error_traceback: Mapped[str | None] = mapped_column(Text, nullable=True)
    is_retryable: Mapped[bool | None] = mapped_column(Boolean, nullable=True)

    task: Mapped[Task] = relationship(back_populates="attempts")


class DeadLetterTask(Base):
    """Authoritative Dead Letter Queue record for permanently failed tasks."""

    __tablename__ = "dead_letter_tasks"
    __table_args__ = (
        UniqueConstraint("task_id", name="uq_dead_letter_tasks_task_id"),
        CheckConstraint(
            f"priority IN ({_in_clause(TaskPriority)})",
            name="ck_dlq_priority",
        ),
        CheckConstraint(
            f"failure_reason IN ({_in_clause(FailureReason)})",
            name="ck_dlq_failure_reason",
        ),
        CheckConstraint(
            f"dlq_status IN ({_in_clause(DLQStatus)})",
            name="ck_dlq_status",
        ),
        CheckConstraint("replay_count >= 0", name="ck_dlq_replay_count"),
        Index("ix_dlq_status_failed_at", "dlq_status", "failed_at"),
        Index("ix_dlq_type_status", "task_type", "dlq_status"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    task_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("tasks.id", ondelete="CASCADE"), nullable=False
    )
    task_type: Mapped[str] = mapped_column(String(128), nullable=False)
    priority: Mapped[str] = mapped_column(String(16), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONType, nullable=False)
    failure_reason: Mapped[str] = mapped_column(String(64), nullable=False)
    last_error_type: Mapped[str | None] = mapped_column(String(128), nullable=True)
    last_error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_error_traceback: Mapped[str | None] = mapped_column(Text, nullable=True)
    total_attempts: Mapped[int] = mapped_column(Integer, nullable=False)
    replay_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    dlq_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=DLQStatus.UNRESOLVED.value,
        server_default=text(f"'{DLQStatus.UNRESOLVED.value}'"),
    )
    failed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    resolved_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)

    task: Mapped[Task] = relationship(back_populates="dlq_entry")


class TaskEvent(Base):
    """Audit event timeline for task state transitions and observability."""

    __tablename__ = "task_events"
    __table_args__ = (
        CheckConstraint(
            f"event_type IN ({_in_clause(TaskEventType)})",
            name="ck_task_events_event_type",
        ),
        Index("ix_task_events_task_created", "task_id", "created_at"),
        Index("ix_task_events_created_at", "created_at"),
    )

    id: Mapped[int] = mapped_column(AutoBigInt, primary_key=True, autoincrement=True)
    task_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("tasks.id", ondelete="CASCADE"), nullable=False
    )
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    worker_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    metadata_: Mapped[dict[str, Any] | None] = mapped_column("metadata", JSONType, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )

    task: Mapped[Task] = relationship(back_populates="events")
