"""Integration test validating Alembic upgrade and downgrade round-trip."""

from __future__ import annotations

from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, inspect

from dtq.config import get_settings

EXPECTED_TABLES = {
    "workers",
    "tasks",
    "task_attempts",
    "dead_letter_tasks",
    "task_events",
}


def test_alembic_upgrade_and_downgrade_roundtrip(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_file = tmp_path / "migration_test.db"
    async_url = f"sqlite+aiosqlite:///{db_file.as_posix()}"
    sync_url = f"sqlite:///{db_file.as_posix()}"

    monkeypatch.setenv("DATABASE_URL", async_url)
    get_settings.cache_clear()
    try:
        alembic_cfg = Config("alembic.ini")

        command.upgrade(alembic_cfg, "head")
        engine = create_engine(sync_url)
        try:
            inspector = inspect(engine)
            tables = set(inspector.get_table_names())
            assert EXPECTED_TABLES.issubset(tables)
            task_cols = {col["name"] for col in inspector.get_columns("tasks")}
            assert "request_hash" in task_cols
            assert "fencing_token" in task_cols
            attempt_cols = {col["name"] for col in inspector.get_columns("task_attempts")}
            assert "fencing_token" in attempt_cols
            dlq_cols = {col["name"] for col in inspector.get_columns("dead_letter_tasks")}
            assert "replay_count" in dlq_cols
            task_indexes = {idx["name"] for idx in inspector.get_indexes("tasks")}
            assert "ix_tasks_running_lease_expires" in task_indexes
            assert "ix_tasks_due_next_run" in task_indexes
            assert "ix_tasks_queued_outbox" in task_indexes
        finally:
            engine.dispose()

        # Verify Phase 5 migration (20261229_0005) reverses cleanly
        command.downgrade(alembic_cfg, "20261228_0004")
        engine = create_engine(sync_url)
        try:
            inspector = inspect(engine)
            dlq_cols = {col["name"] for col in inspector.get_columns("dead_letter_tasks")}
            assert "replay_count" not in dlq_cols
            task_indexes = {idx["name"] for idx in inspector.get_indexes("tasks")}
            assert "ix_tasks_running_lease_expires" not in task_indexes
            assert "ix_tasks_due_next_run" not in task_indexes
            assert "ix_tasks_queued_outbox" not in task_indexes
            attempt_cols = {col["name"] for col in inspector.get_columns("task_attempts")}
            assert "fencing_token" in attempt_cols
        finally:
            engine.dispose()

        # Verify Phase 4 Checkpoint 1 migration (20261228_0004) reverses cleanly
        command.downgrade(alembic_cfg, "20261228_0003")
        engine = create_engine(sync_url)
        try:
            inspector = inspect(engine)
            task_cols = {col["name"] for col in inspector.get_columns("tasks")}
            assert "fencing_token" in task_cols
            attempt_cols = {col["name"] for col in inspector.get_columns("task_attempts")}
            assert "fencing_token" not in attempt_cols
        finally:
            engine.dispose()

        # Verify Phase 3 Checkpoint 1 migration (20261228_0003) reverses cleanly
        command.downgrade(alembic_cfg, "20261228_0002")
        engine = create_engine(sync_url)
        try:
            inspector = inspect(engine)
            task_cols = {col["name"] for col in inspector.get_columns("tasks")}
            assert "request_hash" in task_cols
            assert "fencing_token" not in task_cols
        finally:
            engine.dispose()

        # Verify Phase 2 migration (20261228_0002) reverses cleanly without dropping tasks
        command.downgrade(alembic_cfg, "20261228_0001")
        engine = create_engine(sync_url)
        try:
            inspector = inspect(engine)
            assert "tasks" in inspector.get_table_names()
            task_cols = {col["name"] for col in inspector.get_columns("tasks")}
            assert "request_hash" not in task_cols
            assert "fencing_token" not in task_cols
        finally:
            engine.dispose()

        command.upgrade(alembic_cfg, "head")
        engine = create_engine(sync_url)
        try:
            inspector = inspect(engine)
            task_cols = {col["name"] for col in inspector.get_columns("tasks")}
            assert "request_hash" in task_cols
            assert "fencing_token" in task_cols
            attempt_cols = {col["name"] for col in inspector.get_columns("task_attempts")}
            assert "fencing_token" in attempt_cols
            dlq_cols = {col["name"] for col in inspector.get_columns("dead_letter_tasks")}
            assert "replay_count" in dlq_cols
        finally:
            engine.dispose()

        command.downgrade(alembic_cfg, "base")
        engine = create_engine(sync_url)
        try:
            tables_after = set(inspect(engine).get_table_names())
            assert EXPECTED_TABLES.isdisjoint(tables_after)
        finally:
            engine.dispose()

        command.upgrade(alembic_cfg, "head")
    finally:
        get_settings.cache_clear()
