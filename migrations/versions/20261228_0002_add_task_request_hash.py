"""Add nullable request_hash column to tasks for canonical idempotency checks.

Revision ID: 20261228_0002
Revises: 20261228_0001
Create Date: 2026-12-28 22:57:00+05:30
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "20261228_0002"
down_revision: str | None = "20261228_0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("tasks", sa.Column("request_hash", sa.String(length=64), nullable=True))


def downgrade() -> None:
    op.drop_column("tasks", "request_hash")
