"""Unit tests for the task lifecycle state machine."""

from __future__ import annotations

import pytest

from dtq.domain.enums import TaskStatus
from dtq.domain.exceptions import InvalidTaskTransitionError
from dtq.domain.state_machine import (
    ALLOWED_TRANSITIONS,
    DIRECT_CANCELLABLE_STATUSES,
    TERMINAL_STATUSES,
    assert_transition,
    can_transition,
)


def test_allowed_transitions_cover_all_statuses() -> None:
    assert set(ALLOWED_TRANSITIONS.keys()) == set(TaskStatus)


def test_direct_cancellable_excludes_running_and_terminal() -> None:
    expected = frozenset({TaskStatus.PENDING, TaskStatus.QUEUED, TaskStatus.RETRYING})
    assert expected == DIRECT_CANCELLABLE_STATUSES
    assert TaskStatus.RUNNING not in DIRECT_CANCELLABLE_STATUSES
    assert TaskStatus.SUCCEEDED not in DIRECT_CANCELLABLE_STATUSES
    assert TaskStatus.DEAD_LETTER not in DIRECT_CANCELLABLE_STATUSES
    assert TaskStatus.CANCELLED not in DIRECT_CANCELLABLE_STATUSES


def test_terminal_statuses_have_no_outgoing_transitions() -> None:
    for terminal in TERMINAL_STATUSES:
        assert ALLOWED_TRANSITIONS[terminal] == frozenset()
        for target in TaskStatus:
            assert can_transition(terminal, target) is False


def test_valid_and_invalid_transitions() -> None:
    assert can_transition(TaskStatus.PENDING, TaskStatus.QUEUED) is True
    assert can_transition(TaskStatus.PENDING, TaskStatus.RUNNING) is True
    assert can_transition(TaskStatus.PENDING, TaskStatus.CANCELLED) is True
    assert can_transition(TaskStatus.PENDING, TaskStatus.SUCCEEDED) is False
    assert can_transition(TaskStatus.RUNNING, TaskStatus.CANCELLED) is True
    assert can_transition(TaskStatus.SUCCEEDED, TaskStatus.CANCELLED) is False

    assert_transition(TaskStatus.PENDING, TaskStatus.CANCELLED)
    with pytest.raises(InvalidTaskTransitionError):
        assert_transition(TaskStatus.SUCCEEDED, TaskStatus.CANCELLED)
