"""Task handler registration and lookup registry."""

from __future__ import annotations

import inspect
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from dtq.domain.exceptions import NonRetryableTaskError
from dtq.tasks.context import TaskExecutionContext

TaskHandler = Callable[[dict[str, Any], TaskExecutionContext], Any]

_TASK_TYPE_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:-]*$")


class UnknownTaskTypeError(NonRetryableTaskError):
    """Raised when a claimed task references an unregistered task_type."""

    def __init__(self, task_type: str) -> None:
        self.task_type = task_type
        super().__init__(f"No handler registered for task_type '{task_type}'.")


@dataclass(frozen=True)
class TaskDefinition:
    """Metadata describing a registered task handler."""

    name: str
    handler: TaskHandler
    is_async: bool
    default_timeout_seconds: int | None = None
    description: str = ""


class TaskRegistry:
    """Explicit in-process registry mapping task_type names to callables."""

    def __init__(self) -> None:
        self._definitions: dict[str, TaskDefinition] = {}

    def register(
        self,
        name: str,
        handler: TaskHandler,
        *,
        default_timeout_seconds: int | None = None,
        description: str = "",
    ) -> TaskDefinition:
        """Register a sync or async handler under a unique valid task_type name."""
        normalized = name.strip()
        if not normalized or len(normalized) > 128 or not _TASK_TYPE_PATTERN.match(normalized):
            raise ValueError(
                f"Invalid task_type '{name}': must be 1-128 chars, start with an alphanumeric "
                "character, and contain only alphanumeric chars, '.', '_', ':', or '-'."
            )
        if normalized in self._definitions:
            raise ValueError(f"Task handler '{normalized}' is already registered.")
        if default_timeout_seconds is not None and (
            isinstance(default_timeout_seconds, bool) or default_timeout_seconds < 1
        ):
            raise ValueError("default_timeout_seconds must be an integer >= 1.")

        definition = TaskDefinition(
            name=normalized,
            handler=handler,
            is_async=inspect.iscoroutinefunction(handler),
            default_timeout_seconds=default_timeout_seconds,
            description=description,
        )
        self._definitions[normalized] = definition
        return definition

    def task(
        self,
        *,
        name: str,
        default_timeout_seconds: int | None = None,
        description: str = "",
    ) -> Callable[[TaskHandler], TaskHandler]:
        """Decorator registering a task handler in this registry."""

        def decorator(func: TaskHandler) -> TaskHandler:
            self.register(
                name,
                func,
                default_timeout_seconds=default_timeout_seconds,
                description=description,
            )
            return func

        return decorator

    def get(self, task_type: str) -> TaskDefinition:
        """Look up a registered task definition or raise UnknownTaskTypeError."""
        definition = self._definitions.get(task_type)
        if definition is None:
            raise UnknownTaskTypeError(task_type)
        return definition

    def list_registered(self) -> list[TaskDefinition]:
        """Return all registered task definitions sorted by name."""
        return [self._definitions[key] for key in sorted(self._definitions)]
