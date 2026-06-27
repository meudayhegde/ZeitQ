"""Library exceptions.

The core is framework-agnostic: the management layer raises these instead of
``fastapi.HTTPException``. The optional FastAPI integration
(:mod:`zeitq.integrations.fastapi`) maps each to an HTTP status code, but you
can catch them directly from any host.
"""

from typing import Optional


class ZeitqError(Exception):
    """Base class for all zeitq errors."""


class TaskNotFoundError(ZeitqError):
    """The referenced scheduled task does not exist (or is soft-deleted)."""

    def __init__(self, message: str = "Scheduled task not found") -> None:
        super().__init__(message)


class RunNotFoundError(ZeitqError):
    """The referenced task run does not exist for the given task."""

    def __init__(self, message: str = "Task run not found") -> None:
        super().__init__(message)


class RunNotRunningError(ZeitqError):
    """A terminate was requested for a run that is not RUNNING."""

    def __init__(self, status: Optional[str] = None) -> None:
        detail = "Run is not running"
        if status is not None:
            detail = f"{detail} (status={status})"
        self.status = status
        super().__init__(detail)


class HandlerNotRegisteredError(ZeitqError):
    """No handler is registered under the requested name."""

    def __init__(self, handler_name: str) -> None:
        self.handler_name = handler_name
        super().__init__(f"No handler registered for '{handler_name}'")


class ScheduleValidationError(ZeitqError):
    """A schedule, timezone, or timeout value failed validation."""


class QueueUnavailableError(ZeitqError):
    """A Redis-backed operation (trigger/terminate) was requested while no
    running scheduler queue is available."""

    def __init__(self, message: str = "Scheduler queue is not available") -> None:
        super().__init__(message)


class TaskNotTerminableError(ZeitqError):
    """The task's handler cannot be terminated (sync threadpool handler)."""

    def __init__(
        self,
        message: str = (
            "This task's handler cannot be terminated; only async or "
            "isolate=True handlers support termination"
        ),
    ) -> None:
        super().__init__(message)
