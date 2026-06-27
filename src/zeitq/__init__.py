"""zeitq - a robust, horizontally-scalable async task scheduler.

Backed by PostgreSQL (the durable source of truth) and a Redis ZSET due-queue
with an atomic, cluster-safe pop. Supports cron / interval / one-shot schedules,
per-occurrence retries with backoff, crash recovery via heartbeat leases,
leader-elected reconciliation, hard timeouts via process isolation, and
cooperative termination of running occurrences.

Quickstart::

    from zeitq import scheduler, SchedulerService, ZeitqConfig

    @scheduler.task(name="cleanup", cron="*/5 * * * *", is_system=True)
    async def cleanup():
        ...

    svc = SchedulerService(ZeitqConfig(database_url=..., redis_url=...))
    await svc.start()
"""

from .config import ZeitqConfig, default_config
from .exceptions import (
    HandlerNotRegisteredError,
    QueueUnavailableError,
    RunNotFoundError,
    RunNotRunningError,
    ScheduleValidationError,
    TaskNotFoundError,
    TaskNotTerminableError,
    ZeitqError,
)
from .management import ScheduledTaskManagementService
from .registry import Reschedule, SchedulerRegistry, TaskHandler, scheduler
from .schemas import (
    CreateScheduledTaskSchema,
    ListScheduledTaskRunsSchema,
    ListScheduledTasksSchema,
    RunStatus,
    ScheduledTaskRunSchema,
    ScheduledTaskSchema,
    ScheduleType,
    TaskStatus,
    UpdateScheduledTaskSchema,
)
from .service import SchedulerService

__version__ = "0.1.0"

__all__ = [
    # version
    "__version__",
    # registry / handlers
    "scheduler",
    "SchedulerRegistry",
    "TaskHandler",
    "Reschedule",
    # lifecycle + management
    "SchedulerService",
    "ScheduledTaskManagementService",
    # config
    "ZeitqConfig",
    "default_config",
    # enums
    "ScheduleType",
    "TaskStatus",
    "RunStatus",
    # schemas
    "ScheduledTaskSchema",
    "CreateScheduledTaskSchema",
    "UpdateScheduledTaskSchema",
    "ListScheduledTasksSchema",
    "ScheduledTaskRunSchema",
    "ListScheduledTaskRunsSchema",
    # exceptions
    "ZeitqError",
    "TaskNotFoundError",
    "RunNotFoundError",
    "RunNotRunningError",
    "HandlerNotRegisteredError",
    "ScheduleValidationError",
    "QueueUnavailableError",
    "TaskNotTerminableError",
]
