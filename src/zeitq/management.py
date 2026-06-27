"""Management service backing the scheduler CRUD + trigger API.

Owns the request-scoped repository plus the side effects that keep Redis in
sync with Postgres: enqueue on create/activate/schedule-change, dequeue on
pause/delete, and a distinct ad-hoc enqueue on manual trigger. Validation
(known handler, valid cron, coherent schedule) lives here so callers stay thin.

Framework-agnostic: validation/lookup failures raise :mod:`zeitq.exceptions`
errors rather than HTTP exceptions. The optional FastAPI integration maps each
to an HTTP status code.
"""

import datetime
import uuid
from typing import Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import structlog
from croniter import croniter
from sqlalchemy.ext.asyncio import AsyncSession

from .config import ZeitqConfig, default_config
from .db.repository import ScheduledTaskRepository
from .exceptions import (
    HandlerNotRegisteredError,
    QueueUnavailableError,
    RunNotFoundError,
    RunNotRunningError,
    ScheduleValidationError,
    TaskNotFoundError,
    TaskNotTerminableError,
)
from .queue import TaskQueue
from .registry import SchedulerRegistry, scheduler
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
from .scheduling import compute_next_run, overlap_risk_reason

logger = structlog.get_logger("zeitq.management")


def _utcnow() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC)


class ScheduledTaskManagementService:
    def __init__(
        self,
        db: Optional[AsyncSession],
        *,
        registry: SchedulerRegistry = scheduler,
        queue: Optional[TaskQueue] = None,
        service_name: Optional[str] = None,
        config: Optional[ZeitqConfig] = None,
    ) -> None:
        self.repo = ScheduledTaskRepository(db) if db is not None else None
        self.registry = registry
        self.queue = queue
        self.config = config or default_config
        self.service_name = service_name or self.config.service_name

    # --- reads -------------------------------------------------------------

    async def list_tasks(
        self,
        *,
        status: Optional[TaskStatus] = None,
        service_name: Optional[str] = None,
        skip: int = 0,
        limit: int = 100,
    ) -> ListScheduledTasksSchema:
        rows, total = await self.repo.list_tasks(
            service_name=service_name, status=status, skip=skip, limit=limit
        )
        return ListScheduledTasksSchema(
            total=total,
            tasks=[ScheduledTaskSchema.model_validate(r) for r in rows],
        )

    async def get_task(self, task_id: uuid.UUID) -> ScheduledTaskSchema:
        task = await self.repo.get_task(task_id)
        if task is None or task.status == TaskStatus.DELETED:
            raise TaskNotFoundError()
        return ScheduledTaskSchema.model_validate(task)

    async def list_runs(
        self, task_id: uuid.UUID, *, skip: int = 0, limit: int = 100
    ) -> ListScheduledTaskRunsSchema:
        await self.get_task(task_id)
        rows, total = await self.repo.list_runs(task_id, skip=skip, limit=limit)
        return ListScheduledTaskRunsSchema(
            total=total,
            runs=[ScheduledTaskRunSchema.model_validate(r) for r in rows],
        )

    # --- writes ------------------------------------------------------------

    async def create_task(
        self, data: CreateScheduledTaskSchema, *, actor: Optional[str] = None
    ) -> ScheduledTaskSchema:
        self._validate_handler(data.handler_name)
        self._validate_schedule(
            data.schedule_type, data.cron_expression, data.interval_seconds
        )
        self._validate_execution_timeout(data.execution_timeout_seconds)
        self._validate_timezone(data.timezone)
        self._warn_overlap_risk(
            data.name,
            data.log_runs,
            data.execution_timeout_seconds,
            data.interval_seconds,
        )
        next_run_at = data.next_run_at or self._initial_next_run(
            data.schedule_type,
            data.cron_expression,
            data.interval_seconds,
            data.timezone,
        )
        values = {
            "name": data.name,
            "handler_name": data.handler_name,
            "service_name": self.service_name,
            "schedule_type": data.schedule_type,
            "cron_expression": data.cron_expression,
            "interval_seconds": data.interval_seconds,
            "timezone": data.timezone,
            "next_run_at": next_run_at,
            "status": TaskStatus.ACTIVE,
            "max_retries": data.max_retries,
            "retry_backoff_base_seconds": data.retry_backoff_base_seconds,
            "max_consecutive_failures": data.max_consecutive_failures,
            "skip_if_running": data.skip_if_running,
            "backfill_missed": data.backfill_missed,
            "execution_timeout_seconds": data.execution_timeout_seconds,
            "payload": data.payload,
            "log_runs": data.log_runs,
            "meta": data.meta,
        }
        task = await self.repo.create_task(values, created_by=actor)
        if task.status == TaskStatus.ACTIVE and next_run_at is not None:
            await self._enqueue(task.id, next_run_at)
        return ScheduledTaskSchema.model_validate(task)

    async def update_task(
        self,
        task_id: uuid.UUID,
        data: UpdateScheduledTaskSchema,
        *,
        actor: Optional[str] = None,
    ) -> ScheduledTaskSchema:
        task = await self.repo.get_task(task_id)
        if task is None or task.status == TaskStatus.DELETED:
            raise TaskNotFoundError()

        values = data.model_dump(exclude_unset=True)
        if "handler_name" in values:
            self._validate_handler(values["handler_name"])

        # Effective schedule after the update (for re-validation + recompute).
        schedule_type = values.get("schedule_type", task.schedule_type)
        cron_expression = values.get("cron_expression", task.cron_expression)
        interval_seconds = values.get("interval_seconds", task.interval_seconds)
        timezone = values.get("timezone", task.timezone)
        schedule_changed = any(
            k in values
            for k in ("schedule_type", "cron_expression", "interval_seconds", "timezone")
        )
        if schedule_changed:
            self._validate_schedule(schedule_type, cron_expression, interval_seconds)
        if "timezone" in values:
            self._validate_timezone(timezone)

        if "execution_timeout_seconds" in values:
            self._validate_execution_timeout(values["execution_timeout_seconds"])

        # Re-evaluate the overlap risk if any contributing field changed.
        if any(
            k in values
            for k in ("log_runs", "execution_timeout_seconds", "interval_seconds")
        ):
            self._warn_overlap_risk(
                values.get("name", task.name),
                values.get("log_runs", task.log_runs),
                values.get("execution_timeout_seconds", task.execution_timeout_seconds),
                values.get("interval_seconds", task.interval_seconds),
            )

        status_changed = "status" in values
        new_status = values.get("status", task.status)

        # Recompute next_run_at when the schedule changes or the task is resumed.
        if "next_run_at" not in values and (
            schedule_changed
            or (status_changed and new_status == TaskStatus.ACTIVE)
        ):
            values["next_run_at"] = self._initial_next_run(
                schedule_type, cron_expression, interval_seconds, timezone
            )
            values["current_retry"] = 0

        updated = await self.repo.update_task(task_id, values, updated_by=actor)

        # Sync Redis to the new state.
        if updated.status == TaskStatus.ACTIVE and updated.next_run_at is not None:
            await self._enqueue(updated.id, updated.next_run_at)
        elif updated.status in (TaskStatus.PAUSED, TaskStatus.DELETED):
            await self._dequeue(updated.id)
        return ScheduledTaskSchema.model_validate(updated)

    async def delete_task(
        self, task_id: uuid.UUID, *, actor: Optional[str] = None
    ) -> ScheduledTaskSchema:
        task = await self.repo.get_task(task_id)
        if task is None or task.status == TaskStatus.DELETED:
            raise TaskNotFoundError()
        deleted = await self.repo.soft_delete(task_id, updated_by=actor)
        await self._dequeue(task_id)
        return ScheduledTaskSchema.model_validate(deleted)

    async def trigger_task(self, task_id: uuid.UUID) -> None:
        """Enqueue a one-off ad-hoc run without disturbing the schedule."""
        task = await self.repo.get_task(task_id)
        if task is None or task.status == TaskStatus.DELETED:
            raise TaskNotFoundError()
        if self.queue is None:
            raise QueueUnavailableError()
        await self.queue.enqueue_adhoc(str(task_id))

    async def terminate_run(self, task_id: uuid.UUID, run_id: uuid.UUID) -> dict:
        """Request termination of a RUNNING occurrence.

        Broadcasts a terminate signal that the owning pod acts on (cooperative
        cancel; the run transitions to CANCELLED shortly after). Termination is
        asynchronous - callers poll the run status to confirm. Only async and
        ``isolate=True`` handlers are terminable; sync threadpool handlers cannot
        be force-killed and are rejected.
        """
        task = await self.repo.get_task(task_id)
        if task is None or task.status == TaskStatus.DELETED:
            raise TaskNotFoundError()
        run = await self.repo.get_run(run_id)
        if run is None or run.task_id != task_id:
            raise RunNotFoundError()
        if run.status != RunStatus.RUNNING:
            raise RunNotRunningError(run.status.value)
        handler = self.registry.get(task.handler_name)
        if handler is None or not (handler.is_async or handler.isolate):
            raise TaskNotTerminableError()
        if self.queue is None:
            raise QueueUnavailableError()
        await self.queue.publish_terminate(str(run_id))
        logger.info(
            "scheduler.run.terminate_requested",
            task_id=str(task_id),
            run_id=str(run_id),
            instance_id=run.instance_id,
        )
        return {"run_id": str(run_id), "requested": True}

    # --- helpers -----------------------------------------------------------

    def _validate_handler(self, handler_name: str) -> None:
        if self.registry.get(handler_name) is None:
            raise HandlerNotRegisteredError(handler_name)

    def _validate_execution_timeout(
        self, execution_timeout_seconds: Optional[int]
    ) -> None:
        """Reject a per-task timeout >= the lease window; otherwise a long run
        would be falsely reclaimed as lost and double-executed."""
        if execution_timeout_seconds is None:
            return
        lease = self.config.lease_timeout_seconds
        if execution_timeout_seconds >= lease:
            raise ScheduleValidationError(
                f"execution_timeout_seconds ({execution_timeout_seconds}) must "
                f"be less than the scheduler lease timeout ({lease}s)"
            )

    @staticmethod
    def _validate_timezone(timezone: Optional[str]) -> None:
        """Reject an unknown timezone instead of a later runtime failure loop
        when the cron next-run is computed."""
        if timezone is None:
            return
        try:
            ZoneInfo(timezone)
        except (ZoneInfoNotFoundError, ValueError):
            raise ScheduleValidationError(f"Invalid timezone: {timezone}")

    @staticmethod
    def _warn_overlap_risk(
        name: str,
        log_runs: bool,
        execution_timeout_seconds: Optional[int],
        interval_seconds: Optional[int],
    ) -> None:
        """Log (do not reject) when log_runs=False permits concurrent
        double-execution given the timeout/interval."""
        reason = overlap_risk_reason(
            log_runs, execution_timeout_seconds, interval_seconds
        )
        if reason:
            logger.warning("scheduler.task.overlap_risk", name=name, reason=reason)

    @staticmethod
    def _validate_schedule(
        schedule_type: ScheduleType,
        cron_expression: Optional[str],
        interval_seconds: Optional[int],
    ) -> None:
        if schedule_type == ScheduleType.CRON:
            if not cron_expression or not croniter.is_valid(cron_expression):
                raise ScheduleValidationError(
                    f"Invalid cron expression: {cron_expression}"
                )
        elif schedule_type == ScheduleType.INTERVAL:
            if not interval_seconds or interval_seconds <= 0:
                raise ScheduleValidationError(
                    "interval_seconds must be a positive integer"
                )

    @staticmethod
    def _initial_next_run(
        schedule_type: ScheduleType,
        cron_expression: Optional[str],
        interval_seconds: Optional[int],
        timezone: Optional[str],
    ) -> Optional[datetime.datetime]:
        now = _utcnow()
        # compute_next_run reads from a task-like object.
        probe = type(
            "ScheduleProbe",
            (),
            {
                "schedule_type": schedule_type,
                "cron_expression": cron_expression,
                "interval_seconds": interval_seconds,
                "timezone": timezone or "UTC",
            },
        )()
        if schedule_type == ScheduleType.ONE_SHOT:
            return now
        return compute_next_run(probe, after=now)

    async def _enqueue(self, task_id: uuid.UUID, when: datetime.datetime) -> None:
        if self.queue is not None:
            await self.queue.enqueue(str(task_id), when)

    async def _dequeue(self, task_id: uuid.UUID) -> None:
        if self.queue is not None:
            await self.queue.remove(str(task_id))
