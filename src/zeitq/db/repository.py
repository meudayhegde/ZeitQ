"""Async data-access layer for the scheduler.

The repository takes an injected :class:`AsyncSession` so the caller owns the
session lifecycle. API routes inject a request-scoped session; background loops
use short, per-unit-of-work sessions via the factory in
:mod:`zeitq.db.engine` (asyncpg connections are not safe for concurrent use, so
a session is never shared across concurrently-running tasks).
"""

import datetime
import uuid
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy import func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from .models import ScheduledTask, ScheduledTaskRun
from ..schemas import RunStatus, ScheduleType, TaskStatus


def _utcnow() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC)


class ScheduledTaskRepository:
    """Async repository for ``scheduled_task`` and ``scheduled_task_run``."""

    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    @property
    def session(self) -> AsyncSession:
        """Expose the underlying SQLAlchemy session for task handlers that need
        direct DB access (``session.execute()``, ``session.commit()``, etc.).

        The session-injection path in ``TaskExecutor._invoke`` passes this
        instead of the repository when a handler declares a ``session`` parameter.
        """
        return self.db

    # --- scheduled_task reads ---------------------------------------------

    async def get_task(self, task_id: uuid.UUID) -> Optional[ScheduledTask]:
        result = await self.db.execute(
            select(ScheduledTask).where(ScheduledTask.id == task_id)
        )
        return result.scalar_one_or_none()

    async def list_active_tasks(self, service_name: str) -> List[ScheduledTask]:
        """All schedulable tasks for this service (used for full PG->ZSET reload)."""
        result = await self.db.execute(
            select(ScheduledTask).where(
                ScheduledTask.service_name == service_name,
                ScheduledTask.status == TaskStatus.ACTIVE,
                ScheduledTask.next_run_at.is_not(None),
            )
        )
        return list(result.scalars().all())

    async def list_due_tasks(
        self, service_name: str, horizon: datetime.datetime
    ) -> List[ScheduledTask]:
        """Active tasks due at or before ``horizon`` (used for windowed reload).

        No lower bound, so overdue tasks are still recovered. Uses the
        ``ix_scheduled_task_next_run_at`` index instead of scanning every task.
        """
        result = await self.db.execute(
            select(ScheduledTask).where(
                ScheduledTask.service_name == service_name,
                ScheduledTask.status == TaskStatus.ACTIVE,
                ScheduledTask.next_run_at.is_not(None),
                ScheduledTask.next_run_at <= horizon,
            )
        )
        return list(result.scalars().all())

    async def list_tasks(
        self,
        *,
        service_name: Optional[str] = None,
        status: Optional[TaskStatus] = None,
        skip: int = 0,
        limit: int = 100,
    ) -> Tuple[List[ScheduledTask], int]:
        """Paginated task listing with optional service/status filters.

        Returns ``(rows, total)`` where ``total`` ignores pagination. Soft-deleted
        tasks are excluded unless explicitly requested via ``status=DELETED``.
        """
        conditions = []
        if service_name is not None:
            conditions.append(ScheduledTask.service_name == service_name)
        if status is not None:
            conditions.append(ScheduledTask.status == status)
        else:
            conditions.append(ScheduledTask.status != TaskStatus.DELETED)

        total = await self.db.scalar(
            select(func.count()).select_from(ScheduledTask).where(*conditions)
        )
        result = await self.db.execute(
            select(ScheduledTask)
            .where(*conditions)
            .order_by(ScheduledTask.created_at.desc())
            .offset(skip)
            .limit(limit)
        )
        return list(result.scalars().all()), int(total or 0)

    # --- scheduled_task writes --------------------------------------------

    async def upsert_system_task(
        self,
        *,
        name: str,
        handler_name: str,
        service_name: str,
        schedule_type: ScheduleType,
        cron_expression: Optional[str],
        interval_seconds: Optional[int],
        timezone: str,
        max_retries: int,
        retry_backoff_base_seconds: int,
        execution_timeout_seconds: Optional[int],
        next_run_at: datetime.datetime,
        payload: Optional[Dict[str, Any]] = None,
        log_runs: bool = True,
        max_consecutive_failures: Optional[int] = None,
        skip_if_running: bool = False,
        backfill_missed: bool = False,
    ) -> None:
        """Idempotently materialize a code-defined (system) task.

        Keyed on (service_name, name). Re-running keeps the existing
        ``next_run_at``/``status`` so a redeploy never disrupts an in-flight
        schedule, but refreshes the definition (handler, cadence, retries).
        """
        stmt = pg_insert(ScheduledTask).values(
            name=name,
            handler_name=handler_name,
            service_name=service_name,
            schedule_type=schedule_type,
            cron_expression=cron_expression,
            interval_seconds=interval_seconds,
            timezone=timezone,
            max_retries=max_retries,
            retry_backoff_base_seconds=retry_backoff_base_seconds,
            max_consecutive_failures=max_consecutive_failures,
            skip_if_running=skip_if_running,
            backfill_missed=backfill_missed,
            execution_timeout_seconds=execution_timeout_seconds,
            next_run_at=next_run_at,
            status=TaskStatus.ACTIVE,
            is_system=True,
            log_runs=log_runs,
            payload=payload or {},
            created_by="system",
            updated_by="system",
        )
        stmt = stmt.on_conflict_do_update(
            constraint="uq_scheduled_task_service_name",
            set_={
                "handler_name": stmt.excluded.handler_name,
                "schedule_type": stmt.excluded.schedule_type,
                "cron_expression": stmt.excluded.cron_expression,
                "interval_seconds": stmt.excluded.interval_seconds,
                "timezone": stmt.excluded.timezone,
                "max_retries": stmt.excluded.max_retries,
                "retry_backoff_base_seconds": stmt.excluded.retry_backoff_base_seconds,
                "max_consecutive_failures": stmt.excluded.max_consecutive_failures,
                "skip_if_running": stmt.excluded.skip_if_running,
                "backfill_missed": stmt.excluded.backfill_missed,
                "execution_timeout_seconds": stmt.excluded.execution_timeout_seconds,
                "is_system": True,
                "log_runs": stmt.excluded.log_runs,
                "updated_by": "system",
                "updated_at": _utcnow(),
            },
        )
        await self.db.execute(stmt)
        await self.db.commit()

    async def pause_orphaned_system_tasks(
        self, service_name: str, known_names: List[str]
    ) -> List[uuid.UUID]:
        """PAUSE system tasks whose handler is no longer in the registry.

        Targets ``is_system=True`` rows for this service that are not currently
        PAUSED/DELETED and whose ``name`` is absent from ``known_names`` (the
        handlers this deployment registered). Returns the affected task ids so the
        caller can also dequeue them from Redis.
        """
        conditions = [
            ScheduledTask.service_name == service_name,
            ScheduledTask.is_system.is_(True),
            ScheduledTask.status.not_in((TaskStatus.PAUSED, TaskStatus.DELETED)),
        ]
        if known_names:
            conditions.append(ScheduledTask.name.not_in(known_names))
        result = await self.db.execute(
            update(ScheduledTask)
            .where(*conditions)
            .values(status=TaskStatus.PAUSED, updated_by="system", updated_at=_utcnow())
            .returning(ScheduledTask.id)
        )
        ids = list(result.scalars().all())
        await self.db.commit()
        return ids

    async def create_task(
        self, values: Dict[str, Any], *, created_by: Optional[str] = None
    ) -> ScheduledTask:
        """Insert a DB-defined task and return the persisted row."""
        task = ScheduledTask(**values, created_by=created_by, updated_by=created_by)
        self.db.add(task)
        await self.db.commit()
        await self.db.refresh(task)
        return task

    async def update_task(
        self,
        task_id: uuid.UUID,
        values: Dict[str, Any],
        *,
        updated_by: Optional[str] = None,
    ) -> Optional[ScheduledTask]:
        """Partial update of a task; returns the refreshed row (or None)."""
        task = await self.get_task(task_id)
        if task is None:
            return None
        for key, value in values.items():
            setattr(task, key, value)
        task.updated_by = updated_by
        task.updated_at = _utcnow()
        await self.db.commit()
        await self.db.refresh(task)
        return task

    async def soft_delete(
        self, task_id: uuid.UUID, *, updated_by: Optional[str] = None
    ) -> Optional[ScheduledTask]:
        """Mark a task DELETED (kept for history); returns the row or None."""
        return await self.update_task(
            task_id, {"status": TaskStatus.DELETED}, updated_by=updated_by
        )

    async def set_schedule_state(
        self,
        task_id: uuid.UUID,
        *,
        next_run_at: Optional[datetime.datetime],
        current_retry: int,
        last_run_at: Optional[datetime.datetime] = None,
        status: Optional[TaskStatus] = None,
    ) -> None:
        """Update next_run_at + retry counter (+ optionally last_run_at/status).

        ``next_run_at`` is always written to match the value re-added to the
        ZSET, so the reconciler reload stays consistent with backoff delays.
        """
        values: Dict[str, Any] = {
            "next_run_at": next_run_at,
            "current_retry": current_retry,
            "updated_at": _utcnow(),
        }
        if last_run_at is not None:
            values["last_run_at"] = last_run_at
        if status is not None:
            values["status"] = status
        await self.db.execute(
            update(ScheduledTask).where(ScheduledTask.id == task_id).values(**values)
        )
        await self.db.commit()

    # --- scheduled_task_run -----------------------------------------------

    async def create_run(
        self,
        *,
        task_id: uuid.UUID,
        scheduled_for: Optional[datetime.datetime],
        attempt: int,
        instance_id: str,
        lease_expires_at: Optional[datetime.datetime] = None,
        meta: Optional[Dict[str, Any]] = None,
    ) -> Optional[ScheduledTaskRun]:
        """Open a RUNNING run row, deduplicating concurrent scheduled dispatch.

        For a scheduled occurrence (``scheduled_for`` set) the insert is guarded
        by the partial unique index on ``(task_id, scheduled_for)``: if another
        pod already opened the run, this returns ``None``. Ad-hoc runs
        (``scheduled_for IS NULL``) are exempt and always insert.
        """
        stmt = (
            pg_insert(ScheduledTaskRun)
            .values(
                task_id=task_id,
                scheduled_for=scheduled_for,
                attempt=attempt,
                status=RunStatus.RUNNING,
                started_at=_utcnow(),
                lease_expires_at=lease_expires_at,
                instance_id=instance_id,
                meta=meta or {},
            )
            .on_conflict_do_nothing(
                index_elements=["task_id", "scheduled_for"],
                index_where=ScheduledTaskRun.scheduled_for.is_not(None),
            )
            .returning(ScheduledTaskRun)
        )
        result = await self.db.execute(stmt)
        await self.db.commit()
        return result.scalars().first()

    async def renew_lease(
        self, run_id: uuid.UUID, lease_expires_at: datetime.datetime
    ) -> None:
        """Extend a run's heartbeat lease (only while it is still RUNNING)."""
        await self.db.execute(
            update(ScheduledTaskRun)
            .where(
                ScheduledTaskRun.id == run_id,
                ScheduledTaskRun.status == RunStatus.RUNNING,
            )
            .values(lease_expires_at=lease_expires_at)
        )
        await self.db.commit()

    async def finish_run(
        self,
        run_id: uuid.UUID,
        *,
        status: RunStatus,
        error: Optional[str] = None,
        output: Optional[Dict[str, Any]] = None,
        finished_at: Optional[datetime.datetime] = None,
        duration_ms: Optional[int] = None,
    ) -> None:
        values: Dict[str, Any] = {
            "status": status,
            "finished_at": finished_at or _utcnow(),
        }
        if error is not None:
            values["error"] = error
        if output is not None:
            values["output"] = output
        if duration_ms is not None:
            values["duration_ms"] = duration_ms
        await self.db.execute(
            update(ScheduledTaskRun).where(ScheduledTaskRun.id == run_id).values(**values)
        )
        await self.db.commit()

    async def complete_run_and_reschedule(
        self,
        *,
        run_id: Optional[uuid.UUID],
        output: Optional[Dict[str, Any]],
        duration_ms: Optional[int],
        task_id: uuid.UUID,
        next_run_at: Optional[datetime.datetime],
        current_retry: int,
        last_run_at: Optional[datetime.datetime] = None,
        status: Optional[TaskStatus] = None,
        consecutive_failures: Optional[int] = None,
    ) -> None:
        """Close a successful run and advance the task's schedule in one commit.

        Doing both writes in a single transaction means a crash can never leave a
        SUCCESS run with a stale ``next_run_at`` (which would re-run the same
        occurrence).
        """
        now = _utcnow()
        if run_id is not None:
            run_values: Dict[str, Any] = {
                "status": RunStatus.SUCCESS,
                "finished_at": now,
                "output": output or {},
            }
            if duration_ms is not None:
                run_values["duration_ms"] = duration_ms
            await self.db.execute(
                update(ScheduledTaskRun)
                .where(ScheduledTaskRun.id == run_id)
                .values(**run_values)
            )
        task_values: Dict[str, Any] = {
            "next_run_at": next_run_at,
            "current_retry": current_retry,
            "updated_at": now,
        }
        if last_run_at is not None:
            task_values["last_run_at"] = last_run_at
        if status is not None:
            task_values["status"] = status
        if consecutive_failures is not None:
            task_values["consecutive_failures"] = consecutive_failures
        await self.db.execute(
            update(ScheduledTask).where(ScheduledTask.id == task_id).values(**task_values)
        )
        await self.db.commit()

    async def fail_run_and_apply_retry(
        self,
        *,
        run_id: Optional[uuid.UUID],
        run_status: RunStatus,
        error: Optional[str],
        duration_ms: Optional[int],
        task_id: uuid.UUID,
        next_run_at: Optional[datetime.datetime],
        current_retry: int,
        last_run_at: Optional[datetime.datetime] = None,
        status: Optional[TaskStatus] = None,
        consecutive_failures: Optional[int] = None,
    ) -> None:
        """Close a failed/lost run and apply the retry decision in one commit."""
        now = _utcnow()
        if run_id is not None:
            run_values: Dict[str, Any] = {
                "status": run_status,
                "finished_at": now,
            }
            if error is not None:
                run_values["error"] = error
            if duration_ms is not None:
                run_values["duration_ms"] = duration_ms
            await self.db.execute(
                update(ScheduledTaskRun)
                .where(ScheduledTaskRun.id == run_id)
                .values(**run_values)
            )
        task_values: Dict[str, Any] = {
            "next_run_at": next_run_at,
            "current_retry": current_retry,
            "updated_at": now,
        }
        if last_run_at is not None:
            task_values["last_run_at"] = last_run_at
        if status is not None:
            task_values["status"] = status
        if consecutive_failures is not None:
            task_values["consecutive_failures"] = consecutive_failures
        await self.db.execute(
            update(ScheduledTask).where(ScheduledTask.id == task_id).values(**task_values)
        )
        await self.db.commit()

    async def get_run(self, run_id: uuid.UUID) -> Optional[ScheduledTaskRun]:
        """Fetch a single run by id (used to validate a terminate request)."""
        result = await self.db.execute(
            select(ScheduledTaskRun).where(ScheduledTaskRun.id == run_id)
        )
        return result.scalar_one_or_none()

    async def list_runs(
        self, task_id: uuid.UUID, *, skip: int = 0, limit: int = 100
    ) -> Tuple[List[ScheduledTaskRun], int]:
        """Paginated run history for a task, newest first. Returns ``(rows, total)``."""
        total = await self.db.scalar(
            select(func.count())
            .select_from(ScheduledTaskRun)
            .where(ScheduledTaskRun.task_id == task_id)
        )
        result = await self.db.execute(
            select(ScheduledTaskRun)
            .where(ScheduledTaskRun.task_id == task_id)
            .order_by(ScheduledTaskRun.started_at.desc().nullslast())
            .offset(skip)
            .limit(limit)
        )
        return list(result.scalars().all()), int(total or 0)

    async def delete_runs_older_than(self, cutoff: datetime.datetime) -> int:
        """Delete terminal run rows created before ``cutoff`` (retention pruning).

        Only finished runs (SUCCESS/FAILED/LOST) are removed; RUNNING rows are
        always kept so an in-flight execution is never dropped. Returns the
        number of rows deleted.
        """
        from sqlalchemy import delete as sql_delete

        result = await self.db.execute(
            sql_delete(ScheduledTaskRun).where(
                ScheduledTaskRun.created_at < cutoff,
                ScheduledTaskRun.status != RunStatus.RUNNING,
            )
        )
        await self.db.commit()
        return int(result.rowcount or 0)

    async def has_active_run(self, task_id: uuid.UUID) -> bool:
        """Whether the task currently has a RUNNING run (used by skip_if_running
        to avoid starting an occurrence that would overlap a prior one)."""
        result = await self.db.execute(
            select(ScheduledTaskRun.id)
            .where(
                ScheduledTaskRun.task_id == task_id,
                ScheduledTaskRun.status == RunStatus.RUNNING,
            )
            .limit(1)
        )
        return result.scalar_one_or_none() is not None

    async def running_task_ids(self) -> set:
        """Task ids that currently have a run in 'running' status.

        Used by the reconciler reload to avoid re-enqueuing a task that a pod is
        actively executing (which is absent from the ZSET while it runs).
        """
        result = await self.db.execute(
            select(ScheduledTaskRun.task_id)
            .where(ScheduledTaskRun.status == RunStatus.RUNNING)
            .distinct()
        )
        return set(result.scalars().all())

    async def find_stuck_runs(
        self,
        now: datetime.datetime,
        fallback_cutoff: Optional[datetime.datetime] = None,
    ) -> List[ScheduledTaskRun]:
        """RUNNING runs whose heartbeat lease has expired (crashed pod).

        ``fallback_cutoff`` covers legacy rows written before leases existed
        (``lease_expires_at IS NULL``): those are considered stuck if they started
        before the cutoff.
        """
        lease_expired = ScheduledTaskRun.lease_expires_at < now
        if fallback_cutoff is not None:
            condition = or_(
                ScheduledTaskRun.lease_expires_at.is_not(None) & lease_expired,
                ScheduledTaskRun.lease_expires_at.is_(None)
                & (ScheduledTaskRun.started_at < fallback_cutoff),
            )
        else:
            condition = ScheduledTaskRun.lease_expires_at.is_not(None) & lease_expired
        result = await self.db.execute(
            select(ScheduledTaskRun).where(
                ScheduledTaskRun.status == RunStatus.RUNNING,
                condition,
            )
        )
        return list(result.scalars().all())
