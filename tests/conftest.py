"""Shared fixtures for the scheduler unit tests.

Uses lightweight ``SimpleNamespace`` stand-ins for the ORM rows and an in-memory
async fake repository, so tests never need a real Postgres/Redis. The cache
layer uses the real ``InMemoryCache`` (which emulates ZSETs + pub/sub).
"""

import datetime
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace

_UNSET = object()

import pytest

from zeitq.cache import CacheService, InMemoryCache
from zeitq.schemas import RunStatus, ScheduleType, TaskStatus
from zeitq.queue import TaskQueue


def utcnow():
    return datetime.datetime.now(datetime.UTC)


def make_task(
    *,
    handler_name="h",
    name=None,
    schedule_type=ScheduleType.INTERVAL,
    interval_seconds=60,
    cron_expression=None,
    timezone="UTC",
    next_run_at=_UNSET,
    status=TaskStatus.ACTIVE,
    max_retries=3,
    retry_backoff_base_seconds=1,
    current_retry=0,
    consecutive_failures=0,
    max_consecutive_failures=None,
    skip_if_running=False,
    backfill_missed=False,
    execution_timeout_seconds=None,
    payload=None,
    log_runs=True,
    created_by=None,
    updated_by=None,
):
    if next_run_at is _UNSET:
        next_run_at = utcnow()
    now = utcnow()
    return SimpleNamespace(
        id=uuid.uuid4(),
        name=name or handler_name,
        handler_name=handler_name,
        service_name="svc",
        schedule_type=schedule_type,
        cron_expression=cron_expression,
        interval_seconds=interval_seconds,
        timezone=timezone,
        next_run_at=next_run_at,
        last_run_at=None,
        status=status,
        max_retries=max_retries,
        retry_backoff_base_seconds=retry_backoff_base_seconds,
        current_retry=current_retry,
        consecutive_failures=consecutive_failures,
        max_consecutive_failures=max_consecutive_failures,
        skip_if_running=skip_if_running,
        backfill_missed=backfill_missed,
        execution_timeout_seconds=execution_timeout_seconds,
        payload=payload or {},
        is_system=False,
        log_runs=log_runs,
        meta={},
        created_by=created_by,
        updated_by=updated_by,
        created_at=now,
        updated_at=now,
    )


def make_repo_factory(repo):
    """Build a repo factory (async context manager) yielding a shared fake repo."""

    @asynccontextmanager
    async def factory():
        yield repo

    return factory


class FakeRepo:
    """In-memory async stand-in for ScheduledTaskRepository."""

    def __init__(self):
        self.tasks = {}
        self.runs = {}
        self.upserts = []

    def add_task(self, task):
        self.tasks[task.id] = task
        return task

    async def get_task(self, task_id):
        return self.tasks.get(task_id)

    async def list_active_tasks(self, service_name):
        return [
            t
            for t in self.tasks.values()
            if t.status == TaskStatus.ACTIVE and t.next_run_at is not None
        ]

    async def list_due_tasks(self, service_name, horizon):
        return [
            t
            for t in self.tasks.values()
            if t.status == TaskStatus.ACTIVE
            and t.next_run_at is not None
            and t.next_run_at <= horizon
        ]

    async def list_tasks(self, *, service_name=None, status=None, skip=0, limit=100):
        rows = list(self.tasks.values())
        if service_name is not None:
            rows = [t for t in rows if t.service_name == service_name]
        if status is not None:
            rows = [t for t in rows if t.status == status]
        else:
            rows = [t for t in rows if t.status != TaskStatus.DELETED]
        total = len(rows)
        return rows[skip : skip + limit], total

    async def list_runs(self, task_id, *, skip=0, limit=100):
        rows = [r for r in self.runs.values() if r.task_id == task_id]
        total = len(rows)
        return rows[skip : skip + limit], total

    async def get_run(self, run_id):
        return self.runs.get(run_id)

    async def create_task(self, values, *, created_by=None):
        task = SimpleNamespace(
            id=uuid.uuid4(),
            last_run_at=None,
            current_retry=0,
            is_system=False,
            created_by=created_by,
            updated_by=created_by,
            created_at=utcnow(),
            updated_at=utcnow(),
            **values,
        )
        self.tasks[task.id] = task
        return task

    async def update_task(self, task_id, values, *, updated_by=None):
        task = self.tasks.get(task_id)
        if task is None:
            return None
        for key, value in values.items():
            setattr(task, key, value)
        task.updated_by = updated_by
        task.updated_at = utcnow()
        return task

    async def soft_delete(self, task_id, *, updated_by=None):
        return await self.update_task(
            task_id, {"status": TaskStatus.DELETED}, updated_by=updated_by
        )

    async def upsert_system_task(self, **kwargs):
        self.upserts.append(kwargs)

    async def set_schedule_state(
        self, task_id, *, next_run_at, current_retry, last_run_at=None, status=None
    ):
        task = self.tasks.get(task_id)
        if task is None:
            return
        task.next_run_at = next_run_at
        task.current_retry = current_retry
        if last_run_at is not None:
            task.last_run_at = last_run_at
        if status is not None:
            task.status = status

    def _apply_task_state(
        self,
        task_id,
        *,
        next_run_at,
        current_retry,
        last_run_at=None,
        status=None,
        consecutive_failures=None,
    ):
        task = self.tasks.get(task_id)
        if task is None:
            return
        task.next_run_at = next_run_at
        task.current_retry = current_retry
        if last_run_at is not None:
            task.last_run_at = last_run_at
        if status is not None:
            task.status = status
        if consecutive_failures is not None:
            task.consecutive_failures = consecutive_failures

    async def create_run(
        self,
        *,
        task_id,
        scheduled_for,
        attempt,
        instance_id,
        lease_expires_at=None,
        meta=None,
    ):
        # Mirror the partial unique index on (task_id, scheduled_for): a second
        # insert for the same scheduled occurrence is a no-op (returns None).
        if scheduled_for is not None:
            for existing in self.runs.values():
                if (
                    existing.task_id == task_id
                    and existing.scheduled_for == scheduled_for
                ):
                    return None
        run = SimpleNamespace(
            id=uuid.uuid4(),
            task_id=task_id,
            scheduled_for=scheduled_for,
            attempt=attempt,
            instance_id=instance_id,
            status=RunStatus.RUNNING,
            started_at=utcnow(),
            finished_at=None,
            duration_ms=None,
            lease_expires_at=lease_expires_at,
            error=None,
            output={},
            meta=meta or {},
            created_at=utcnow(),
        )
        self.runs[run.id] = run
        return run

    async def renew_lease(self, run_id, lease_expires_at):
        run = self.runs.get(run_id)
        if run is not None and run.status == RunStatus.RUNNING:
            run.lease_expires_at = lease_expires_at

    async def finish_run(
        self, run_id, *, status, error=None, output=None, finished_at=None, duration_ms=None
    ):
        run = self.runs.get(run_id)
        if run is None:
            return
        run.status = status
        run.finished_at = finished_at or utcnow()
        if error is not None:
            run.error = error
        if output is not None:
            run.output = output
        if duration_ms is not None:
            run.duration_ms = duration_ms

    async def complete_run_and_reschedule(
        self,
        *,
        run_id,
        output,
        duration_ms,
        task_id,
        next_run_at,
        current_retry,
        last_run_at=None,
        status=None,
        consecutive_failures=None,
    ):
        if run_id is not None:
            await self.finish_run(
                run_id,
                status=RunStatus.SUCCESS,
                output=output or {},
                duration_ms=duration_ms,
            )
        self._apply_task_state(
            task_id,
            next_run_at=next_run_at,
            current_retry=current_retry,
            last_run_at=last_run_at,
            status=status,
            consecutive_failures=consecutive_failures,
        )

    async def fail_run_and_apply_retry(
        self,
        *,
        run_id,
        run_status,
        error,
        duration_ms,
        task_id,
        next_run_at,
        current_retry,
        last_run_at=None,
        status=None,
        consecutive_failures=None,
    ):
        if run_id is not None:
            await self.finish_run(
                run_id, status=run_status, error=error, duration_ms=duration_ms
            )
        self._apply_task_state(
            task_id,
            next_run_at=next_run_at,
            current_retry=current_retry,
            last_run_at=last_run_at,
            status=status,
            consecutive_failures=consecutive_failures,
        )

    async def running_task_ids(self):
        return {r.task_id for r in self.runs.values() if r.status == RunStatus.RUNNING}

    async def has_active_run(self, task_id):
        return any(
            r.task_id == task_id and r.status == RunStatus.RUNNING
            for r in self.runs.values()
        )

    async def pause_orphaned_system_tasks(self, service_name, known_names):
        orphaned = []
        for t in self.tasks.values():
            if (
                getattr(t, "is_system", False)
                and t.service_name == service_name
                and t.status not in (TaskStatus.PAUSED, TaskStatus.DELETED)
                and t.name not in known_names
            ):
                t.status = TaskStatus.PAUSED
                orphaned.append(t.id)
        return orphaned

    async def delete_runs_older_than(self, cutoff):
        to_delete = [
            rid
            for rid, r in self.runs.items()
            if r.status != RunStatus.RUNNING
            and getattr(r, "created_at", None) is not None
            and r.created_at < cutoff
        ]
        for rid in to_delete:
            del self.runs[rid]
        return len(to_delete)

    async def find_stuck_runs(self, now, fallback_cutoff=None):
        stuck = []
        for r in self.runs.values():
            if r.status != RunStatus.RUNNING:
                continue
            lease = getattr(r, "lease_expires_at", None)
            if lease is not None:
                if lease < now:
                    stuck.append(r)
            elif fallback_cutoff is not None and r.started_at < fallback_cutoff:
                stuck.append(r)
        return stuck


@pytest.fixture
def repo():
    return FakeRepo()


@pytest.fixture
def repo_factory(repo):
    return make_repo_factory(repo)


@pytest.fixture
def queue():
    return TaskQueue(CacheService(InMemoryCache()), "svc")
