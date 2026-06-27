"""Tests for ScheduledTaskManagementService: CRUD + Redis sync + trigger."""

import uuid

import pytest

from zeitq.config import default_config
from zeitq.exceptions import (
    HandlerNotRegisteredError,
    QueueUnavailableError,
    RunNotFoundError,
    RunNotRunningError,
    ScheduleValidationError,
    TaskNotFoundError,
    TaskNotTerminableError,
)
from zeitq.management import ScheduledTaskManagementService
from zeitq.queue import ADHOC_SUFFIX
from zeitq.registry import SchedulerRegistry
from zeitq.schemas import (
    CreateScheduledTaskSchema,
    RunStatus,
    ScheduleType,
    TaskStatus,
    UpdateScheduledTaskSchema,
)

from conftest import make_task


@pytest.fixture
def registry():
    reg = SchedulerRegistry()

    @reg.task(name="known")
    def known():
        return 1

    @reg.task(name="known_async")
    async def known_async():
        return 1

    @reg.task(name="known_isolate", isolate=True)
    def known_isolate():
        return 1

    return reg


@pytest.fixture
def service(repo, registry, queue):
    svc = ScheduledTaskManagementService(
        db=None, registry=registry, queue=queue, service_name="svc"
    )
    svc.repo = repo
    return svc


class TestCreate:
    async def test_create_interval_enqueues(self, service, repo, queue):
        data = CreateScheduledTaskSchema(
            name="t1",
            handler_name="known",
            schedule_type=ScheduleType.INTERVAL,
            interval_seconds=60,
        )
        result = await service.create_task(data, actor="alice@x.io")
        assert result.created_by == "alice@x.io"
        assert result.status == TaskStatus.ACTIVE
        assert await queue.size() == 1

    async def test_create_unknown_handler_rejected(self, service):
        data = CreateScheduledTaskSchema(
            name="t1",
            handler_name="nope",
            schedule_type=ScheduleType.INTERVAL,
            interval_seconds=60,
        )
        with pytest.raises(HandlerNotRegisteredError):
            await service.create_task(data)

    async def test_create_invalid_cron_rejected(self, service):
        data = CreateScheduledTaskSchema(
            name="t1",
            handler_name="known",
            schedule_type=ScheduleType.CRON,
            cron_expression="not a cron",
        )
        with pytest.raises(ScheduleValidationError):
            await service.create_task(data)

    async def test_create_interval_requires_positive_seconds(self, service):
        data = CreateScheduledTaskSchema(
            name="t1",
            handler_name="known",
            schedule_type=ScheduleType.INTERVAL,
            interval_seconds=0,
        )
        with pytest.raises(ScheduleValidationError):
            await service.create_task(data)

    async def test_create_one_shot_runs_now(self, service, queue):
        data = CreateScheduledTaskSchema(
            name="once",
            handler_name="known",
            schedule_type=ScheduleType.ONE_SHOT,
        )
        result = await service.create_task(data)
        assert result.next_run_at is not None
        assert await queue.size() == 1

    async def test_create_rejects_timeout_at_or_above_lease(self, service):
        data = CreateScheduledTaskSchema(
            name="t1",
            handler_name="known",
            schedule_type=ScheduleType.INTERVAL,
            interval_seconds=60,
            execution_timeout_seconds=default_config.lease_timeout_seconds + 1,
        )
        with pytest.raises(ScheduleValidationError):
            await service.create_task(data)

    async def test_create_rejects_invalid_timezone(self, service):
        data = CreateScheduledTaskSchema(
            name="t1",
            handler_name="known",
            schedule_type=ScheduleType.CRON,
            cron_expression="*/5 * * * *",
            timezone="Mars/Phobos",
        )
        with pytest.raises(ScheduleValidationError):
            await service.create_task(data)

    async def test_create_accepts_valid_timezone(self, service, queue):
        data = CreateScheduledTaskSchema(
            name="t1",
            handler_name="known",
            schedule_type=ScheduleType.CRON,
            cron_expression="*/5 * * * *",
            timezone="America/New_York",
        )
        result = await service.create_task(data)
        assert result.timezone == "America/New_York"


class TestReads:
    async def test_list_excludes_deleted(self, service, repo):
        repo.add_task(make_task(handler_name="known", name="a"))
        repo.add_task(make_task(handler_name="known", name="b", status=TaskStatus.DELETED))
        result = await service.list_tasks()
        assert result.total == 1
        assert result.tasks[0].name == "a"

    async def test_get_missing_raises_404(self, service):
        with pytest.raises(TaskNotFoundError):
            await service.get_task(uuid.uuid4())

    async def test_get_deleted_raises_404(self, service, repo):
        task = repo.add_task(make_task(handler_name="known", status=TaskStatus.DELETED))
        with pytest.raises(TaskNotFoundError):
            await service.get_task(task.id)

    async def test_list_runs(self, service, repo):
        task = repo.add_task(make_task(handler_name="known"))
        await repo.create_run(
            task_id=task.id, scheduled_for=None, attempt=1, instance_id="pod"
        )
        result = await service.list_runs(task.id)
        assert result.total == 1


class TestUpdate:
    async def test_pause_dequeues(self, service, repo, queue):
        task = repo.add_task(make_task(handler_name="known"))
        await queue.enqueue(str(task.id), task.next_run_at)
        result = await service.update_task(
            task.id, UpdateScheduledTaskSchema(status=TaskStatus.PAUSED), actor="bob@x.io"
        )
        assert result.status == TaskStatus.PAUSED
        assert result.updated_by == "bob@x.io"
        assert await queue.size() == 0

    async def test_resume_recomputes_and_enqueues(self, service, repo, queue):
        task = repo.add_task(
            make_task(handler_name="known", status=TaskStatus.PAUSED, interval_seconds=60)
        )
        result = await service.update_task(
            task.id, UpdateScheduledTaskSchema(status=TaskStatus.ACTIVE)
        )
        assert result.status == TaskStatus.ACTIVE
        assert result.next_run_at is not None
        assert await queue.size() == 1

    async def test_schedule_change_revalidated(self, service, repo):
        task = repo.add_task(make_task(handler_name="known"))
        with pytest.raises(ScheduleValidationError):
            await service.update_task(
                task.id,
                UpdateScheduledTaskSchema(
                    schedule_type=ScheduleType.CRON, cron_expression="bad"
                ),
            )

    async def test_update_missing_raises_404(self, service):
        with pytest.raises(TaskNotFoundError):
            await service.update_task(uuid.uuid4(), UpdateScheduledTaskSchema(name="x"))

    async def test_update_rejects_invalid_timezone(self, service, repo):
        task = repo.add_task(make_task(handler_name="known"))
        with pytest.raises(ScheduleValidationError):
            await service.update_task(
                task.id, UpdateScheduledTaskSchema(timezone="Mars/Phobos")
            )


class TestDelete:
    async def test_delete_soft_deletes_and_dequeues(self, service, repo, queue):
        task = repo.add_task(make_task(handler_name="known"))
        await queue.enqueue(str(task.id), task.next_run_at)
        result = await service.delete_task(task.id, actor="carol@x.io")
        assert result.status == TaskStatus.DELETED
        assert await queue.size() == 0

    async def test_delete_missing_raises_404(self, service):
        with pytest.raises(TaskNotFoundError):
            await service.delete_task(uuid.uuid4())


class TestTrigger:
    async def test_trigger_enqueues_adhoc(self, service, repo, queue):
        task = repo.add_task(make_task(handler_name="known"))
        await service.trigger_task(task.id)
        member, _ = await queue.peek_min()
        assert member == f"{task.id}{ADHOC_SUFFIX}"

    async def test_trigger_missing_raises_404(self, service):
        with pytest.raises(TaskNotFoundError):
            await service.trigger_task(uuid.uuid4())

    async def test_trigger_without_queue_raises_503(self, repo, registry):
        svc = ScheduledTaskManagementService(
            db=None, registry=registry, queue=None, service_name="svc"
        )
        svc.repo = repo
        task = repo.add_task(make_task(handler_name="known"))
        with pytest.raises(QueueUnavailableError):
            await svc.trigger_task(task.id)


class TestTerminate:
    async def _running_run(self, repo, handler_name):
        task = repo.add_task(make_task(handler_name=handler_name))
        run = await repo.create_run(
            task_id=task.id, scheduled_for=None, attempt=1, instance_id="pod"
        )
        return task, run

    @staticmethod
    def _spy_publish(queue, monkeypatch):
        published = []

        async def fake_publish(run_id):
            published.append(run_id)
            return 1

        monkeypatch.setattr(queue, "publish_terminate", fake_publish)
        return published

    async def test_terminate_async_publishes(self, service, repo, queue, monkeypatch):
        published = self._spy_publish(queue, monkeypatch)
        task, run = await self._running_run(repo, "known_async")

        result = await service.terminate_run(task.id, run.id)
        assert result == {"run_id": str(run.id), "requested": True}
        assert published == [str(run.id)]

    async def test_terminate_isolate_publishes(self, service, repo, queue, monkeypatch):
        published = self._spy_publish(queue, monkeypatch)
        task, run = await self._running_run(repo, "known_isolate")

        await service.terminate_run(task.id, run.id)
        assert published == [str(run.id)]

    async def test_terminate_sync_handler_rejected_409(self, service, repo):
        task, run = await self._running_run(repo, "known")
        with pytest.raises(TaskNotTerminableError):
            await service.terminate_run(task.id, run.id)

    async def test_terminate_missing_task_404(self, service):
        with pytest.raises(TaskNotFoundError):
            await service.terminate_run(uuid.uuid4(), uuid.uuid4())

    async def test_terminate_missing_run_404(self, service, repo):
        task = repo.add_task(make_task(handler_name="known_async"))
        with pytest.raises(RunNotFoundError):
            await service.terminate_run(task.id, uuid.uuid4())

    async def test_terminate_non_running_run_409(self, service, repo):
        task, run = await self._running_run(repo, "known_async")
        await repo.finish_run(run.id, status=RunStatus.SUCCESS)
        with pytest.raises(RunNotRunningError):
            await service.terminate_run(task.id, run.id)

    async def test_terminate_run_of_other_task_404(self, service, repo):
        task_a, run_a = await self._running_run(repo, "known_async")
        task_b = repo.add_task(make_task(handler_name="known_async"))
        with pytest.raises(RunNotFoundError):
            await service.terminate_run(task_b.id, run_a.id)

    async def test_terminate_without_queue_raises_503(self, repo, registry):
        svc = ScheduledTaskManagementService(
            db=None, registry=registry, queue=None, service_name="svc"
        )
        svc.repo = repo
        task = repo.add_task(make_task(handler_name="known_async"))
        run = await repo.create_run(
            task_id=task.id, scheduled_for=None, attempt=1, instance_id="pod"
        )
        with pytest.raises(QueueUnavailableError):
            await svc.terminate_run(task.id, run.id)
