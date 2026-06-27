"""Tests for SchedulerService lifecycle (start/stop)."""

import asyncio

import pytest

from zeitq.cache import CacheService, InMemoryCache
from zeitq.config import ZeitqConfig
from zeitq.registry import SchedulerRegistry
from zeitq.service import SchedulerService

from conftest import FakeRepo, make_repo_factory


def make_config(enabled=True):
    return ZeitqConfig(
        enabled=enabled,
        service_name="svc",
        poll_interval_seconds=0.05,
        max_concurrency=5,
        lease_timeout_seconds=900,
    )


def make_service(enabled=True):
    return SchedulerService(
        make_config(enabled),
        cache_service=CacheService(InMemoryCache()),
        registry=SchedulerRegistry(),
        repo_factory=make_repo_factory(FakeRepo()),
    )


class TestLifecycle:
    async def test_start_and_stop(self):
        service = make_service(enabled=True)
        await service.start()
        assert service._started is True
        await asyncio.sleep(0.02)
        await service.stop(drain_timeout=2)
        assert service._started is False

    async def test_disabled_does_not_start(self):
        service = make_service(enabled=False)
        await service.start()
        assert service._started is False
        await service.stop()

    async def test_start_is_idempotent(self):
        service = make_service(enabled=True)
        await service.start()
        first_task = service._listener_task
        await service.start()
        assert service._listener_task is first_task
        await service.stop(drain_timeout=2)

    async def test_stop_without_start(self):
        service = make_service(enabled=True)
        await service.stop()
        assert service._started is False

    async def test_start_bootstraps_system_task(self):
        registry = SchedulerRegistry()

        @registry.task(name="sys.tick", interval_seconds=300, is_system=True)
        def tick():
            return 1

        repo = FakeRepo()
        service = SchedulerService(
            make_config(True),
            cache_service=CacheService(InMemoryCache()),
            registry=registry,
            repo_factory=make_repo_factory(repo),
        )
        await service.start()
        await service.stop(drain_timeout=2)
        assert any(u["name"] == "sys.tick" for u in repo.upserts)

    async def test_prune_orphaned_system_tasks_pauses_and_dequeues(self):
        from zeitq.schemas import TaskStatus
        from conftest import make_task

        registry = SchedulerRegistry()

        @registry.task(name="sys.keep", interval_seconds=300, is_system=True)
        def keep():
            return 1

        repo = FakeRepo()
        orphan = make_task(handler_name="sys.gone", name="sys.gone", interval_seconds=300)
        orphan.is_system = True
        kept = make_task(handler_name="sys.keep", name="sys.keep", interval_seconds=300)
        kept.is_system = True
        repo.add_task(orphan)
        repo.add_task(kept)

        service = SchedulerService(
            make_config(True),
            cache_service=CacheService(InMemoryCache()),
            registry=registry,
            repo_factory=make_repo_factory(repo),
        )
        await service.queue.enqueue(str(orphan.id), orphan.next_run_at)
        await service._prune_orphaned_system_tasks()

        assert orphan.status == TaskStatus.PAUSED
        assert kept.status == TaskStatus.ACTIVE
        assert await service.queue.size() == 0
