"""Tests for system-task bootstrap."""

import datetime

import pytest

from zeitq.schemas import ScheduleType
from zeitq.engine import bootstrap_system_tasks, _initial_next_run
from zeitq.registry import SchedulerRegistry, TaskHandler

from conftest import make_repo_factory


def utcnow():
    return datetime.datetime.now(datetime.UTC)


class TestInitialNextRun:
    def test_interval(self):
        h = TaskHandler(
            name="i", func=lambda: None, is_async=False,
            schedule_type=ScheduleType.INTERVAL, interval_seconds=300,
        )
        nxt = _initial_next_run(h)
        assert nxt > utcnow() + datetime.timedelta(seconds=290)

    def test_cron(self):
        h = TaskHandler(
            name="c", func=lambda: None, is_async=False,
            schedule_type=ScheduleType.CRON, cron_expression="*/5 * * * *",
        )
        assert _initial_next_run(h) > utcnow()

    def test_one_shot_is_now(self):
        h = TaskHandler(
            name="o", func=lambda: None, is_async=False,
            schedule_type=ScheduleType.ONE_SHOT,
        )
        nxt = _initial_next_run(h)
        assert abs((nxt - utcnow()).total_seconds()) < 5


class TestBootstrap:
    async def test_upserts_only_system_handlers(self, repo):
        reg = SchedulerRegistry()

        @reg.task(name="sys.cron", cron="*/5 * * * *", is_system=True)
        def a():
            return 1

        @reg.task(name="sys.interval", interval_seconds=120, is_system=True)
        async def b():
            return 1

        @reg.task(name="plain")
        def c():
            return 1

        count = await bootstrap_system_tasks(make_repo_factory(repo), reg, "svc")
        assert count == 2
        names = {u["name"] for u in repo.upserts}
        assert names == {"sys.cron", "sys.interval"}
        for u in repo.upserts:
            assert u["service_name"] == "svc"
            assert u["next_run_at"] is not None
            assert u["log_runs"] is True

    async def test_log_runs_flag_propagates(self, repo):
        reg = SchedulerRegistry()

        @reg.task(name="sys.quiet", interval_seconds=60, is_system=True, log_runs=False)
        def quiet():
            return 1

        await bootstrap_system_tasks(make_repo_factory(repo), reg, "svc")
        assert repo.upserts[0]["log_runs"] is False

    async def test_no_system_tasks(self, repo):
        reg = SchedulerRegistry()

        @reg.task(name="plain")
        def c():
            return 1

        assert await bootstrap_system_tasks(make_repo_factory(repo), reg, "svc") == 0
        assert repo.upserts == []
