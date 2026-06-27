"""Tests for the handler registry and @task decorator."""

import pytest

from zeitq.schemas import ScheduleType
from zeitq.registry import SchedulerRegistry


@pytest.fixture
def registry():
    return SchedulerRegistry()


class TestRegistration:
    def test_registers_sync_handler(self, registry):
        @registry.task(name="t1", cron="* * * * *")
        def handler():
            return 1

        h = registry.get("t1")
        assert h is not None
        assert h.is_async is False
        assert h.schedule_type == ScheduleType.CRON
        assert h.cron_expression == "* * * * *"

    def test_registers_async_handler(self, registry):
        @registry.task(name="t2", interval_seconds=30)
        async def handler():
            return 1

        h = registry.get("t2")
        assert h.is_async is True
        assert h.schedule_type == ScheduleType.INTERVAL
        assert h.interval_seconds == 30

    def test_one_shot(self, registry):
        @registry.task(name="t3", one_shot=True)
        def handler():
            return 1

        assert registry.get("t3").schedule_type == ScheduleType.ONE_SHOT

    def test_default_name_uses_qualname(self, registry):
        @registry.task(cron="* * * * *")
        def some_handler():
            return 1

        names = [h.name for h in registry.all()]
        assert any("some_handler" in n for n in names)

    def test_plain_handler_without_schedule_allowed(self, registry):
        @registry.task(name="plain")
        def handler():
            return 1

        assert registry.get("plain").schedule_type is None

    def test_system_handler_requires_schedule(self, registry):
        with pytest.raises(ValueError, match="must define a schedule"):

            @registry.task(name="bad", is_system=True)
            def handler():
                return 1

    def test_multiple_schedules_rejected(self, registry):
        with pytest.raises(ValueError, match="only one of"):

            @registry.task(name="bad2", cron="* * * * *", interval_seconds=10)
            def handler():
                return 1

    def test_system_handlers_filter(self, registry):
        @registry.task(name="sys1", cron="* * * * *", is_system=True)
        def a():
            return 1

        @registry.task(name="plain1")
        def b():
            return 1

        system = registry.system_handlers()
        assert [h.name for h in system] == ["sys1"]

    def test_clear(self, registry):
        @registry.task(name="x", cron="* * * * *")
        def a():
            return 1

        registry.clear()
        assert registry.all() == []


class TestValidation:
    def test_large_execution_timeout_allowed_at_registration(self, registry):
        # Behavior change vs the host app: the lease-vs-timeout check is no longer
        # enforced at decoration time (no config at import). It is surfaced as a
        # warning from SchedulerService.start(), so registration must not raise.
        @registry.task(
            name="long",
            interval_seconds=60,
            execution_timeout_seconds=10_000,
        )
        def handler():
            return 1

        assert registry.get("long").execution_timeout_seconds == 10_000

    def test_invalid_timezone_rejected(self, registry):
        with pytest.raises(ValueError, match="invalid timezone"):

            @registry.task(name="bad_tz", cron="* * * * *", timezone="Mars/Phobos")
            def handler():
                return 1

    def test_valid_timezone_allowed(self, registry):
        @registry.task(name="good_tz", cron="* * * * *", timezone="America/New_York")
        def handler():
            return 1

        assert registry.get("good_tz").timezone == "America/New_York"

    def test_new_fields_defaults_and_passthrough(self, registry):
        @registry.task(
            name="cfg",
            interval_seconds=60,
            max_consecutive_failures=5,
            skip_if_running=True,
            backfill_missed=True,
        )
        def handler():
            return 1

        h = registry.get("cfg")
        assert h.max_consecutive_failures == 5
        assert h.skip_if_running is True
        assert h.backfill_missed is True

    def test_new_fields_default_off(self, registry):
        @registry.task(name="defaults", interval_seconds=60)
        def handler():
            return 1

        h = registry.get("defaults")
        assert h.max_consecutive_failures is None
        assert h.skip_if_running is False
        assert h.backfill_missed is False


class TestIsolate:
    def test_isolate_sync_handler_allowed(self, registry):
        @registry.task(name="iso_sync", interval_seconds=10, isolate=True)
        def handler():
            return 1

        assert registry.get("iso_sync").isolate is True

    def test_isolate_async_handler_rejected(self, registry):
        with pytest.raises(ValueError, match="isolate=True is sync-only"):

            @registry.task(name="iso_async", interval_seconds=10, isolate=True)
            async def handler():
                return 1

    def test_default_handler_not_isolated(self, registry):
        @registry.task(name="plain_iso", cron="* * * * *")
        def handler():
            return 1

        assert registry.get("plain_iso").isolate is False
