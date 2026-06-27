"""Tests for scheduling math: next-run computation and backoff."""

import datetime

from zeitq.schemas import ScheduleType
from zeitq.scheduling import (
    backoff_delay_seconds,
    compute_next_run,
    to_epoch_ms,
)

from conftest import make_task


def test_interval_next_run():
    after = datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)
    task = make_task(schedule_type=ScheduleType.INTERVAL, interval_seconds=120)
    assert compute_next_run(task, after=after) == after + datetime.timedelta(seconds=120)


def test_interval_is_fixed_rate_anchored_to_scheduled_for():
    scheduled_for = datetime.datetime(2026, 1, 1, 0, 0, 0, tzinfo=datetime.UTC)
    after = scheduled_for + datetime.timedelta(seconds=5)
    task = make_task(schedule_type=ScheduleType.INTERVAL, interval_seconds=120)
    nxt = compute_next_run(task, after=after, scheduled_for=scheduled_for)
    assert nxt == scheduled_for + datetime.timedelta(seconds=120)


def test_interval_catches_up_without_backfill():
    scheduled_for = datetime.datetime(2026, 1, 1, 0, 0, 0, tzinfo=datetime.UTC)
    after = scheduled_for + datetime.timedelta(seconds=500)
    task = make_task(schedule_type=ScheduleType.INTERVAL, interval_seconds=120)
    nxt = compute_next_run(task, after=after, scheduled_for=scheduled_for)
    assert nxt == scheduled_for + datetime.timedelta(seconds=600)
    assert nxt > after


def test_interval_backfill_returns_first_missed_slot():
    scheduled_for = datetime.datetime(2026, 1, 1, 0, 0, 0, tzinfo=datetime.UTC)
    after = scheduled_for + datetime.timedelta(seconds=500)
    task = make_task(schedule_type=ScheduleType.INTERVAL, interval_seconds=120)
    nxt = compute_next_run(task, after=after, scheduled_for=scheduled_for, backfill=True)
    assert nxt == scheduled_for + datetime.timedelta(seconds=120)
    assert nxt < after


def test_interval_without_seconds_returns_none():
    task = make_task(schedule_type=ScheduleType.INTERVAL, interval_seconds=None)
    assert compute_next_run(task) is None


def test_one_shot_returns_none():
    task = make_task(schedule_type=ScheduleType.ONE_SHOT, interval_seconds=None)
    assert compute_next_run(task) is None


def test_cron_next_run_is_future_and_utc():
    after = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=datetime.UTC)
    task = make_task(
        schedule_type=ScheduleType.CRON, cron_expression="*/5 * * * *", interval_seconds=None
    )
    nxt = compute_next_run(task, after=after)
    assert nxt == datetime.datetime(2026, 1, 1, 0, 5, tzinfo=datetime.UTC)


def test_cron_without_expression_returns_none():
    task = make_task(
        schedule_type=ScheduleType.CRON, cron_expression=None, interval_seconds=None
    )
    assert compute_next_run(task) is None


def test_backoff_is_exponential_with_jitter():
    for attempt, raw in [(1, 60), (2, 120), (3, 240)]:
        for _ in range(50):
            delay = backoff_delay_seconds(60, attempt)
            assert raw // 2 <= delay <= raw
    for _ in range(50):
        assert 30 <= backoff_delay_seconds(60, 0) <= 60


def test_backoff_respects_max_cap():
    for _ in range(50):
        delay = backoff_delay_seconds(60, 5, max_backoff_seconds=100)
        assert 50 <= delay <= 100


def test_to_epoch_ms_naive_treated_as_utc():
    dt = datetime.datetime(1970, 1, 1, 0, 0, 1)
    assert to_epoch_ms(dt) == 1000


def test_to_epoch_ms_aware():
    dt = datetime.datetime(1970, 1, 1, 0, 0, 0, tzinfo=datetime.UTC)
    assert to_epoch_ms(dt) == 0
