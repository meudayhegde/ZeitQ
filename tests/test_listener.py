"""Tests for the TaskListener drain + sleep computation."""

import datetime

import pytest

from zeitq.engine import TaskListener, _SATURATED_SLEEP_SECONDS


def utcnow():
    return datetime.datetime.now(datetime.UTC)


class StubExecutor:
    def __init__(self, inflight=0):
        self._inflight = inflight
        self.submitted = []

    @property
    def inflight_count(self):
        return self._inflight

    def submit(self, task_id):
        self.submitted.append(task_id)


def make_listener(queue, executor, safety_interval=120.0, max_concurrency=5):
    listener = TaskListener(
        queue=queue,
        executor=executor,
        safety_interval_seconds=safety_interval,
        max_concurrency=max_concurrency,
    )
    listener._running = True
    return listener


class TestDrain:
    async def test_drains_all_due_tasks(self, queue):
        past = utcnow() - datetime.timedelta(seconds=5)
        await queue.enqueue("a", past)
        await queue.enqueue("b", past)
        executor = StubExecutor()
        listener = make_listener(queue, executor)

        saturated = await listener._drain_due()
        assert saturated is False
        assert set(executor.submitted) == {"a", "b"}
        assert await queue.size() == 0

    async def test_does_not_drain_future_tasks(self, queue):
        await queue.enqueue("later", utcnow() + datetime.timedelta(seconds=100))
        executor = StubExecutor()
        listener = make_listener(queue, executor)

        await listener._drain_due()
        assert executor.submitted == []
        assert await queue.size() == 1

    async def test_backpressure_when_saturated(self, queue):
        await queue.enqueue("a", utcnow() - datetime.timedelta(seconds=5))
        executor = StubExecutor(inflight=5)
        listener = make_listener(queue, executor, max_concurrency=5)

        saturated = await listener._drain_due()
        assert saturated is True
        assert executor.submitted == []
        assert await queue.size() == 1


class TestComputeSleep:
    async def test_empty_queue_uses_safety_interval(self, queue):
        listener = make_listener(queue, StubExecutor(), safety_interval=42.0)
        assert await listener._compute_sleep(False) == 42.0

    async def test_saturated_uses_short_sleep(self, queue):
        listener = make_listener(queue, StubExecutor())
        assert await listener._compute_sleep(True) == _SATURATED_SLEEP_SECONDS

    async def test_future_task_capped_by_safety_interval(self, queue):
        await queue.enqueue("a", utcnow() + datetime.timedelta(seconds=1000))
        listener = make_listener(queue, StubExecutor(), safety_interval=30.0)
        assert await listener._compute_sleep(False) == 30.0

    async def test_near_future_task_returns_delay(self, queue):
        await queue.enqueue("a", utcnow() + datetime.timedelta(seconds=5))
        listener = make_listener(queue, StubExecutor(), safety_interval=120.0)
        sleep = await listener._compute_sleep(False)
        assert 0 < sleep <= 5.5

    async def test_due_task_returns_zero(self, queue):
        await queue.enqueue("a", utcnow() - datetime.timedelta(seconds=5))
        listener = make_listener(queue, StubExecutor())
        assert await listener._compute_sleep(False) == 0.0
