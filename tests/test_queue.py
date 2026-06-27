"""Tests for the TaskQueue wrapper + wake signalling."""

import asyncio
import contextlib
import datetime

import pytest

from zeitq.cache import CacheService, InMemoryCache
from zeitq.queue import (
    ADHOC_SUFFIX,
    TaskQueue,
    parse_member,
    terminate_channel_name,
    wake_channel_name,
)
from zeitq.scheduling import to_epoch_ms


def utcnow():
    return datetime.datetime.now(datetime.UTC)


class TestParseMember:
    def test_scheduled_member(self):
        assert parse_member("abc") == ("abc", False)

    def test_adhoc_member(self):
        assert parse_member(f"abc{ADHOC_SUFFIX}") == ("abc", True)


class TestQueue:
    async def test_enqueue_and_peek(self, queue):
        when = utcnow()
        await queue.enqueue("task-1", when)
        member, score = await queue.peek_min()
        assert member == "task-1"
        assert score == float(to_epoch_ms(when))

    async def test_enqueue_sets_wake(self, queue):
        queue.clear_wake()
        await queue.enqueue("task-1", utcnow())
        assert await queue.wait_wake(0.01) is True

    async def test_pop_due(self, queue):
        past = utcnow() - datetime.timedelta(seconds=10)
        future = utcnow() + datetime.timedelta(seconds=100)
        await queue.enqueue("due", past)
        await queue.enqueue("later", future)
        now_ms = int(utcnow().timestamp() * 1000)
        popped = await queue.pop_due(now_ms, limit=10)
        assert popped == ["due"]
        assert await queue.size() == 1

    async def test_remove(self, queue):
        await queue.enqueue("task-1", utcnow())
        assert await queue.remove("task-1") == 1
        assert await queue.size() == 0

    async def test_enqueue_adhoc_uses_distinct_member(self, queue):
        await queue.enqueue("task-1", utcnow() + datetime.timedelta(seconds=100))
        await queue.enqueue_adhoc("task-1")
        assert await queue.size() == 2
        member, _ = await queue.peek_min()
        assert member == f"task-1{ADHOC_SUFFIX}"

    async def test_enqueue_adhoc_sets_wake(self, queue):
        queue.clear_wake()
        await queue.enqueue_adhoc("task-1")
        assert await queue.wait_wake(0.01) is True

    async def test_wait_wake_times_out(self, queue):
        queue.clear_wake()
        assert await queue.wait_wake(0.01) is False

    async def test_clear_wake(self, queue):
        queue.wake()
        queue.clear_wake()
        assert await queue.wait_wake(0.01) is False


class TestRunningRegistry:
    async def test_mark_and_is_running(self, queue):
        lease = utcnow() + datetime.timedelta(seconds=60)
        await queue.mark_running("task-1", lease)
        now_ms = int(utcnow().timestamp() * 1000)
        assert await queue.is_running("task-1", now_ms) is True
        assert await queue.is_running("other", now_ms) is False

    async def test_running_ids(self, queue):
        lease = utcnow() + datetime.timedelta(seconds=60)
        await queue.mark_running("task-1", lease)
        await queue.mark_running("task-2", lease)
        assert await queue.running_ids() == {"task-1", "task-2"}

    async def test_clear_running(self, queue):
        await queue.mark_running("task-1", utcnow() + datetime.timedelta(seconds=60))
        assert await queue.clear_running("task-1") == 1
        assert await queue.running_ids() == set()

    async def test_is_running_false_when_lease_expired(self, queue):
        past = utcnow() - datetime.timedelta(seconds=10)
        await queue.mark_running("task-1", past)
        now_ms = int(utcnow().timestamp() * 1000)
        assert await queue.is_running("task-1", now_ms) is False

    async def test_pop_expired_running(self, queue):
        past = utcnow() - datetime.timedelta(seconds=10)
        future = utcnow() + datetime.timedelta(seconds=100)
        await queue.mark_running("dead", past)
        await queue.mark_running("alive", future)
        now_ms = int(utcnow().timestamp() * 1000)
        popped = await queue.pop_expired_running(now_ms, limit=10)
        assert popped == ["dead"]
        assert await queue.running_ids() == {"alive"}

    async def test_running_registry_separate_from_due_queue(self, queue):
        await queue.enqueue("task-1", utcnow())
        await queue.mark_running("task-1", utcnow() + datetime.timedelta(seconds=60))
        assert await queue.size() == 1
        assert await queue.running_ids() == {"task-1"}


class TestWakeFanOut:
    async def test_enqueue_on_one_queue_wakes_another(self):
        cache = CacheService(InMemoryCache())
        pod_a = TaskQueue(cache, "svc")
        pod_b = TaskQueue(cache, "svc")
        pod_a.clear_wake()
        consumer = asyncio.ensure_future(pod_a.consume_wakes())
        await asyncio.sleep(0.01)
        try:
            await pod_b.enqueue("task-1", utcnow())
            assert await pod_a.wait_wake(0.5) is True
        finally:
            consumer.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await consumer

    async def test_adhoc_enqueue_fans_out(self):
        cache = CacheService(InMemoryCache())
        pod_a = TaskQueue(cache, "svc")
        pod_b = TaskQueue(cache, "svc")
        pod_a.clear_wake()
        consumer = asyncio.ensure_future(pod_a.consume_wakes())
        await asyncio.sleep(0.01)
        try:
            await pod_b.enqueue_adhoc("task-1")
            assert await pod_a.wait_wake(0.5) is True
        finally:
            consumer.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await consumer


class TestTerminateFanOut:
    async def test_publish_reaches_subscriber(self):
        cache = CacheService(InMemoryCache())
        pod_a = TaskQueue(cache, "svc")
        pod_b = TaskQueue(cache, "svc")
        received = []

        async def consume():
            async for run_id in pod_a.consume_terminations():
                received.append(run_id)

        consumer = asyncio.ensure_future(consume())
        await asyncio.sleep(0.01)
        try:
            await pod_b.publish_terminate("run-123")
            for _ in range(50):
                if received:
                    break
                await asyncio.sleep(0.01)
            assert received == ["run-123"]
        finally:
            consumer.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await consumer

    async def test_terminate_channel_distinct_from_wake(self):
        assert terminate_channel_name("svc") != wake_channel_name("svc")
