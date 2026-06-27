"""Tests for the ZSET cache primitives (InMemoryCache + CacheService facade)."""

import asyncio

import pytest

from zeitq.cache import CacheService, InMemoryCache


@pytest.fixture
def cache():
    return CacheService(InMemoryCache())


class TestInMemoryZSet:
    async def test_add_and_card(self, cache):
        added = await cache.azadd("k", {"a": 10.0, "b": 20.0})
        assert added == 2
        assert await cache.azcard("k") == 2

    async def test_add_existing_member_updates_score_not_count(self, cache):
        await cache.azadd("k", {"a": 10.0})
        added = await cache.azadd("k", {"a": 5.0})
        assert added == 0
        peek = await cache.azpeek_min("k")
        assert peek == ("a", 5.0)

    async def test_peek_min_returns_lowest_score(self, cache):
        await cache.azadd("k", {"a": 30.0, "b": 10.0, "c": 20.0})
        assert await cache.azpeek_min("k") == ("b", 10.0)

    async def test_peek_min_empty_returns_none(self, cache):
        assert await cache.azpeek_min("missing") is None
        assert await cache.azcard("missing") == 0

    async def test_pop_due_respects_max_score_and_order(self, cache):
        await cache.azadd("k", {"a": 10.0, "b": 20.0, "c": 30.0})
        popped = await cache.azpop_due("k", 25.0, limit=10)
        assert popped == ["a", "b"]
        assert await cache.azcard("k") == 1
        assert await cache.azpeek_min("k") == ("c", 30.0)

    async def test_pop_due_limit(self, cache):
        await cache.azadd("k", {"a": 1.0, "b": 2.0, "c": 3.0})
        popped = await cache.azpop_due("k", 100.0, limit=1)
        assert popped == ["a"]
        assert await cache.azcard("k") == 2

    async def test_pop_due_nothing_due(self, cache):
        await cache.azadd("k", {"a": 100.0})
        assert await cache.azpop_due("k", 10.0, limit=5) == []
        assert await cache.azcard("k") == 1

    async def test_pop_due_empty(self, cache):
        assert await cache.azpop_due("missing", 100.0) == []

    async def test_rem(self, cache):
        await cache.azadd("k", {"a": 1.0, "b": 2.0})
        removed = await cache.azrem("k", "a", "nope")
        assert removed == 1
        assert await cache.azcard("k") == 1

    async def test_rem_missing_key(self, cache):
        assert await cache.azrem("missing", "a") == 0

    async def test_add_empty_mapping(self, cache):
        assert await cache.azadd("k", {}) == 0

    async def test_range_all_with_negative_stop(self, cache):
        await cache.azadd("k", {"a": 30.0, "b": 10.0, "c": 20.0})
        assert await cache.azrange("k", 0, -1) == ["b", "c", "a"]

    async def test_range_with_scores(self, cache):
        await cache.azadd("k", {"a": 30.0, "b": 10.0})
        assert await cache.azrange("k", 0, -1, withscores=True) == [
            ("b", 10.0),
            ("a", 30.0),
        ]

    async def test_score_returns_member_score(self, cache):
        await cache.azadd("k", {"a": 10.0})
        assert await cache.azscore("k", "a") == 10.0

    async def test_score_missing_member_or_key_returns_none(self, cache):
        await cache.azadd("k", {"a": 10.0})
        assert await cache.azscore("k", "missing") is None
        assert await cache.azscore("missing", "a") is None


class TestLockPrimitives:
    async def test_set_nx_acquires_only_once(self, cache):
        assert await cache.aset_nx("lock", "owner-a", 60) is True
        assert await cache.aset_nx("lock", "owner-b", 60) is False

    async def test_renew_only_when_owned(self, cache):
        await cache.aset_nx("lock", "owner-a", 60)
        assert await cache.arenew_lock("lock", "owner-a", 60) is True
        assert await cache.arenew_lock("lock", "owner-b", 60) is False

    async def test_renew_missing_lock_fails(self, cache):
        assert await cache.arenew_lock("missing", "owner-a", 60) is False

    async def test_release_only_when_owned(self, cache):
        await cache.aset_nx("lock", "owner-a", 60)
        assert await cache.arelease_lock("lock", "owner-b") is False
        assert await cache.arelease_lock("lock", "owner-a") is True
        assert await cache.aset_nx("lock", "owner-b", 60) is True


async def _take(iterator, n, timeout=1.0):
    """Collect ``n`` messages from an async iterator (with a safety timeout)."""
    out = []

    async def _collect():
        async for msg in iterator:
            out.append(msg)
            if len(out) >= n:
                return

    await asyncio.wait_for(_collect(), timeout=timeout)
    return out


class TestPubSub:
    async def test_subscriber_receives_published_message(self, cache):
        sub = cache.asubscribe("chan").__aiter__()
        await asyncio.sleep(0)
        received = asyncio.ensure_future(_take(sub, 1))
        await asyncio.sleep(0)
        delivered = await cache.apublish("chan", "hello")
        assert delivered == 1
        assert await received == ["hello"]
        await sub.aclose()

    async def test_publish_fans_out_to_multiple_subscribers(self, cache):
        sub_a = cache.asubscribe("chan").__aiter__()
        sub_b = cache.asubscribe("chan").__aiter__()
        await asyncio.sleep(0)
        got_a = asyncio.ensure_future(_take(sub_a, 1))
        got_b = asyncio.ensure_future(_take(sub_b, 1))
        await asyncio.sleep(0)
        delivered = await cache.apublish("chan", "x")
        assert delivered == 2
        assert await got_a == ["x"]
        assert await got_b == ["x"]
        await sub_a.aclose()
        await sub_b.aclose()

    async def test_publish_with_no_subscribers_is_noop(self, cache):
        assert await cache.apublish("empty", "x") == 0
