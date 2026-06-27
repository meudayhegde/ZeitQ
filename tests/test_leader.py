"""Tests for the Redis-backed LeaderLock (using the in-memory cache backend)."""

import pytest

from zeitq.cache import CacheService, InMemoryCache
from zeitq.leader import LeaderLock, leader_key


@pytest.fixture
def cache():
    return CacheService(InMemoryCache())


def make_lock(cache, instance_id):
    return LeaderLock(cache, service_name="svc", instance_id=instance_id, ttl_seconds=60)


class TestLeaderLock:
    async def test_first_acquirer_becomes_leader(self, cache):
        a = make_lock(cache, "pod-a")
        assert await a.acquire_or_renew() is True
        assert a.is_leader is True

    async def test_second_instance_cannot_acquire(self, cache):
        a = make_lock(cache, "pod-a")
        b = make_lock(cache, "pod-b")
        assert await a.acquire_or_renew() is True
        assert await b.acquire_or_renew() is False
        assert b.is_leader is False

    async def test_leader_renews_each_cycle(self, cache):
        a = make_lock(cache, "pod-a")
        assert await a.acquire_or_renew() is True
        assert await a.acquire_or_renew() is True
        assert a.is_leader is True

    async def test_release_lets_another_acquire(self, cache):
        a = make_lock(cache, "pod-a")
        b = make_lock(cache, "pod-b")
        await a.acquire_or_renew()
        await a.release()
        assert a.is_leader is False
        assert await b.acquire_or_renew() is True

    async def test_release_when_not_held_is_noop(self, cache):
        a = make_lock(cache, "pod-a")
        await a.release()
        assert a.is_leader is False

    async def test_key_uses_hash_tag(self):
        assert leader_key("svc") == "scheduler:leader:{svc}"
