import asyncio
import logging
from typing import AsyncIterator, Dict, List, Optional, Tuple, Union

from redis.asyncio import RedisCluster as AsyncRedisCluster
from redis.cluster import RedisCluster

from .base import BaseCache
from ._redis_common import (
    POP_DUE_LUA,
    RENEW_LOCK_LUA,
    RELEASE_LOCK_LUA,
    decode as _decode,
)

logger = logging.getLogger(__name__)


class RedisClusterCache(BaseCache):
    """Redis Cluster backend.

    Scheduler keys use ``{service_name}`` hash tags so each maps to a single
    slot, which keeps the single-key Lua atomic pop cluster-safe.
    """

    def __init__(self, redis_cluster_url: str):
        # Initialize sync and async Redis Cluster clients
        self.sync_client = RedisCluster.from_url(redis_cluster_url)
        self.async_client = AsyncRedisCluster.from_url(redis_cluster_url)
        # Lazily-registered Lua scripts
        self._pop_due_script = None
        self._renew_lock_script = None
        self._release_lock_script = None

    def get(self, key: str) -> Optional[bytes]:
        return self.sync_client.get(key)

    def set(self, key: str, value: bytes, ttl: int):
        self.sync_client.set(key, value, ex=ttl)

    def delete(self, key: str) -> bool:
        return self.sync_client.delete(key) > 0

    def clear_all(self):
        for key in self.sync_client.scan_iter("*"):
            self.sync_client.delete(key)

    def exists(self, key: str) -> bool:
        return self.sync_client.exists(key) > 0

    def keys(self, pattern: str = "*") -> list:
        keys = []
        for key in self.sync_client.scan_iter(pattern):
            keys.append(key.decode())
        return keys

    def ttl(self, key: str) -> Optional[int]:
        return self.sync_client.ttl(key)

    async def aget(self, key: str) -> Optional[bytes]:
        return await self.async_client.get(key)

    async def atype(self, key: str) -> Optional[str]:
        return await self.async_client.type(key)

    async def aset(self, key: str, value: bytes, ttl: int):
        await self.async_client.set(key, value, ex=ttl)

    async def aclear_all(self):
        async for key in self.async_client.scan_iter("*"):
            await self.async_client.delete(key)

    async def adelete(self, key: str) -> bool:
        return await self.async_client.delete(key) > 0

    async def aexists(self, key: str) -> bool:
        return await self.async_client.exists(key) > 0

    async def akeys(self, pattern: str = "*") -> list:
        keys = []
        async for key in self.async_client.scan_iter(pattern):
            keys.append(key.decode())
        return keys

    async def attl(self, key: str) -> Optional[int]:
        return await self.async_client.ttl(key)

    # --- Distributed lock primitives --------------------------------------

    async def aset_nx(self, key: str, value: str, ttl: int) -> bool:
        # Acquire a lock: SET key value NX EX ttl
        result = await self.async_client.set(key, value, nx=True, ex=int(ttl))
        return bool(result)

    async def arenew_lock(self, key: str, value: str, ttl: int) -> bool:
        # Compare-and-extend the lock TTL
        if self._renew_lock_script is None:
            self._renew_lock_script = self.async_client.register_script(RENEW_LOCK_LUA)
        result = await self._renew_lock_script(keys=[key], args=[value, int(ttl)])
        return result is not None

    async def arelease_lock(self, key: str, value: str) -> bool:
        # Compare-and-delete the lock
        if self._release_lock_script is None:
            self._release_lock_script = self.async_client.register_script(
                RELEASE_LOCK_LUA
            )
        result = await self._release_lock_script(keys=[key], args=[value])
        return bool(result)

    # --- Sorted set (ZSET) operations -------------------------------------

    async def azadd(self, key: str, mapping: Dict[str, float]) -> int:
        if not mapping:
            return 0
        return await self.async_client.zadd(key, mapping)

    async def azrem(self, key: str, *members: str) -> int:
        if not members:
            return 0
        return await self.async_client.zrem(key, *members)

    async def azpeek_min(self, key: str) -> Optional[Tuple[str, float]]:
        result = await self.async_client.zrange(key, 0, 0, withscores=True)
        if not result:
            return None
        member, score = result[0]
        return _decode(member), float(score)

    async def azcard(self, key: str) -> int:
        return await self.async_client.zcard(key)

    async def azpop_due(self, key: str, max_score: float, limit: int = 1) -> List[str]:
        if self._pop_due_script is None:
            self._pop_due_script = self.async_client.register_script(POP_DUE_LUA)
        popped = await self._pop_due_script(keys=[key], args=[max_score, limit])
        return [_decode(member) for member in (popped or [])]

    async def azrange(
        self, key: str, start: int, stop: int, withscores: bool = False
    ) -> List[Union[str, Tuple[str, float]]]:
        result = await self.async_client.zrange(key, start, stop, withscores=withscores)
        if withscores:
            return [(_decode(member), float(score)) for member, score in result]
        else:
            return [_decode(member) for member in result]

    async def azscore(self, key: str, member: str) -> Optional[float]:
        score = await self.async_client.zscore(key, member)
        return None if score is None else float(score)

    # --- Pub/sub ----------------------------------------------------------

    async def apublish(self, channel: str, message: str) -> int:
        # Classic PUBLISH is broadcast cluster-wide (reaches subscribers on any
        # node, regardless of slot). Sharded pub/sub (SPUBLISH/SSUBSCRIBE) is a
        # future optimization that would pair with the channel's hash tag.
        return int(await self.async_client.publish(channel, message))

    async def asubscribe(self, channel: str) -> AsyncIterator[str]:
        # Best-effort subscriber: yields message payloads until cancelled. On a
        # connection error it logs and reconnects with a short backoff, since a
        # missed message is recovered by the caller's periodic backstop.
        while True:
            pubsub = self.async_client.pubsub()
            try:
                await pubsub.subscribe(channel)
                while True:
                    msg = await pubsub.get_message(
                        ignore_subscribe_messages=True, timeout=1.0
                    )
                    if msg is not None and msg.get("type") == "message":
                        yield _decode(msg.get("data"))
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - reconnect path
                logger.warning("cache pubsub subscribe error: %s", exc)
                await asyncio.sleep(1.0)
            finally:
                try:
                    await pubsub.unsubscribe(channel)
                    await pubsub.aclose()
                except Exception:  # pragma: no cover - best-effort cleanup
                    pass
