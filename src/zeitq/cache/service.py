"""``CacheService`` - a thin facade over a pluggable :class:`BaseCache` backend.

Unlike the implementation this was extracted from, the backend is never chosen
at import time from ambient settings: callers pass one explicitly, or use the
:meth:`CacheService.from_url` / :meth:`CacheService.in_memory` factories. The
scheduler only uses the ZSET, lock, and pub/sub methods; the string get/set
helpers are kept for general use.
"""

from typing import (
    AsyncIterator,
    Awaitable,
    Callable,
    Dict,
    List,
    Optional,
    Tuple,
    Type,
    TypeVar,
    Union,
)

import logging

import orjson
from pydantic import BaseModel

from .base import BaseCache
from .memory import InMemoryCache

T = TypeVar("T", bound=Union[dict, list, int, float, str, BaseModel])
logger = logging.getLogger(__name__)

DEFAULT_TTL = 3600


class CacheService:
    def __init__(self, backend: Optional[BaseCache] = None):
        # Default to the process-local backend so a CacheService is always
        # usable; production callers inject a Redis backend explicitly.
        self.backend = backend if backend is not None else InMemoryCache()

    # --- factories ---------------------------------------------------------

    @classmethod
    def in_memory(cls) -> "CacheService":
        """Build a CacheService backed by the process-local in-memory cache."""
        return cls(InMemoryCache())

    @classmethod
    def from_url(cls, redis_url: str, *, cluster: bool = False) -> "CacheService":
        """Build a CacheService backed by Redis.

        Set ``cluster=True`` for a Redis Cluster endpoint; otherwise a
        single-node client is used.
        """
        if cluster:
            from .redis_cluster import RedisClusterCache

            return cls(RedisClusterCache(redis_url))
        from .redis import RedisCache

        return cls(RedisCache(redis_url))

    # --- serialization -----------------------------------------------------

    def _serialize(self, data: T) -> bytes:
        if isinstance(data, BaseModel):
            payload = data.model_dump()
        elif hasattr(data, "model_dump"):
            payload = data.model_dump()
        elif hasattr(data, "dict"):
            payload = data.dict()
        elif hasattr(data, "serialize"):
            payload = data.serialize()
        else:
            payload = data
        return orjson.dumps(payload)

    def _deserialize(self, raw: bytes, model: Optional[Type[BaseModel]]) -> T:
        obj = orjson.loads(raw)
        if model in [list, dict, None]:
            return obj
        return model(**obj)

    # --- sync string ops ---------------------------------------------------

    def get(
        self, key: str, model: Optional[Type[BaseModel]] = None
    ) -> Optional[Union[bytes, T]]:
        raw = self.backend.get(key)
        if not (model and raw):
            return raw
        try:
            return self._deserialize(raw, model)
        except Exception as e:
            logger.error(f"[Cache Sync Deserialize Error] {e}")
            return raw

    def set(self, key: str, value: Union[bytes, T], ttl: int = DEFAULT_TTL):
        if isinstance(value, bytes):
            self.backend.set(key, value, ttl=ttl)
        else:
            self.backend.set(key, self._serialize(value), ttl=ttl)

    def delete(self, key: str) -> bool:
        return self.backend.delete(key)

    def clear_cache(self):
        self.backend.clear_all()

    def exists(self, key: str) -> bool:
        return self.backend.exists(key)

    def keys(self, pattern: str = "*") -> list:
        return self.backend.keys(pattern)

    def ttl(self, key: str) -> Optional[int]:
        return self.backend.ttl(key)

    def get_or_set(
        self,
        key: str,
        fetcher: Callable[..., T],
        ttl: int = DEFAULT_TTL,
        model: Optional[Type[BaseModel]] = None,
        refresh_cache: Optional[bool] = False,
        **kwargs,
    ) -> Optional[T]:
        value = self.get(key, model) if not refresh_cache else None
        if value is not None:
            return value
        try:
            data = fetcher(**kwargs)
            if data:
                self.set(key, self._serialize(data), ttl)
            return data
        except Exception as e:
            logger.error(f"[Cache Sync Fetch Error] {e}")
            return None

    # --- async string ops --------------------------------------------------

    async def aget(
        self, key: str, model: Optional[Type[BaseModel]] = None
    ) -> Optional[Union[bytes, T]]:
        raw = await self.backend.aget(key)
        if not (model and raw):
            return raw
        try:
            return self._deserialize(raw, model)
        except Exception as e:
            logger.error(f"[Cache Async Deserialize Error] {e}")
            return raw

    async def aset(self, key: str, value: Union[bytes, T], ttl: int = DEFAULT_TTL):
        if isinstance(value, bytes):
            await self.backend.aset(key, value, ttl)
        else:
            await self.backend.aset(key, self._serialize(value), ttl)

    async def atype(self, key: Union[str, bytes]) -> Optional[bytes]:
        return await self.backend.atype(key)

    async def adelete(self, key: str) -> bool:
        return await self.backend.adelete(key)

    async def aclear_cache(self):
        await self.backend.aclear_all()

    async def aexists(self, key: str) -> bool:
        return await self.backend.aexists(key)

    async def akeys(self, pattern: str = "*") -> list:
        return await self.backend.akeys(pattern)

    async def attl(self, key: str) -> Optional[int]:
        return await self.backend.attl(key)

    async def aget_or_set(
        self,
        key: str,
        fetcher: Callable[[], Awaitable[T]],
        ttl: int = DEFAULT_TTL,
        model: Optional[Type[BaseModel]] = None,
    ) -> Optional[T]:
        value = await self.aget(key, model)
        if value is not None:
            return value
        try:
            data = await fetcher()
            if data:
                await self.aset(key, self._serialize(data), ttl)
            return data
        except Exception as e:
            logger.error(f"[Cache Async Fetch Error] {e}")
            return None

    # --- Distributed lock primitives --------------------------------------

    async def aset_nx(self, key: str, value: str, ttl: int) -> bool:
        return await self.backend.aset_nx(key, value, ttl)

    async def arenew_lock(self, key: str, value: str, ttl: int) -> bool:
        return await self.backend.arenew_lock(key, value, ttl)

    async def arelease_lock(self, key: str, value: str) -> bool:
        return await self.backend.arelease_lock(key, value)

    # --- Sorted set (ZSET) operations -------------------------------------

    async def azadd(self, key: str, mapping: Dict[str, float]) -> int:
        return await self.backend.azadd(key, mapping)

    async def azrem(self, key: str, *members: str) -> int:
        return await self.backend.azrem(key, *members)

    async def azpeek_min(self, key: str) -> Optional[Tuple[str, float]]:
        return await self.backend.azpeek_min(key)

    async def azrange(
        self, key: str, start: int, stop: int, withscores: bool = False
    ) -> List[Union[str, Tuple[str, float]]]:
        return await self.backend.azrange(key, start, stop, withscores)

    async def azscore(self, key: str, member: str) -> Optional[float]:
        return await self.backend.azscore(key, member)

    async def azcard(self, key: str) -> int:
        return await self.backend.azcard(key)

    async def azpop_due(self, key: str, max_score: float, limit: int = 1) -> List[str]:
        return await self.backend.azpop_due(key, max_score, limit)

    # --- Pub/sub ----------------------------------------------------------

    async def apublish(self, channel: str, message: str) -> int:
        return await self.backend.apublish(channel, message)

    def asubscribe(self, channel: str) -> AsyncIterator[str]:
        return self.backend.asubscribe(channel)
