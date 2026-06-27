import asyncio
import fnmatch
from typing import AsyncIterator, Dict, List, Optional, Set, Tuple, Union

from cachetools import TTLCache

from .base import BaseCache


class InMemoryCache(BaseCache):
    """Process-local cache backend.

    ZSET, lock, and pub/sub operations are emulated in-process and are therefore
    only consistent within a single process. Suitable for tests and single-node
    development; use a Redis backend for multi-replica deployments.
    """

    def __init__(self, maxsize=10000, default_ttl=600):
        # Initialize a TTLCache with a maximum size and default TTL (time-to-live)
        self.cache = TTLCache(maxsize=maxsize, ttl=default_ttl)
        # Sorted-set emulation: {key: {member: score}} (no TTL/eviction).
        self.zsets: Dict[str, Dict[str, float]] = {}
        # Pub/sub emulation: per-channel set of subscriber queues. Process-local
        # only (matches the lock/ZSET single-process emulation caveats).
        self.channels: Dict[str, Set["asyncio.Queue[str]"]] = {}
        # Asyncio lock to ensure thread safety for async operations
        self.lock = asyncio.Lock()

    def get(self, key: str) -> Optional[bytes]:
        return self.cache.get(key)

    def set(self, key: str, value: bytes, ttl: int):
        self.cache[key] = value

    def delete(self, key: str) -> bool:
        return self.cache.pop(key, None) is not None

    def clear_all(self):
        self.cache.clear()

    def exists(self, key: str) -> bool:
        return key in self.cache

    def keys(self, pattern: str = "*") -> list:
        return [key for key in self.cache.keys() if fnmatch.fnmatch(key, pattern)]

    def ttl(self, key: str) -> Optional[int]:
        return None

    async def aget(self, key: str) -> Optional[bytes]:
        async with self.lock:
            return self.get(key)

    async def atype(self, key: Union[str, bytes]) -> Optional[bytes]:
        async with self.lock:
            if key in self.cache:
                return b"string"
            if key in self.zsets:
                return b"zset"
            return None

    async def aset(self, key: str, value: bytes, ttl: int):
        async with self.lock:
            self.set(key, value, ttl)

    async def adelete(self, key: str) -> bool:
        async with self.lock:
            return self.delete(key)

    async def aclear_all(self):
        async with self.lock:
            self.cache.clear()

    async def aexists(self, key: str) -> bool:
        async with self.lock:
            return self.exists(key)

    async def akeys(self, pattern: str = "*") -> list:
        async with self.lock:
            return self.keys(pattern)

    async def attl(self, key: str) -> Optional[int]:
        async with self.lock:
            return self.ttl(key)

    # --- Distributed lock primitives --------------------------------------
    # Single-process emulation: the holder is whichever coroutine set the token.
    # In a single process there is only ever one instance, so it is always leader.

    async def aset_nx(self, key: str, value: str, ttl: int) -> bool:
        async with self.lock:
            if key in self.cache:
                return False
            self.cache[key] = value
            return True

    async def arenew_lock(self, key: str, value: str, ttl: int) -> bool:
        async with self.lock:
            if self.cache.get(key) == value:
                self.cache[key] = value
                return True
            return False

    async def arelease_lock(self, key: str, value: str) -> bool:
        async with self.lock:
            if self.cache.get(key) == value:
                self.cache.pop(key, None)
                return True
            return False

    # --- Sorted set (ZSET) operations -------------------------------------

    async def azadd(self, key: str, mapping: Dict[str, float]) -> int:
        async with self.lock:
            zset = self.zsets.setdefault(key, {})
            added = 0
            for member, score in mapping.items():
                if member not in zset:
                    added += 1
                zset[member] = float(score)
            return added

    async def azrem(self, key: str, *members: str) -> int:
        async with self.lock:
            zset = self.zsets.get(key)
            if not zset:
                return 0
            removed = 0
            for member in members:
                if zset.pop(member, None) is not None:
                    removed += 1
            if not zset:
                self.zsets.pop(key, None)
            return removed

    async def azpeek_min(self, key: str) -> Optional[Tuple[str, float]]:
        async with self.lock:
            zset = self.zsets.get(key)
            if not zset:
                return None
            member = min(zset, key=lambda m: zset[m])
            return member, zset[member]

    async def azcard(self, key: str) -> int:
        async with self.lock:
            return len(self.zsets.get(key, {}))

    async def azpop_due(self, key: str, max_score: float, limit: int = 1) -> List[str]:
        async with self.lock:
            zset = self.zsets.get(key)
            if not zset:
                return []
            due = sorted(
                (m for m, s in zset.items() if s <= max_score),
                key=lambda m: zset[m],
            )[:limit]
            for member in due:
                zset.pop(member, None)
            if not zset:
                self.zsets.pop(key, None)
            return due

    async def azrange(
        self, key: str, start: int, stop: int, withscores: bool = False
    ) -> List[Union[str, Tuple[str, float]]]:
        async with self.lock:
            zset = self.zsets.get(key)
            if not zset:
                return []
            sorted_members = sorted(zset, key=lambda m: zset[m])
            # Emulate Redis ZRANGE index semantics: ``stop`` is inclusive and
            # negative indices count from the end (-1 == last element).
            n = len(sorted_members)
            lo = start if start >= 0 else max(n + start, 0)
            hi = stop if stop >= 0 else n + stop
            selected_members = sorted_members[lo : hi + 1]
            if withscores:
                return [(m, zset[m]) for m in selected_members]
            else:
                return selected_members

    async def azscore(self, key: str, member: str) -> Optional[float]:
        async with self.lock:
            zset = self.zsets.get(key)
            if not zset or member not in zset:
                return None
            return zset[member]

    # --- Pub/sub (process-local emulation) --------------------------------

    async def apublish(self, channel: str, message: str) -> int:
        async with self.lock:
            subscribers = list(self.channels.get(channel, ()))
        for queue in subscribers:
            queue.put_nowait(message)
        return len(subscribers)

    async def asubscribe(self, channel: str) -> AsyncIterator[str]:
        queue: "asyncio.Queue[str]" = asyncio.Queue()
        async with self.lock:
            self.channels.setdefault(channel, set()).add(queue)
        try:
            while True:
                yield await queue.get()
        finally:
            async with self.lock:
                subscribers = self.channels.get(channel)
                if subscribers is not None:
                    subscribers.discard(queue)
                    if not subscribers:
                        self.channels.pop(channel, None)
