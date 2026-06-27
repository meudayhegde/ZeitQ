from abc import ABC, abstractmethod
from typing import AsyncIterator, Optional, List, Tuple, Dict, Union


class BaseCache(ABC):
    """
    Abstract base class for cache implementations.
    Defines both synchronous and asynchronous cache operations.
    """

    @abstractmethod
    def get(self, key: str) -> Optional[bytes]:
        """
        Synchronously retrieve a value from the cache by key.
        Returns the value as bytes if found, otherwise None.
        """
        pass

    @abstractmethod
    def set(self, key: str, value: bytes, ttl: int):
        """
        Synchronously set a value in the cache with a time-to-live (ttl).
        """
        pass

    @abstractmethod
    def delete(self, key: str) -> bool:
        """
        Synchronously delete a value from the cache by key.
        Returns True if the key was deleted, False otherwise.
        """
        pass

    @abstractmethod
    def clear_all(self):
        """
        Synchronously clear all values from the cache.
        """
        pass

    @abstractmethod
    def exists(self, key: str) -> bool:
        """
        Synchronously check if a key exists in the cache.
        Returns True if the key exists, False otherwise.
        """
        pass

    @abstractmethod
    def keys(self, pattern: str = "*") -> list:
        """
        Synchronously retrieve all keys matching a pattern.
        """
        pass

    @abstractmethod
    def ttl(self, key: str) -> Optional[int]:
        """
        Synchronously get the TTL of a key in seconds.
        Returns None if the key does not exist or has no TTL.
        """
        pass

    @abstractmethod
    async def aget(self, key: str) -> Optional[bytes]:
        """
        Asynchronously retrieve a value from the cache by key.
        Returns the value as bytes if found, otherwise None.
        """
        pass

    @abstractmethod
    async def atype(self, key: str) -> Optional[str]:
        """
        Asynchronously get the data type of the value stored at a specific key.
        Returns a string representing the type (e.g., "string", "hash", "list",
        "set", "zset") or None if the key does not exist.
        """
        pass

    @abstractmethod
    async def aset(self, key: str, value: bytes, ttl: int):
        """
        Asynchronously set a value in the cache with a time-to-live (ttl).
        """
        pass

    @abstractmethod
    async def adelete(self, key: str) -> bool:
        """
        Asynchronously delete a value from the cache by key.
        Returns True if the key was deleted, False otherwise.
        """
        pass

    @abstractmethod
    async def aclear_all(self):
        """
        Asynchronously clear all values from the cache.
        """
        pass

    @abstractmethod
    async def aexists(self, key: str) -> bool:
        """
        Asynchronously check if a key exists in the cache.
        Returns True if the key exists, False otherwise.
        """
        pass

    @abstractmethod
    async def akeys(self, pattern: str = "*") -> list:
        """
        Asynchronously retrieve all keys matching a pattern.
        """
        pass

    @abstractmethod
    async def attl(self, key: str) -> Optional[int]:
        """
        Asynchronously get the TTL of a key in seconds.
        Returns None if the key does not exist or has no TTL.
        """
        pass

    # --- Distributed lock primitives --------------------------------------
    # Used for leader election (e.g. the scheduler reconciler). The ``value`` is
    # an owner token so renew/release only affect the lock this owner holds.

    @abstractmethod
    async def aset_nx(self, key: str, value: str, ttl: int) -> bool:
        """
        Atomically set ``key`` to ``value`` with ``ttl`` only if it does not
        already exist. Returns True if the key was set (lock acquired).
        """
        pass

    @abstractmethod
    async def arenew_lock(self, key: str, value: str, ttl: int) -> bool:
        """
        Extend the TTL only if ``key`` still holds ``value`` (compare-and-extend).
        Returns True if renewed, False if the lock is no longer owned.
        """
        pass

    @abstractmethod
    async def arelease_lock(self, key: str, value: str) -> bool:
        """
        Delete ``key`` only if it still holds ``value`` (compare-and-delete).
        Returns True if released, False if the lock is no longer owned.
        """
        pass

    # --- Sorted set (ZSET) operations -------------------------------------
    # Used by the scheduler service to keep a per-service "due tasks" queue
    # where the member is the task id and the score is the next-run epoch (ms).

    @abstractmethod
    async def azadd(self, key: str, mapping: Dict[str, float]) -> int:
        """
        Asynchronously add one or more members to a sorted set (upsert score).
        Returns the number of newly added members.
        """
        pass

    @abstractmethod
    async def azrem(self, key: str, *members: str) -> int:
        """
        Asynchronously remove one or more members from a sorted set.
        Returns the number of members removed.
        """
        pass

    @abstractmethod
    async def azpeek_min(self, key: str) -> Optional[Tuple[str, float]]:
        """
        Asynchronously return the (member, score) with the lowest score
        without removing it. Returns None if the sorted set is empty.
        """
        pass

    @abstractmethod
    async def azcard(self, key: str) -> int:
        """
        Asynchronously return the number of members in a sorted set.
        """
        pass

    @abstractmethod
    async def azpop_due(self, key: str, max_score: float, limit: int = 1) -> List[str]:
        """
        Atomically pop up to ``limit`` members whose score is <= ``max_score``,
        ordered by ascending score. Returns the list of popped members.

        Implemented as a single atomic operation (Lua on Redis) so that, across
        multiple replicas, a given member is handed to exactly one consumer.
        """
        pass

    @abstractmethod
    async def azrange(
        self, key: str, start: int, stop: int, withscores: bool = False
    ) -> List[Union[str, Tuple[str, float]]]:
        """
        Asynchronously return a range of members in a sorted set, by index.
        If withscores is True, return (member, score) pairs.
        """
        pass

    @abstractmethod
    async def azscore(self, key: str, member: str) -> Optional[float]:
        """
        Asynchronously return the score of ``member`` in a sorted set.
        Returns None if the key or member does not exist.
        """
        pass

    # --- Pub/sub ----------------------------------------------------------
    # Used by the scheduler to fan out "wake" signals: any replica that enqueues
    # a (sooner) task publishes a notification so every replica's listener
    # re-evaluates immediately. Delivery is best-effort/at-most-once - it is a
    # latency optimization, not a correctness mechanism.

    @abstractmethod
    async def apublish(self, channel: str, message: str) -> int:
        """
        Asynchronously publish ``message`` to ``channel``.
        Returns the number of clients that received the message (best-effort).
        """
        pass

    @abstractmethod
    def asubscribe(self, channel: str) -> AsyncIterator[str]:
        """
        Subscribe to ``channel`` and yield each received message payload
        (decoded to ``str``) until the iterator is closed/cancelled.
        """
        pass
