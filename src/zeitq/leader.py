"""Redis-backed leader election for the reconciler.

A single key holds the current leader's token (the process ``instance_id``) with
a TTL. The holder renews it each cycle; if the holder dies the key expires and
another replica acquires it. Only the leader runs the periodic reconcile, so N
replicas do not each scan Postgres and re-enqueue every cycle.

All Redis access goes through the shared :class:`~zeitq.cache.CacheService`. The
key uses the ``{service_name}`` hash tag so the compare-and-swap Lua stays on
one Redis Cluster slot.
"""

import structlog

from .cache import CacheService

logger = structlog.get_logger("zeitq.leader")


def leader_key(service_name: str) -> str:
    return f"scheduler:leader:{{{service_name}}}"


class LeaderLock:
    def __init__(
        self,
        cache_service: CacheService,
        service_name: str,
        instance_id: str,
        ttl_seconds: int,
    ) -> None:
        self.cache = cache_service
        self.key = leader_key(service_name)
        self.token = instance_id
        self.ttl = max(int(ttl_seconds), 1)
        self._held = False

    @property
    def is_leader(self) -> bool:
        return self._held

    async def acquire_or_renew(self) -> bool:
        """Return True if this instance holds leadership after this call."""
        if self._held:
            if await self.cache.arenew_lock(self.key, self.token, self.ttl):
                return True
            # Lost the lease (e.g. expired during a pause); fall through to retry.
            self._held = False
        acquired = await self.cache.aset_nx(self.key, self.token, self.ttl)
        if acquired and not self._held:
            logger.info("zeitq.leader.acquired", instance_id=self.token)
        self._held = bool(acquired)
        return self._held

    async def release(self) -> None:
        if not self._held:
            return
        try:
            await self.cache.arelease_lock(self.key, self.token)
            logger.info("zeitq.leader.released", instance_id=self.token)
        finally:
            self._held = False


__all__ = ["LeaderLock", "leader_key"]
