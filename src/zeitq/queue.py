"""Thin async wrapper over the per-service due-task ZSET.

All Redis access goes through the shared :class:`~zeitq.cache.CacheService`. The
queue also owns the listener "wake" event so that enqueuing a sooner task
immediately re-arms the listener for sub-second accuracy.

Wake fan-out: a local ``asyncio.Event`` only re-arms *this* process's listener,
so enqueuing also publishes to a per-service Redis channel that every replica
subscribes to (see :meth:`consume_wakes`). Delivery is best-effort/at-most-once
- it is a latency optimization only; correctness still relies on the ZSET plus
the reconciler's periodic re-enqueue (which re-publishes), and the listener's
safety-net interval bounds the worst case if a wake is ever missed.
"""

import asyncio
import datetime
import logging
from typing import AsyncIterator, List, Optional, Tuple

from .cache import CacheService
from .scheduling import to_epoch_ms

logger = logging.getLogger(__name__)

# A scheduled occurrence uses the bare task id as its ZSET member. A manual
# trigger uses a distinct member (id + this suffix) so it runs in addition to,
# and without disturbing, the regular schedule.
ADHOC_SUFFIX = "#adhoc"


def due_zset_key(service_name: str) -> str:
    """Per-service due-task ZSET key (member=task id, score=epoch ms).

    The ``{service_name}`` hash tag forces the whole key onto a single Redis
    Cluster slot, which is what makes the single-key Lua atomic pop cluster-safe.
    """
    return f"scheduler:due:{{{service_name}}}"


def running_zset_key(service_name: str) -> str:
    """Per-service "running registry" ZSET key (member=task id, score=lease
    expiry epoch ms).

    Tracks in-flight ``log_runs=False`` occurrences, which have no Postgres run
    row. The same ``{service_name}`` hash tag keeps it on one Redis Cluster slot
    so the atomic pop of expired (lost) entries stays cluster-safe.
    """
    return f"scheduler:running:{{{service_name}}}"


def wake_channel_name(service_name: str) -> str:
    """Per-service pub/sub channel used to fan out listener "wake" signals.

    Uses the same ``{service_name}`` hash tag as the ZSET so a future move to
    sharded pub/sub (SPUBLISH/SSUBSCRIBE) stays on the same slot.
    """
    return f"scheduler:wake:{{{service_name}}}"


def terminate_channel_name(service_name: str) -> str:
    """Per-service pub/sub channel used to broadcast "terminate this run" signals.

    A terminate request can hit any replica, but a run executes on a single pod;
    broadcasting the run id lets the owning pod cancel it locally (every other
    replica ignores ids it is not running). Uses the same ``{service_name}`` hash
    tag as the other scheduler keys.
    """
    return f"scheduler:terminate:{{{service_name}}}"


def parse_member(member: str) -> Tuple[str, bool]:
    """Split a ZSET member into ``(task_id, is_adhoc)``."""
    if member.endswith(ADHOC_SUFFIX):
        return member[: -len(ADHOC_SUFFIX)], True
    return member, False


class TaskQueue:
    def __init__(self, cache_service: CacheService, service_name: str) -> None:
        self.cache = cache_service
        self.key = due_zset_key(service_name)
        self.running_key = running_zset_key(service_name)
        self.wake_channel = wake_channel_name(service_name)
        self.terminate_channel = terminate_channel_name(service_name)
        self._wake = asyncio.Event()

    async def enqueue(self, task_id: str, when: datetime.datetime) -> None:
        """Add/update a task in the ZSET at its next-run time and wake all listeners."""
        await self.cache.azadd(self.key, {task_id: float(to_epoch_ms(when))})
        await self._signal_wake()

    async def enqueue_adhoc(
        self, task_id: str, when: Optional[datetime.datetime] = None
    ) -> None:
        """Enqueue a one-off (manual) run as a distinct member, due now by default."""
        when = when or datetime.datetime.now(datetime.UTC)
        member = f"{task_id}{ADHOC_SUFFIX}"
        await self.cache.azadd(self.key, {member: float(to_epoch_ms(when))})
        await self._signal_wake()

    async def remove(self, task_id: str) -> int:
        return await self.cache.azrem(self.key, task_id)

    async def pop_due(self, now_ms: int, limit: int = 1) -> List[str]:
        return await self.cache.azpop_due(self.key, float(now_ms), limit)

    async def peek_min(self) -> Optional[Tuple[str, float]]:
        return await self.cache.azpeek_min(self.key)

    async def size(self) -> int:
        return await self.cache.azcard(self.key)

    # --- running registry (log_runs=False tracking) ------------------------

    async def mark_running(self, task_id: str, lease_until: datetime.datetime) -> None:
        """Record ``task_id`` as in-flight with a lease expiring at ``lease_until``.

        Used for ``log_runs=False`` occurrences (which have no Postgres run row)
        so the reconciler can skip re-enqueuing in-flight tasks and reclaim ones
        whose lease has expired (the owning pod presumably died).
        """
        await self.cache.azadd(
            self.running_key, {task_id: float(to_epoch_ms(lease_until))}
        )

    async def clear_running(self, task_id: str) -> int:
        """Remove ``task_id`` from the running registry (on completion)."""
        return await self.cache.azrem(self.running_key, task_id)

    async def running_ids(self) -> set:
        """Return all task ids currently recorded as in-flight (any lease)."""
        members = await self.cache.azrange(self.running_key, 0, -1)
        return set(members)

    async def pop_expired_running(self, now_ms: int, limit: int = 100) -> List[str]:
        """Atomically pop up to ``limit`` running entries whose lease expired
        (score <= ``now_ms``). Returned task ids are no longer in the registry."""
        return await self.cache.azpop_due(self.running_key, float(now_ms), limit)

    async def is_running(self, task_id: str, now_ms: int) -> bool:
        """Return True if ``task_id`` holds an unexpired running lease."""
        score = await self.cache.azscore(self.running_key, task_id)
        return score is not None and score > now_ms

    # --- wake signalling ---------------------------------------------------

    def wake(self) -> None:
        """Re-arm this process's listener immediately (local, in-process)."""
        self._wake.set()

    def clear_wake(self) -> None:
        self._wake.clear()

    async def _signal_wake(self) -> None:
        """Wake the local listener and fan the signal out to every replica.

        The publish is best-effort: a failure here must never break an enqueue,
        so it is logged and swallowed (the periodic backstop covers misses).
        """
        self.wake()
        try:
            await self.cache.apublish(self.wake_channel, "")
        except Exception as exc:  # pragma: no cover - fan-out is best-effort
            logger.warning("scheduler wake publish failed: %s", exc)

    async def consume_wakes(self) -> None:
        """Subscribe to the wake channel and re-arm the local listener on each
        message (so an enqueue on any replica wakes this one)."""
        try:
            async for _message in self.cache.asubscribe(self.wake_channel):
                self.wake()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - subscriber is best-effort
            logger.warning("scheduler wake subscriber stopped: %s", exc)

    async def wait_wake(self, timeout: float) -> bool:
        """Wait until woken or ``timeout`` elapses. Returns True if woken."""
        try:
            await asyncio.wait_for(self._wake.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    # --- termination signalling -------------------------------------------

    async def publish_terminate(self, run_id: str) -> int:
        """Broadcast a request to terminate ``run_id`` to every replica.

        Best-effort (at-most-once): only the pod actually running the occurrence
        acts on it. Returns the number of subscribers that received the message.
        """
        return await self.cache.apublish(self.terminate_channel, str(run_id))

    async def consume_terminations(self) -> AsyncIterator[str]:
        """Subscribe to the terminate channel, yielding each requested run id."""
        async for message in self.cache.asubscribe(self.terminate_channel):
            if message:
                yield message
