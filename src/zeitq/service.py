"""SchedulerService - lifecycle owner.

Wires the queue, executor, listener and reconciler together and runs the
listener + reconciler as asyncio tasks on the host's event loop. ``start()``
bootstraps system tasks and reloads Postgres into Redis; ``stop()`` cancels the
loops and drains in-flight executions.

Batteries-included wiring: when constructed with only a :class:`ZeitqConfig`,
the service builds its own Redis-backed :class:`CacheService` (from
``redis_url``) and its own async engine + repo factory (from ``database_url``).
A host that already owns these can inject a ``cache_service`` and/or a
``repo_factory``/``session_factory`` instead.
"""

import asyncio
import uuid
from typing import Optional

import structlog
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .cache import CacheService
from .config import ZeitqConfig, default_config
from .db.engine import (
    RepoFactory,
    create_session_factory,
    make_async_engine,
    make_repo_factory,
)
from .engine import (
    TaskExecutor,
    TaskListener,
    TaskReconciler,
    bootstrap_system_tasks,
)
from .leader import LeaderLock
from .queue import TaskQueue
from .registry import SchedulerRegistry, scheduler

logger = structlog.get_logger("zeitq.service")


class SchedulerService:
    def __init__(
        self,
        config: Optional[ZeitqConfig] = None,
        *,
        cache_service: Optional[CacheService] = None,
        registry: SchedulerRegistry = scheduler,
        repo_factory: Optional[RepoFactory] = None,
        session_factory: Optional[async_sessionmaker[AsyncSession]] = None,
    ) -> None:
        self.config = config or default_config
        self.registry = registry

        # Cache backend: explicit > redis_url > in-memory (single process).
        if cache_service is None:
            if self.config.redis_url:
                cache_service = CacheService.from_url(
                    self.config.redis_url, cluster=self.config.redis_cluster
                )
            else:
                logger.warning("zeitq.cache.in_memory_fallback")
                cache_service = CacheService.in_memory()
        self.cache_service = cache_service

        # Repo factory: explicit > session_factory > engine built from DSN.
        self._engine = None
        self._owns_engine = False
        if repo_factory is None:
            if session_factory is None:
                if not self.config.database_url:
                    raise ValueError(
                        "SchedulerService needs a database_url on the config, or "
                        "an injected session_factory/repo_factory."
                    )
                self._engine = make_async_engine(self.config.database_url)
                self._owns_engine = True
                session_factory = create_session_factory(self._engine)
            repo_factory = make_repo_factory(session_factory)
        self.repo_factory = repo_factory

        self.queue = TaskQueue(self.cache_service, self.config.service_name)
        self.executor = TaskExecutor(
            repo_factory=self.repo_factory,
            registry=self.registry,
            queue=self.queue,
            instance_id=self.config.instance_id,
            max_concurrency=self.config.max_concurrency,
            lease_timeout_seconds=self.config.lease_timeout_seconds,
            max_backoff_seconds=self.config.max_backoff_seconds,
            isolate_max_workers=self.config.isolate_max_workers,
            handler_missing_retry_delay_seconds=(
                self.config.handler_missing_retry_delay_seconds
            ),
            track_unlogged_runs=self.config.track_unlogged_runs,
        )
        self.listener = TaskListener(
            queue=self.queue,
            executor=self.executor,
            safety_interval_seconds=self.config.listener_safety_interval_seconds,
            max_concurrency=self.config.max_concurrency,
        )
        # Leader lock keeps only one replica reconciling; TTL is a few reconcile
        # cycles so a slow cycle does not drop leadership.
        self.leader_lock = LeaderLock(
            self.cache_service,
            service_name=self.config.service_name,
            instance_id=self.config.instance_id,
            ttl_seconds=int(self.config.poll_interval_seconds * 3) + 5,
        )
        self.reconciler = TaskReconciler(
            repo_factory=self.repo_factory,
            queue=self.queue,
            executor=self.executor,
            service_name=self.config.service_name,
            poll_interval_seconds=self.config.poll_interval_seconds,
            lease_timeout_seconds=self.config.lease_timeout_seconds,
            reload_buffer_seconds=self.config.reload_buffer_seconds,
            leader_lock=self.leader_lock,
            track_unlogged_runs=self.config.track_unlogged_runs,
        )

        self._listener_task: Optional[asyncio.Task] = None
        self._reconciler_task: Optional[asyncio.Task] = None
        self._wake_task: Optional[asyncio.Task] = None
        self._terminate_task: Optional[asyncio.Task] = None
        self._started = False

    def _warn_on_lease_timeout(self) -> None:
        """A run whose execution_timeout >= lease would be falsely reclaimed as
        lost while still running, so warn about any registered handler at risk."""
        lease = self.config.lease_timeout_seconds
        for handler in self.registry.all():
            timeout = handler.execution_timeout_seconds
            if timeout is not None and timeout >= lease:
                logger.warning(
                    "scheduler.lease_timeout_too_small",
                    handler=handler.name,
                    execution_timeout_seconds=timeout,
                    lease_timeout_seconds=lease,
                )

    async def _prune_orphaned_system_tasks(self) -> None:
        """PAUSE + dequeue system tasks whose handler this build no longer
        registers (e.g. a handler was renamed/removed) so they stop being
        reloaded and re-run from a stale DB row."""
        known_names = [h.name for h in self.registry.system_handlers()]
        async with self.repo_factory() as repo:
            orphaned = await repo.pause_orphaned_system_tasks(
                self.config.service_name, known_names
            )
        for task_id in orphaned:
            await self.queue.remove(str(task_id))
        if orphaned:
            logger.info(
                "scheduler.bootstrap.orphans_paused", count=len(orphaned)
            )

    async def start(self) -> None:
        if not self.config.enabled:
            logger.info("scheduler.disabled")
            return
        if self._started:
            return
        self._started = True
        logger.info(
            "scheduler.starting",
            service_name=self.config.service_name,
            instance_id=self.config.instance_id,
        )
        self._warn_on_lease_timeout()
        # Materialize code-defined tasks, then load PG -> Redis.
        await bootstrap_system_tasks(
            self.repo_factory, self.registry, self.config.service_name
        )
        await self._prune_orphaned_system_tasks()
        await self.reconciler.reload_from_db()

        # Subscribe to the wake channel so an enqueue on any replica re-arms this
        # pod's listener (cross-pod fan-out); started before the loops so no early
        # wake is missed.
        self._wake_task = asyncio.ensure_future(self.queue.consume_wakes())
        # Subscribe to terminate signals so a run executing on this pod can be
        # cancelled from a request served by any replica.
        self._terminate_task = asyncio.ensure_future(self._consume_terminations())
        self._listener_task = asyncio.ensure_future(self.listener.run())
        self._reconciler_task = asyncio.ensure_future(self.reconciler.run())
        logger.info("scheduler.started")

    async def _consume_terminations(self) -> None:
        """Cancel locally-running occurrences in response to terminate signals.

        Every replica subscribes; only the pod actually running the given run id
        acts (the rest no-op). Best-effort: a missed signal just means the run is
        not terminated, which the caller can observe and retry.
        """
        try:
            async for run_id_str in self.queue.consume_terminations():
                try:
                    run_id = uuid.UUID(run_id_str)
                except (ValueError, AttributeError):
                    logger.warning("scheduler.terminate.invalid_run_id", run_id=run_id_str)
                    continue
                await self.executor.terminate(run_id)
        except asyncio.CancelledError:
            raise
        except Exception:  # pragma: no cover - subscriber is best-effort
            logger.warning("scheduler.terminate.subscriber_stopped")

    async def stop(self, drain_timeout: float = 30.0) -> None:
        if not self._started:
            return
        logger.info("scheduler.stopping")
        self.listener.stop()
        self.reconciler.stop()

        loops = (
            self._listener_task,
            self._reconciler_task,
            self._wake_task,
            self._terminate_task,
        )
        for task in loops:
            if task is not None:
                task.cancel()
        pending = [t for t in loops if t is not None]
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

        await self.executor.drain(timeout=drain_timeout)
        # Tear down the process pool used by isolated (pebble) handlers, if any.
        await self.executor.shutdown()
        # Dispose the engine only if this service created it (an injected engine
        # / session factory is owned by the host).
        if self._owns_engine and self._engine is not None:
            await self._engine.dispose()
        self._started = False
        logger.info("scheduler.stopped")
