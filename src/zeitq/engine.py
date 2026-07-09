"""Scheduler runtime engine.

Groups the moving parts that actually run the schedule:

- ``TaskExecutor`` - dispatches a popped ZSET member and runs the handler
  (async on the loop, sync on a worker thread, or ``isolate=True`` sync handlers
  in a pebble worker process for hard-enforced timeouts).
- ``TaskListener`` - sleeps until the next task is due (event-driven via the
  pub/sub wake fan-out, with a long safety-net backstop), then pops + dispatches.
- ``TaskReconciler`` - keeps Postgres (source of truth) and Redis in sync.
- ``bootstrap_system_tasks`` - materializes code-defined tasks on startup.

``SchedulerService`` (service.py) wires these together over their lifecycle.
"""

import asyncio
import datetime
import time
import traceback
import uuid
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Optional,
    Set,
)

import anyio
import structlog

from .db.engine import RepoFactory
from .db.models import ScheduledTask
from .schemas import RunStatus, ScheduleType, TaskStatus
from .queue import TaskQueue, parse_member
from .registry import Reschedule, SchedulerRegistry, TaskHandler
from .scheduling import (
    backoff_delay_seconds,
    compute_next_run,
    to_epoch_ms,
)
from .cron import next_run

if TYPE_CHECKING:
    from .leader import LeaderLock

logger = structlog.get_logger("zeitq.engine")


def _utcnow() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC)


@dataclass
class _ActiveRun:
    """Tracks a RUNNING logged occurrence so it can be terminated on request.

    ``inflight_task`` is the asyncio task awaiting the handler; ``future`` is the
    pebble process future for ``isolate=True`` handlers (cancelling it kills the
    worker). ``terminated`` distinguishes an intentional terminate from a
    shutdown-driven cancellation.
    """

    inflight_task: asyncio.Task
    future: Any = None
    terminated: bool = False


# ===========================================================================
# Executor
# ===========================================================================


class TaskExecutor:
    """Runs a popped ZSET member: async handlers on the event loop, sync ones on
    a worker thread. Dispatch is fire-and-forget (concurrent) and bounded by a
    semaphore; every task is isolated so one failure never affects another.

    DB work is bracketed into short sessions around the handler (never held while
    it runs). A normal member reschedules/retries; an ad-hoc member (see
    :func:`parse_member`) runs once, never reschedules/retries, and runs unless
    the task is DELETED.

    Handlers marked ``isolate=True`` run in a separate process (pebble) so their
    ``execution_timeout_seconds`` is hard-enforced - on timeout pebble kills the
    worker process, unlike a threadpool timeout which only stops waiting while
    the thread keeps running. The process pool is created lazily on first use.
    """

    def __init__(
        self,
        *,
        repo_factory: RepoFactory,
        registry: SchedulerRegistry,
        queue: TaskQueue,
        instance_id: str,
        max_concurrency: int,
        lease_timeout_seconds: int = 900,
        max_backoff_seconds: int = 0,
        isolate_max_workers: int = 4,
        handler_missing_retry_delay_seconds: int = 30,
        track_unlogged_runs: bool = True,
    ) -> None:
        self.repo_factory = repo_factory
        self.registry = registry
        self.queue = queue
        self.instance_id = instance_id
        self.lease_timeout_seconds = lease_timeout_seconds
        self.max_backoff_seconds = max_backoff_seconds
        self.isolate_max_workers = isolate_max_workers
        self.handler_missing_retry_delay_seconds = handler_missing_retry_delay_seconds
        self.track_unlogged_runs = track_unlogged_runs
        self._semaphore = asyncio.Semaphore(max_concurrency)
        self._inflight: Set[asyncio.Task] = set()
        # Logged RUNNING occurrences on this pod, keyed by run id, so a terminate
        # request routed here can cancel the right one.
        self._active_runs: Dict[uuid.UUID, _ActiveRun] = {}
        # Lazily-created pebble ProcessPool for isolate=True handlers.
        self._process_pool = None

    # --- dispatch ----------------------------------------------------------

    def submit(self, member: str) -> asyncio.Task:
        """Launch execution without blocking the listener (concurrent dispatch)."""
        task = asyncio.ensure_future(self._run_guarded(member))
        self._inflight.add(task)
        task.add_done_callback(self._inflight.discard)
        return task

    @property
    def inflight_count(self) -> int:
        return len(self._inflight)

    async def drain(self, timeout: float = 30.0) -> None:
        """Wait for in-flight tasks to finish (best-effort) on shutdown."""
        if not self._inflight:
            return
        await asyncio.wait(set(self._inflight), timeout=timeout)

    async def terminate(self, run_id: uuid.UUID) -> bool:
        """Cancel a RUNNING logged occurrence executing on this pod.

        Returns True if the run was found locally and cancellation was signalled;
        False if this pod is not running it (another replica owns it). The cancel
        surfaces in ``_execute`` as a CancelledError, which finalizes the run as
        CANCELLED. For ``isolate=True`` handlers the pebble worker is killed.
        """
        entry = self._active_runs.get(run_id)
        if entry is None:
            return False
        entry.terminated = True
        if entry.future is not None:
            try:
                entry.future.cancel()  # terminates the pebble worker process
            except Exception:  # pragma: no cover - best-effort process kill
                logger.warning("scheduler.run.terminate_future_failed", run_id=str(run_id))
        if not entry.inflight_task.done():
            entry.inflight_task.cancel()
        logger.info("scheduler.run.terminate_signalled", run_id=str(run_id))
        return True

    async def _run_guarded(self, member: str) -> None:
        # Outermost guard: a failure here must never escape to the event loop.
        try:
            async with self._semaphore:
                await self._execute(member)
        except Exception:  # pragma: no cover - defensive isolation
            logger.error(
                "scheduler.task.unhandled_error",
                member=member,
                error=traceback.format_exc(),
            )

    # --- execution ---------------------------------------------------------

    async def _execute(self, member: str) -> None:
        task_id, is_adhoc = parse_member(member)
        try:
            task_uuid = uuid.UUID(task_id)
        except (ValueError, AttributeError):
            logger.warning("scheduler.task.invalid_id", member=member)
            return

        # Session A: load the task and (if logged) open a run row.
        async with self.repo_factory() as repo:
            task = await repo.get_task(task_uuid)
            if task is None:
                logger.warning("scheduler.task.not_found", task_id=task_id)
                return
            # Ad-hoc triggers run unless the task is deleted; scheduled
            # occurrences only run while ACTIVE.
            if is_adhoc:
                if task.status == TaskStatus.DELETED:
                    logger.info("scheduler.task.skipped_deleted", task_id=task_id)
                    return
            elif task.status != TaskStatus.ACTIVE:
                logger.info(
                    "scheduler.task.skipped_inactive",
                    task_id=task_id,
                    status=str(task.status),
                )
                return

            scheduled_for = None if is_adhoc else task.next_run_at
            attempt = 1 if is_adhoc else (task.current_retry or 0) + 1
            log = logger.bind(
                task_id=str(task.id),
                task_name=task.name,
                handler=task.handler_name,
                attempt=attempt,
                instance_id=self.instance_id,
                adhoc=is_adhoc,
            )

            # Resolve the handler before opening a run row. During a rolling
            # deploy a pod may pop a task whose handler this build has not
            # registered yet; re-enqueue with a short delay instead of failing so
            # the occurrence is not lost, no attempt is consumed, and a one_shot
            # task is never marked FAILED. (Resolving first also avoids leaving an
            # orphan RUNNING run row that the reconciler would later reclaim.)
            handler = self.registry.get(task.handler_name)
            if handler is None:
                delay = self.handler_missing_retry_delay_seconds
                retry_at = _utcnow() + datetime.timedelta(seconds=delay)
                log.warning(
                    "scheduler.run.handler_deferred",
                    retry_in_seconds=delay,
                    retry_at=retry_at.isoformat(),
                )
                if is_adhoc:
                    await self.queue.enqueue_adhoc(task_id, retry_at)
                else:
                    await self.queue.enqueue(task_id, retry_at)
                return

            # Optional overlap guard: if a prior run for this task is still
            # RUNNING, skip this scheduled occurrence and advance to the next one
            # rather than running two at once. Ad-hoc triggers always run. For
            # log_runs=False tasks (no Postgres run row) the in-flight state lives
            # only in the Redis running registry, so consult that too.
            overlap_active = False
            if not is_adhoc and getattr(task, "skip_if_running", False):
                overlap_active = await repo.has_active_run(task.id)
                if (
                    not overlap_active
                    and not task.log_runs
                    and self.track_unlogged_runs
                ):
                    overlap_active = await self.queue.is_running(
                        str(task.id), to_epoch_ms(_utcnow())
                    )
            if overlap_active:
                now = _utcnow()
                next_at = compute_next_run(
                    task,
                    after=now,
                    scheduled_for=task.next_run_at,
                    backfill=getattr(task, "backfill_missed", False),
                )
                await repo.set_schedule_state(
                    task.id,
                    next_run_at=next_at,
                    current_retry=0,
                    status=TaskStatus.COMPLETED if next_at is None else None,
                )
                log.info(
                    "scheduler.run.overlap_skipped",
                    next_run_at=next_at.isoformat() if next_at else None,
                )
                if next_at is not None:
                    await self.queue.enqueue(str(task.id), next_at)
                return

            run = None
            if task.log_runs:
                meta = {"schedule_type": str(task.schedule_type)}
                if is_adhoc:
                    meta["trigger"] = "manual"
                run = await repo.create_run(
                    task_id=task.id,
                    scheduled_for=scheduled_for,
                    attempt=attempt,
                    instance_id=self.instance_id,
                    lease_expires_at=_utcnow()
                    + datetime.timedelta(seconds=self.lease_timeout_seconds),
                    meta=meta,
                )
                if run is None:
                    # Another pod already claimed this scheduled occurrence.
                    log.info("scheduler.run.duplicate_skipped")
                    return
                log = log.bind(run_id=str(run.id))

        # Scheduled log_runs=False occurrences have no Postgres run row, so track
        # them in the Redis running registry instead: this lets the reconciler
        # skip re-enqueuing in-flight tasks and reclaim ones whose lease expires
        # (pod died). Ad-hoc and log_runs=True occurrences are unaffected.
        registry_tracked = (
            self.track_unlogged_runs
            and run is None
            and not is_adhoc
            and not task.log_runs
        )
        if registry_tracked:
            await self.queue.mark_running(
                str(task.id),
                _utcnow() + datetime.timedelta(seconds=self.lease_timeout_seconds),
            )
        log.info("scheduler.run.started")

        if run is not None:
            heartbeat = asyncio.ensure_future(self._run_heartbeat(run.id))
        elif registry_tracked:
            heartbeat = asyncio.ensure_future(self._run_redis_heartbeat(str(task.id)))
        else:
            heartbeat = None
        started = time.monotonic()
        # Run the handler in an inner task so a terminate request can cancel it
        # (and the surrounding logic can still finalize the run) without taking
        # down the dispatch guard. Logged runs are registered so the terminate
        # signal can find and cancel this exact occurrence.
        inflight_task = asyncio.ensure_future(
            self._invoke(handler, task, run.id if run is not None else None)
        )
        if run is not None:
            self._active_runs[run.id] = _ActiveRun(inflight_task=inflight_task)
        try:
            try:
                result = await inflight_task
            except asyncio.CancelledError:
                entry = self._active_runs.get(run.id) if run is not None else None
                if entry is not None and entry.terminated:
                    duration_ms = int((time.monotonic() - started) * 1000)
                    log.info("scheduler.run.terminated", duration_ms=duration_ms)
                    await self._on_cancelled(
                        task,
                        run_id=run.id,
                        is_adhoc=is_adhoc,
                        duration_ms=duration_ms,
                        log=log,
                    )
                    return
                # Not an intentional terminate (e.g. pod shutdown): propagate.
                raise
            except Exception:
                duration_ms = int((time.monotonic() - started) * 1000)
                log.error("scheduler.run.failed", duration_ms=duration_ms)
                await self._on_failure(
                    task,
                    run_id=run.id if run else None,
                    attempt=attempt,
                    is_adhoc=is_adhoc,
                    error=traceback.format_exc(),
                    duration_ms=duration_ms,
                    log=log,
                )
                return

            duration_ms = int((time.monotonic() - started) * 1000)
            # Keep the heartbeat renewing the lease until the completion write
            # has committed (it is retried inside _on_success). Otherwise a slow
            # or retried commit could let the lease expire, the run be reclaimed
            # as lost, and a successful occurrence be re-run.
            await self._on_success(
                task,
                run_id=run.id if run else None,
                is_adhoc=is_adhoc,
                result=result,
                duration_ms=duration_ms,
                log=log,
            )
        finally:
            if not inflight_task.done():
                inflight_task.cancel()
            await self._stop_heartbeat(heartbeat)
            if registry_tracked:
                await self.queue.clear_running(str(task.id))
            if run is not None:
                self._active_runs.pop(run.id, None)

    # --- heartbeat ---------------------------------------------------------

    async def _run_heartbeat(self, run_id: uuid.UUID) -> None:
        """Periodically extend a run's lease so it is not reclaimed as lost."""
        interval = max(self.lease_timeout_seconds / 3.0, 1.0)
        try:
            while True:
                await asyncio.sleep(interval)
                async with self.repo_factory() as repo:
                    await repo.renew_lease(
                        run_id,
                        _utcnow()
                        + datetime.timedelta(seconds=self.lease_timeout_seconds),
                    )
        except asyncio.CancelledError:
            raise
        except Exception:  # pragma: no cover - heartbeat must never crash a run
            logger.warning("scheduler.run.heartbeat_failed", run_id=str(run_id))

    async def _run_redis_heartbeat(self, task_id: str) -> None:
        """Extend a log_runs=False task's Redis running lease until it completes.

        Mirrors :meth:`_run_heartbeat` but renews the running-registry score
        rather than a Postgres run row (unlogged occurrences have no run row), so
        the reconciler does not reclaim a still-running occurrence as lost.
        """
        interval = max(self.lease_timeout_seconds / 3.0, 1.0)
        try:
            while True:
                await asyncio.sleep(interval)
                await self.queue.mark_running(
                    task_id,
                    _utcnow()
                    + datetime.timedelta(seconds=self.lease_timeout_seconds),
                )
        except asyncio.CancelledError:
            raise
        except Exception:  # pragma: no cover - heartbeat must never crash a run
            logger.warning("scheduler.run.redis_heartbeat_failed", task_id=task_id)

    @staticmethod
    async def _stop_heartbeat(heartbeat: Optional[asyncio.Task]) -> None:
        if heartbeat is None:
            return
        heartbeat.cancel()
        try:
            await heartbeat
        except (asyncio.CancelledError, Exception):
            pass

    # --- completion --------------------------------------------------------

    async def _write_with_retry(self, write, log, *, attempts: int = 3) -> None:
        """Run a repo write (opening a fresh session) with bounded retries.

        Used for the success-completion write so a transient commit failure does
        not strand a SUCCESS run with a stale ``next_run_at`` (which would re-run
        the occurrence). On final failure the exception propagates: the run stays
        RUNNING and the reconciler reclaims it (at-least-once), so handlers must
        be idempotent.
        """
        for attempt in range(1, attempts + 1):
            try:
                async with self.repo_factory() as repo:
                    await write(repo)
                return
            except Exception as exc:
                if attempt >= attempts:
                    log.error("scheduler.run.commit_failed", attempts=attempts)
                    raise
                log.warning(
                    "scheduler.run.commit_retry", attempt=attempt, error=str(exc)
                )
                await asyncio.sleep(0.2 * (2 ** (attempt - 1)))

    async def _on_cancelled(
        self,
        task: ScheduledTask,
        *,
        run_id: uuid.UUID,
        is_adhoc: bool,
        duration_ms: int,
        log,
    ) -> None:
        """Finalize a terminated run as CANCELLED.

        The occurrence is not retried. For a scheduled task the schedule advances
        to the next occurrence (so termination kills only the current run, not the
        schedule); an ad-hoc run simply records CANCELLED.
        """
        error = "Terminated by operator"
        if is_adhoc:
            await self._write_with_retry(
                lambda repo: repo.finish_run(
                    run_id,
                    status=RunStatus.CANCELLED,
                    error=error,
                    duration_ms=duration_ms,
                ),
                log,
            )
            log.info("scheduler.run.cancelled", duration_ms=duration_ms)
            return

        now = _utcnow()
        next_at = compute_next_run(
            task,
            after=now,
            scheduled_for=task.next_run_at,
            backfill=getattr(task, "backfill_missed", False),
        )
        status = TaskStatus.COMPLETED if next_at is None else None

        async def write(repo):
            await repo.finish_run(
                run_id,
                status=RunStatus.CANCELLED,
                error=error,
                duration_ms=duration_ms,
            )
            await repo.set_schedule_state(
                task.id,
                next_run_at=next_at,
                current_retry=0,
                status=status,
            )

        await self._write_with_retry(write, log)
        if next_at is not None:
            await self.queue.enqueue(str(task.id), next_at)
        log.info(
            "scheduler.run.cancelled",
            duration_ms=duration_ms,
            next_run_at=next_at.isoformat() if next_at else None,
        )

    async def _on_success(
        self,
        task: ScheduledTask,
        *,
        run_id: Optional[uuid.UUID],
        is_adhoc: bool,
        result: Any,
        duration_ms: int,
        log,
    ) -> None:
        output = self._normalize_output(result)
        # A handler may reschedule itself from within by returning a Reschedule.
        self_reschedule_at = (
            result.at if isinstance(result, Reschedule) else None
        )
        if is_adhoc:
            # Manual one-off: record success only, never reschedule (a
            # self-reschedule directive is ignored for ad-hoc runs).
            if run_id is not None:
                await self._write_with_retry(
                    lambda repo: repo.finish_run(
                        run_id,
                        status=RunStatus.SUCCESS,
                        output=output,
                        duration_ms=duration_ms,
                    ),
                    log,
                )
            log.info("scheduler.run.succeeded", duration_ms=duration_ms)
            return

        now = _utcnow()
        if self_reschedule_at is not None:
            # Handler asked to run again at a specific time; stay ACTIVE.
            next_at = self_reschedule_at
            status = None
        else:
            next_at = compute_next_run(
                task,
                after=now,
                scheduled_for=task.next_run_at,
                backfill=getattr(task, "backfill_missed", False),
            )
            # one_shot (or no recurring schedule): mark completed.
            status = TaskStatus.COMPLETED if next_at is None else None
        await self._write_with_retry(
            lambda repo: repo.complete_run_and_reschedule(
                run_id=run_id,
                output=output,
                duration_ms=duration_ms,
                task_id=task.id,
                next_run_at=next_at,
                current_retry=0,
                last_run_at=now,
                status=status,
                # A success clears the consecutive-failure streak (auto-pause).
                consecutive_failures=0,
            ),
            log,
        )
        log.info("scheduler.run.succeeded", duration_ms=duration_ms)
        if next_at is None:
            log.info("scheduler.task.completed")
        else:
            await self.queue.enqueue(str(task.id), next_at)
            log.info("scheduler.task.rescheduled", next_run_at=next_at.isoformat())

    async def _on_failure(
        self,
        task: ScheduledTask,
        *,
        run_id: Optional[uuid.UUID],
        attempt: int,
        is_adhoc: bool,
        error: str,
        duration_ms: Optional[int],
        log,
    ) -> None:
        """Close a failed run and (scheduled only) apply the retry policy."""
        async with self.repo_factory() as repo:
            if is_adhoc:
                # Manual one-off failures are recorded but never retried.
                if run_id is not None:
                    await repo.finish_run(
                        run_id,
                        status=RunStatus.FAILED,
                        error=error,
                        duration_ms=duration_ms,
                    )
                return
            await self.handle_failed_attempt(
                repo,
                task,
                attempt,
                log,
                run_id=run_id,
                error=error,
                duration_ms=duration_ms,
                run_status=RunStatus.FAILED,
            )

    async def _invoke(
        self,
        handler: TaskHandler,
        task: ScheduledTask,
        run_id: Optional[uuid.UUID] = None,
    ) -> Any:
        payload: Dict[str, Any] = task.payload or {}

        # Auto-inject a DB session for handlers that declare a "session"
        # parameter but don't receive one in their task payload.  This is the
        # standard pattern for task handlers that need database access — they
        # declare ``async def my_task(session)`` and the session is provided
        # automatically.  Isolated handlers (separate process) skip injection
        # since they cannot share a DB session.
        needs_session = (
            not handler.isolate
            and "session" in handler.required_params
            and "session" not in payload
        )

        if needs_session:
            async with self.repo_factory() as repo:
                kwargs = self._build_kwargs(handler, {**payload, "session": repo.session})
                timeout = task.execution_timeout_seconds
                if handler.is_async:
                    coro = handler.func(**kwargs)
                else:
                    coro = anyio.to_thread.run_sync(lambda: handler.func(**kwargs))
                if timeout:
                    return await asyncio.wait_for(coro, timeout=timeout)
                return await coro

        kwargs = self._build_kwargs(handler, payload)
        timeout = task.execution_timeout_seconds

        if handler.isolate:
            # Hard-timeout path: pebble runs the sync handler in a worker process
            # and terminates it on timeout (raising a TimeoutError that flows into
            # the normal failure/retry handling).
            return await self._invoke_isolated(handler, kwargs, timeout, run_id)

        if handler.is_async:
            coro = handler.func(**kwargs)
        else:
            coro = anyio.to_thread.run_sync(lambda: handler.func(**kwargs))

        if timeout:
            return await asyncio.wait_for(coro, timeout=timeout)
        return await coro

    def _get_process_pool(self):
        """Lazily create the shared pebble ProcessPool for isolated handlers."""
        if self._process_pool is None:
            from pebble import ProcessPool

            self._process_pool = ProcessPool(max_workers=self.isolate_max_workers)
        return self._process_pool

    async def _invoke_isolated(
        self,
        handler: TaskHandler,
        kwargs: Dict[str, Any],
        timeout: Optional[int],
        run_id: Optional[uuid.UUID] = None,
    ) -> Any:
        from concurrent.futures import TimeoutError as FuturesTimeoutError

        pool = self._get_process_pool()
        future = pool.schedule(handler.func, kwargs=kwargs, timeout=timeout)
        # Expose the process future so terminate() can kill the worker; cancelling
        # the asyncio wrapper alone would not stop the running process.
        if run_id is not None:
            entry = self._active_runs.get(run_id)
            if entry is not None:
                entry.future = future
        try:
            return await asyncio.wrap_future(future)
        except FuturesTimeoutError as exc:
            # Normalize to asyncio.TimeoutError so it reads the same as the
            # threadpool path in logs/handlers; the worker has been killed.
            raise asyncio.TimeoutError(
                f"isolated handler '{handler.name}' exceeded timeout of {timeout}s"
            ) from exc
        except asyncio.CancelledError:
            # Terminate requested: make sure the worker process is killed too.
            future.cancel()
            raise

    async def shutdown(self) -> None:
        """Tear down the process pool (if one was created)."""
        pool = self._process_pool
        if pool is None:
            return
        self._process_pool = None
        try:
            pool.stop()
            await anyio.to_thread.run_sync(pool.join)
        except Exception:  # pragma: no cover - best-effort shutdown
            logger.warning("scheduler.executor.pool_shutdown_failed")

    @staticmethod
    def _build_kwargs(
        handler: TaskHandler, payload: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Map the task payload onto the handler signature, failing fast.

        Passes the full payload to ``**kwargs`` handlers; otherwise filters to the
        handler's named parameters and rejects payloads missing a required arg.
        """
        if handler.accepts_var_kwargs:
            kwargs = dict(payload)
        else:
            kwargs = {k: v for k, v in payload.items() if k in handler.param_names}
        missing = handler.required_params - kwargs.keys()
        if missing:
            raise ValueError(
                f"Task handler '{handler.name}' missing required "
                f"argument(s): {', '.join(sorted(missing))}"
            )
        return kwargs

    @staticmethod
    def _normalize_output(result: Any) -> Dict[str, Any]:
        if result is None:
            return {}
        if isinstance(result, Reschedule):
            return result.output or {}
        if isinstance(result, dict):
            return result
        return {"result": repr(result)}

    # --- retry policy ------------------------------------------------------

    async def handle_failed_attempt(
        self,
        repo,
        task: ScheduledTask,
        attempt: int,
        log,
        *,
        run_id: Optional[uuid.UUID] = None,
        error: Optional[str] = None,
        duration_ms: Optional[int] = None,
        run_status: RunStatus = RunStatus.FAILED,
    ) -> None:
        """Apply the retry/backoff policy after a failed (or lost) attempt.

        Takes ``repo`` so the caller owns the session; the reconciler reuses this
        to route lost runs (crashed pods) through the exact same policy. The run
        row and the task's schedule state are updated in a single transaction.
        """
        now = _utcnow()
        if attempt < task.max_retries:
            delay = backoff_delay_seconds(
                task.retry_backoff_base_seconds, attempt, self.max_backoff_seconds
            )
            retry_at = now + datetime.timedelta(seconds=delay)
            # Keep next_run_at == retry time so the ZSET and the reconciler agree.
            await repo.fail_run_and_apply_retry(
                run_id=run_id,
                run_status=run_status,
                error=error,
                duration_ms=duration_ms,
                task_id=task.id,
                next_run_at=retry_at,
                current_retry=attempt,
            )
            await self.queue.enqueue(str(task.id), retry_at)
            log.warning(
                "scheduler.run.retry_scheduled",
                next_attempt=attempt + 1,
                retry_in_seconds=delay,
                retry_at=retry_at.isoformat(),
            )
            return

        # Retries exhausted for this occurrence.
        next_at = compute_next_run(
            task,
            after=now,
            scheduled_for=task.next_run_at,
            backfill=getattr(task, "backfill_missed", False),
        )
        if next_at is None:
            await repo.fail_run_and_apply_retry(
                run_id=run_id,
                run_status=run_status,
                error=error,
                duration_ms=duration_ms,
                task_id=task.id,
                next_run_at=None,
                current_retry=0,
                last_run_at=now,
                status=TaskStatus.FAILED,
            )
            log.error("scheduler.task.failed_exhausted")
            return
        # This occurrence has fully failed: advance the consecutive-failure
        # streak and auto-pause if the per-task threshold is reached, so a
        # permanently-broken task stops looping forever.
        consecutive = (getattr(task, "consecutive_failures", 0) or 0) + 1
        threshold = getattr(task, "max_consecutive_failures", None)
        if threshold and consecutive >= threshold:
            await repo.fail_run_and_apply_retry(
                run_id=run_id,
                run_status=run_status,
                error=error,
                duration_ms=duration_ms,
                task_id=task.id,
                next_run_at=None,
                current_retry=0,
                last_run_at=now,
                status=TaskStatus.PAUSED,
                consecutive_failures=consecutive,
            )
            await self.queue.remove(str(task.id))
            log.error(
                "scheduler.task.auto_paused",
                consecutive_failures=consecutive,
                max_consecutive_failures=threshold,
            )
            return

        # Recurring task: skip this occurrence and move to the next one.
        await repo.fail_run_and_apply_retry(
            run_id=run_id,
            run_status=run_status,
            error=error,
            duration_ms=duration_ms,
            task_id=task.id,
            next_run_at=next_at,
            current_retry=0,
            last_run_at=now,
            consecutive_failures=consecutive,
        )
        await self.queue.enqueue(str(task.id), next_at)
        log.warning(
            "scheduler.task.retries_exhausted_skipped",
            next_run_at=next_at.isoformat(),
            consecutive_failures=consecutive,
        )


# ===========================================================================
# Listener
# ===========================================================================

# When at capacity, re-check this often instead of sleeping the full interval
# (freeing a concurrency slot does not raise the wake event).
_SATURATED_SLEEP_SECONDS = 0.5


class TaskListener:
    """Sleeps until the earliest task is due (capped by ``safety_interval``),
    wakes early when a sooner task is enqueued on *any* replica (via the Redis
    pub/sub wake fan-out), then atomically pops due tasks one at a time and hands
    each to the executor. The atomic Lua pop makes this safe across replicas.

    ``safety_interval_seconds`` is only a backstop: the wake fan-out drives
    latency, so this can be long. If a best-effort wake message is ever missed,
    the listener still re-checks within this interval (and the leader
    reconciler's periodic re-enqueue re-publishes a wake).
    """

    def __init__(
        self,
        *,
        queue: TaskQueue,
        executor: TaskExecutor,
        safety_interval_seconds: float,
        max_concurrency: int,
    ) -> None:
        self.queue = queue
        self.executor = executor
        self.safety_interval_seconds = safety_interval_seconds
        self.max_concurrency = max_concurrency
        self._running = False

    async def run(self) -> None:
        self._running = True
        logger.info(
            "scheduler.listener.started",
            safety_interval=self.safety_interval_seconds,
        )
        try:
            while self._running:
                saturated = await self._drain_due()
                sleep_for = await self._compute_sleep(saturated)
                if sleep_for > 0:
                    await self.queue.wait_wake(sleep_for)
        except asyncio.CancelledError:
            logger.info("scheduler.listener.cancelled")
            raise
        finally:
            self._running = False

    def stop(self) -> None:
        self._running = False
        self.queue.wake()

    async def _drain_due(self) -> bool:
        """Pop and dispatch all currently-due tasks. Returns True if capacity-bound."""
        self.queue.clear_wake()
        while self._running:
            capacity = self.max_concurrency - self.executor.inflight_count
            if capacity <= 0:
                return True
            now_ms = int(_utcnow().timestamp() * 1000)
            # Batch the pop up to the remaining capacity to cut Redis round-trips.
            popped = await self.queue.pop_due(now_ms, limit=capacity)
            if not popped:
                return False
            for member in popped:
                logger.info("scheduler.listener.popped", member=member)
                self.executor.submit(member)
        return False

    async def _compute_sleep(self, saturated: bool) -> float:
        if saturated:
            return _SATURATED_SLEEP_SECONDS
        nxt = await self.queue.peek_min()
        if nxt is None:
            return self.safety_interval_seconds
        _, score_ms = nxt
        delay = score_ms / 1000.0 - _utcnow().timestamp()
        if delay <= 0:
            # Due now (e.g. capacity just freed) - loop again promptly.
            return 0.0
        return min(delay, self.safety_interval_seconds)


# ===========================================================================
# Reconciler
# ===========================================================================


class TaskReconciler:
    """Periodically reconciles Postgres (source of truth) and Redis:

    1. Reload: re-add active tasks to the ZSET (recovers from a Redis flush);
       tasks with a currently-running run are skipped to avoid duplicate runs.
    2. Requeue lost runs: a run still 'running' past the lease window means its
       pod died, so mark it 'lost' and route it through the normal retry policy.
    """

    def __init__(
        self,
        *,
        repo_factory: RepoFactory,
        queue: TaskQueue,
        executor: TaskExecutor,
        service_name: str,
        poll_interval_seconds: float,
        lease_timeout_seconds: int,
        reload_buffer_seconds: float = 30.0,
        leader_lock: Optional["LeaderLock"] = None,
        track_unlogged_runs: bool = True,
    ) -> None:
        self.repo_factory = repo_factory
        self.queue = queue
        self.executor = executor
        self.service_name = service_name
        self.poll_interval_seconds = poll_interval_seconds
        self.lease_timeout_seconds = lease_timeout_seconds
        self.reload_buffer_seconds = reload_buffer_seconds
        self.leader_lock = leader_lock
        self.track_unlogged_runs = track_unlogged_runs
        self._running = False

    async def run(self) -> None:
        self._running = True
        logger.info("scheduler.reconciler.started", interval=self.poll_interval_seconds)
        try:
            while self._running:
                await asyncio.sleep(self.poll_interval_seconds)
                if not self._running:
                    break
                # Only the leader reconciles, so N replicas do not each run the
                # full reconcile (and re-enqueue) every cycle. Non-leaders keep
                # trying so failover is automatic.
                if self.leader_lock is not None:
                    is_leader = await self.leader_lock.acquire_or_renew()
                    if not is_leader:
                        continue
                await self.reconcile_once()
        except asyncio.CancelledError:
            logger.info("scheduler.reconciler.cancelled")
            raise
        finally:
            self._running = False
            if self.leader_lock is not None:
                try:
                    await self.leader_lock.release()
                except Exception:  # pragma: no cover - best-effort release
                    logger.warning("scheduler.reconciler.leader_release_failed")

    def stop(self) -> None:
        self._running = False

    async def reconcile_once(self) -> None:
        # Order matters: free lost tasks first so the reload can re-enqueue them.
        # Reclaim expired Redis running entries (log_runs=False) before the
        # reload so it no longer sees them as in-flight and can re-enqueue them.
        try:
            await self.reclaim_lost_redis_runs()
        except Exception:
            logger.exception("scheduler.reconciler.reclaim_redis_failed")
        try:
            await self.requeue_lost_runs()
        except Exception:
            logger.exception("scheduler.reconciler.requeue_failed")
        try:
            await self.reload_from_db()
        except Exception:
            logger.exception("scheduler.reconciler.reload_failed")

    async def reload_from_db(self) -> int:
        """Ensure active tasks due within the reload window are present in the ZSET.

        Only tasks due before the next reconcile (``poll_interval + buffer``) are
        reloaded; far-future tasks were already enqueued on create/update and the
        reload is additive-only, so narrowing it cannot drop a due task.
        """
        horizon = _utcnow() + datetime.timedelta(
            seconds=self.poll_interval_seconds + self.reload_buffer_seconds
        )
        async with self.repo_factory() as repo:
            tasks = await repo.list_due_tasks(self.service_name, horizon)
            running = await repo.running_task_ids()
        # log_runs=False occurrences have no Postgres run row; their in-flight
        # state lives in the Redis running registry. Union it in so the reload
        # does not re-enqueue (and thus duplicate) a currently-running occurrence.
        redis_running = (
            await self.queue.running_ids() if self.track_unlogged_runs else set()
        )
        reloaded = 0
        for task in tasks:
            if (
                task.id in running
                or str(task.id) in redis_running
                or task.next_run_at is None
            ):
                continue
            await self.queue.enqueue(str(task.id), task.next_run_at)
            reloaded += 1
        if reloaded:
            logger.info("scheduler.reconciler.reloaded", count=reloaded)
        return reloaded

    async def requeue_lost_runs(self) -> int:
        now = _utcnow()
        fallback_cutoff = now - datetime.timedelta(seconds=self.lease_timeout_seconds)
        async with self.repo_factory() as repo:
            stuck = await repo.find_stuck_runs(now, fallback_cutoff)
        error = "Lease expired; pod presumed dead"
        requeued = 0
        for run in stuck:
            async with self.repo_factory() as repo:
                task = await repo.get_task(run.task_id)
                if task is None or task.status != TaskStatus.ACTIVE:
                    # Task gone/inactive: just close the lost run, do not requeue.
                    await repo.finish_run(
                        run.id, status=RunStatus.LOST, error=error
                    )
                    continue
                log = logger.bind(
                    task_id=str(task.id),
                    run_id=str(run.id),
                    attempt=run.attempt,
                )
                log.warning("scheduler.run.lost_requeue")
                # Mark the run LOST and apply the retry policy in one transaction.
                await self.executor.handle_failed_attempt(
                    repo,
                    task,
                    run.attempt,
                    log,
                    run_id=run.id,
                    error=error,
                    run_status=RunStatus.LOST,
                )
            requeued += 1
        if requeued:
            logger.info("scheduler.reconciler.requeued_lost", count=requeued)
        return requeued

    async def reclaim_lost_redis_runs(self) -> int:
        """Re-enqueue log_runs=False occurrences whose Redis lease has expired.

        These have no Postgres run row, so :meth:`requeue_lost_runs` cannot see
        them. An expired running-registry entry means the owning pod died
        mid-run; we re-enqueue the occurrence (at-least-once - handlers must be
        idempotent) and the atomic pop removes the stale entry so the reload no
        longer treats it as in-flight. Inactive/deleted tasks are simply dropped.
        """
        if not self.track_unlogged_runs:
            return 0
        now_ms = to_epoch_ms(_utcnow())
        reclaimed = 0
        while True:
            expired = await self.queue.pop_expired_running(now_ms, limit=100)
            if not expired:
                break
            for task_id in expired:
                try:
                    task_uuid = uuid.UUID(task_id)
                except (ValueError, AttributeError):
                    logger.warning("scheduler.reconciler.reclaim_invalid_id", member=task_id)
                    continue
                async with self.repo_factory() as repo:
                    task = await repo.get_task(task_uuid)
                if (
                    task is None
                    or task.status != TaskStatus.ACTIVE
                    or task.next_run_at is None
                ):
                    continue
                logger.warning(
                    "scheduler.run.redis_lost_requeue",
                    task_id=task_id,
                    task_name=task.name,
                )
                await self.queue.enqueue(task_id, task.next_run_at)
                reclaimed += 1
            if len(expired) < 100:
                break
        if reclaimed:
            logger.info("scheduler.reconciler.reclaimed_redis_lost", count=reclaimed)
        return reclaimed


# ===========================================================================
# Startup bootstrap (code-defined "system" tasks)
# ===========================================================================


def _initial_next_run(handler: TaskHandler) -> Optional[datetime.datetime]:
    now = _utcnow()
    if handler.schedule_type == ScheduleType.CRON:
        return next_run(
            handler.cron_expression, from_dt=now, tz=handler.timezone or "UTC"
        ).astimezone(datetime.UTC)
    if handler.schedule_type == ScheduleType.INTERVAL:
        return now + datetime.timedelta(seconds=handler.interval_seconds or 0)
    # one_shot: run as soon as the scheduler picks it up.
    return now


async def bootstrap_system_tasks(
    repo_factory: RepoFactory,
    registry: SchedulerRegistry,
    service_name: str,
) -> int:
    """Idempotently materialize every ``@scheduler.task(is_system=True)`` handler
    as an atomic ``scheduled_task`` row. Redeploys refresh the definition but
    preserve an existing ``next_run_at`` so schedules are not reset.
    """
    count = 0
    for handler in registry.system_handlers():
        next_at = _initial_next_run(handler)
        async with repo_factory() as repo:
            await repo.upsert_system_task(
                name=handler.name,
                handler_name=handler.name,
                service_name=service_name,
                schedule_type=handler.schedule_type,
                cron_expression=handler.cron_expression,
                interval_seconds=handler.interval_seconds,
                timezone=handler.timezone,
                max_retries=handler.max_retries,
                retry_backoff_base_seconds=handler.retry_backoff_base_seconds,
                max_consecutive_failures=handler.max_consecutive_failures,
                skip_if_running=handler.skip_if_running,
                backfill_missed=handler.backfill_missed,
                execution_timeout_seconds=handler.execution_timeout_seconds,
                next_run_at=next_at,
                payload=handler.payload,
                log_runs=handler.log_runs,
            )
        count += 1
        logger.info(
            "scheduler.bootstrap.system_task",
            handler=handler.name,
            schedule_type=str(handler.schedule_type),
        )
    if count:
        logger.info("scheduler.bootstrap.completed", system_tasks=count)
    return count
