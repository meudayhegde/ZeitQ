"""Task registry and the ``@task`` decorator.

Unlike the service this was extracted from, the registry does not read a global
config singleton at import time. Per-task retry defaults fall back to the
constants below when not supplied, and the
``execution_timeout_seconds < lease_timeout`` check is deferred to
:meth:`zeitq.SchedulerService.start` (which warns) so importing handlers never
requires runtime config.
"""

import datetime
import inspect
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import structlog

from .schemas import ScheduleType
from .scheduling import overlap_risk_reason

logger = structlog.get_logger("zeitq.registry")

# Fallback retry policy when ``@task`` does not specify one. Mirrors the
# ZeitqConfig defaults but kept independent so the registry has no import-time
# dependency on runtime configuration.
DEFAULT_MAX_RETRIES = 3
DEFAULT_BACKOFF_BASE_SECONDS = 60

_NAMED_KINDS = (
    inspect.Parameter.POSITIONAL_OR_KEYWORD,
    inspect.Parameter.KEYWORD_ONLY,
)


@dataclass
class Reschedule:
    """Return value a task handler can use to reschedule itself from within.

    When a handler returns a ``Reschedule``, the executor advances the task's
    ``next_run_at`` to ``at`` and keeps it ACTIVE (instead of completing a
    one_shot task or deriving the next cron/interval occurrence). ``output`` is
    persisted as the run output, exactly like a plain dict return value.

    This lets a single task act as a self-driven timer (e.g. a countdown that
    extends itself) without creating a new task per reschedule.
    """

    at: datetime.datetime
    output: Optional[Dict[str, Any]] = None


def _signature_metadata(func: Callable) -> Tuple[bool, frozenset, frozenset]:
    """Inspect ``func`` once and return (accepts_var_kwargs, names, required)."""
    sig = inspect.signature(func)
    accepts_var_kwargs = any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
    )
    param_names = frozenset(
        name for name, p in sig.parameters.items() if p.kind in _NAMED_KINDS
    )
    required_params = frozenset(
        name
        for name, p in sig.parameters.items()
        if p.kind in _NAMED_KINDS and p.default is inspect.Parameter.empty
    )
    return accepts_var_kwargs, param_names, required_params


@dataclass
class TaskHandler:
    name: str
    func: Callable
    is_async: bool
    is_system: bool = False
    schedule_type: Optional[ScheduleType] = None
    cron_expression: Optional[str] = None
    interval_seconds: Optional[int] = None
    timezone: str = "UTC"
    # Total number of attempts per occurrence (initial run + retries), not the
    # number of retries on top of the first run.
    max_retries: int = 3
    retry_backoff_base_seconds: int = 60
    # After this many consecutive failed occurrences the task auto-pauses
    # (None/0 disables it).
    max_consecutive_failures: Optional[int] = None
    # Skip an occurrence overlapping a still-running prior run for this task.
    skip_if_running: bool = False
    # Advance interval tasks one slot at a time so missed slots are backfilled.
    backfill_missed: bool = False
    execution_timeout_seconds: Optional[int] = 300
    payload: Dict[str, Any] = field(default_factory=dict)
    # When False, executions are not persisted as run rows. This disables crash
    # recovery, in-flight dedup, the (task_id, scheduled_for) duplicate-run guard,
    # and the lease heartbeat. Suitable only for cheap idempotent system tasks.
    log_runs: bool = True
    # When True, a sync handler runs in a separate process (pebble) so its
    # ``execution_timeout_seconds`` actually terminates the work on timeout
    # (a threadpool timeout only stops waiting). Sync-only; the handler, its
    # payload args, and its return value must all be picklable, and it runs with
    # no shared DB session/cache/app state.
    isolate: bool = False
    # Signature metadata computed once at registration so the executor can pass
    # the payload safely without re-inspecting on every run.
    accepts_var_kwargs: bool = False
    param_names: frozenset = field(default_factory=frozenset)
    required_params: frozenset = field(default_factory=frozenset)


class SchedulerRegistry:
    def __init__(self) -> None:
        self._handlers: Dict[str, TaskHandler] = {}

    def task(
        self,
        name: Optional[str] = None,
        *,
        cron: Optional[str] = None,
        interval_seconds: Optional[int] = None,
        one_shot: bool = False,
        is_system: bool = False,
        timezone: str = "UTC",
        max_retries: int = None,
        retry_backoff_base_seconds: int = None,
        max_consecutive_failures: Optional[int] = None,
        skip_if_running: bool = False,
        backfill_missed: bool = False,
        execution_timeout_seconds: Optional[int] = 300,
        payload: Optional[Dict[str, Any]] = None,
        log_runs: bool = True,
        isolate: bool = False,
    ) -> Callable:
        """Register a task handler.

        Supply exactly one of ``cron`` / ``interval_seconds`` / ``one_shot`` for
        ``is_system`` tasks. For plain (DB-defined) handlers the schedule is
        optional and comes from the database row instead.

        ``max_retries`` is the total number of attempts per occurrence (the
        initial run counts as attempt 1), not the number of retries after it.

        ``log_runs=False`` skips persisting run rows, which also disables crash
        recovery, in-flight dedup, the duplicate-run guard, and the lease
        heartbeat - use only for cheap, idempotent tasks.

        ``isolate=True`` runs a *sync* handler in a separate process so its
        ``execution_timeout_seconds`` is hard-enforced (the process is killed on
        timeout). The handler, its payload arguments, and its return value must
        be picklable, and it runs with no shared DB session/cache/app state.
        Async handlers cannot be isolated (they run on the event loop and are
        already cancellable), so combining ``isolate=True`` with an async
        handler raises at registration.
        """

        def decorator(func: Callable) -> Callable:
            handler_name = name or f"{func.__module__}.{func.__qualname__}"

            schedule_type: Optional[ScheduleType] = None
            provided = [cron is not None, interval_seconds is not None, one_shot]
            if sum(1 for p in provided if p) > 1:
                raise ValueError(
                    f"Task '{handler_name}': specify only one of cron / "
                    f"interval_seconds / one_shot."
                )
            if cron is not None:
                schedule_type = ScheduleType.CRON
            elif interval_seconds is not None:
                schedule_type = ScheduleType.INTERVAL
            elif one_shot:
                schedule_type = ScheduleType.ONE_SHOT

            if is_system and schedule_type is None:
                raise ValueError(
                    f"System task '{handler_name}' must define a schedule "
                    f"(cron, interval_seconds, or one_shot)."
                )

            is_async = inspect.iscoroutinefunction(func)
            if isolate and is_async:
                raise ValueError(
                    f"Task '{handler_name}': isolate=True is sync-only "
                    f"(async handlers run on the event loop and are already "
                    f"cancellable)."
                )

            # Reject an unknown timezone at registration rather than failing at
            # the first cron computation (a runtime loop).
            try:
                ZoneInfo(timezone)
            except (ZoneInfoNotFoundError, ValueError) as exc:
                raise ValueError(
                    f"Task '{handler_name}': invalid timezone '{timezone}'."
                ) from exc

            # log_runs=False disables the running-guard, so warn if the task can
            # overlap itself (and thus double-execute concurrently).
            reason = overlap_risk_reason(
                log_runs, execution_timeout_seconds, interval_seconds
            )
            if reason:
                logger.warning(
                    "zeitq.task.overlap_risk",
                    handler=handler_name,
                    reason=reason,
                )

            accepts_var_kwargs, param_names, required_params = _signature_metadata(func)

            handler = TaskHandler(
                name=handler_name,
                func=func,
                is_async=is_async,
                is_system=is_system,
                schedule_type=schedule_type,
                cron_expression=cron,
                interval_seconds=interval_seconds,
                timezone=timezone,
                max_retries=(
                    max_retries if max_retries is not None else DEFAULT_MAX_RETRIES
                ),
                retry_backoff_base_seconds=(
                    retry_backoff_base_seconds
                    if retry_backoff_base_seconds is not None
                    else DEFAULT_BACKOFF_BASE_SECONDS
                ),
                max_consecutive_failures=max_consecutive_failures,
                skip_if_running=skip_if_running,
                backfill_missed=backfill_missed,
                execution_timeout_seconds=execution_timeout_seconds,
                payload=payload or {},
                log_runs=log_runs,
                isolate=isolate,
                accepts_var_kwargs=accepts_var_kwargs,
                param_names=param_names,
                required_params=required_params,
            )
            self.register(handler)
            return func

        return decorator

    def register(self, handler: TaskHandler) -> None:
        self._handlers[handler.name] = handler

    def get(self, name: str) -> Optional[TaskHandler]:
        return self._handlers.get(name)

    def all(self) -> List[TaskHandler]:
        return list(self._handlers.values())

    def system_handlers(self) -> List[TaskHandler]:
        return [h for h in self._handlers.values() if h.is_system]

    def clear(self) -> None:
        self._handlers.clear()


# Global registry used across the app.
scheduler = SchedulerRegistry()
