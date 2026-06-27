"""Scheduling math: next-occurrence computation and retry backoff."""

import datetime
import random
from typing import TYPE_CHECKING, Optional

from .cron import next_run
from .schemas import ScheduleType

if TYPE_CHECKING:  # pragma: no cover - typing only
    from .db.models import ScheduledTask


def _utcnow() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC)


def compute_next_run(
    task: "ScheduledTask",
    after: Optional[datetime.datetime] = None,
    scheduled_for: Optional[datetime.datetime] = None,
    backfill: bool = False,
) -> Optional[datetime.datetime]:
    """Return the next scheduled time (UTC) strictly after ``after``.

    - cron: next cron occurrence in the task timezone (returned tz-aware/UTC),
      anchored to wall-clock.
    - interval: fixed-rate. Anchored to ``scheduled_for`` (the occurrence's
      planned time) so execution duration does not cause drift. If several slots
      were missed (long run / downtime) the default skips them and advances to
      the first slot after ``after``. When ``backfill`` is True it instead returns
      the first missed slot (``anchor + interval``, possibly in the past) so each
      completion advances exactly one interval and every missed slot is processed.
      Falls back to ``after`` as the anchor when ``scheduled_for`` is not provided.
    - one_shot: None (does not repeat).
    """
    after = after or _utcnow()
    if task.schedule_type == ScheduleType.CRON:
        if not task.cron_expression:
            return None
        nxt = next_run(task.cron_expression, from_dt=after, tz=task.timezone or "UTC")
        return nxt.astimezone(datetime.UTC)
    if task.schedule_type == ScheduleType.INTERVAL:
        if not task.interval_seconds:
            return None
        interval = datetime.timedelta(seconds=task.interval_seconds)
        anchor = scheduled_for or after
        next_at = anchor + interval
        if next_at <= after and not backfill:
            # Catch up to the first slot strictly after ``after`` (no backfill).
            missed = (after - anchor) // interval
            next_at = anchor + interval * (missed + 1)
        return next_at
    return None


def overlap_risk_reason(
    log_runs: bool,
    execution_timeout_seconds: Optional[int],
    interval_seconds: Optional[int],
) -> Optional[str]:
    """Return a reason string if ``log_runs=False`` risks concurrent
    double-execution, else None.

    With run logging off, the in-flight dedup / running-guard and the lease are
    all disabled, so an occurrence that outlives its own interval (or has no
    timeout bound at all) can overlap the next one and run twice concurrently.
    """
    if log_runs:
        return None
    if execution_timeout_seconds is None:
        return (
            "log_runs=False with no execution_timeout_seconds "
            "(an unbounded run can overlap the next occurrence)"
        )
    if (
        interval_seconds is not None
        and execution_timeout_seconds >= interval_seconds
    ):
        return (
            f"log_runs=False with execution_timeout_seconds "
            f"({execution_timeout_seconds}s) >= interval_seconds "
            f"({interval_seconds}s) (runs can overlap)"
        )
    return None


def backoff_delay_seconds(
    base_seconds: int, attempt: int, max_backoff_seconds: int = 0
) -> int:
    """Exponential backoff with equal jitter. ``attempt`` is 1-based.

    Raw delay is ``base * 2^(attempt-1)`` (capped at ``max_backoff_seconds`` when
    that is > 0), then jittered into ``[raw/2, raw]`` to avoid synchronized retry
    storms when many tasks fail at once.
    """
    exponent = max(attempt - 1, 0)
    raw = base_seconds * (2 ** exponent)
    if max_backoff_seconds and raw > max_backoff_seconds:
        raw = max_backoff_seconds
    half = raw / 2
    return int(half + random.uniform(0, half))


def to_epoch_ms(dt: datetime.datetime) -> int:
    """Convert a datetime to epoch milliseconds (assumes UTC if naive)."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.UTC)
    return int(dt.timestamp() * 1000)
