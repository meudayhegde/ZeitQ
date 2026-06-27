"""Cron next-occurrence helper (croniter-backed)."""

import datetime
from zoneinfo import ZoneInfo

from croniter import croniter


def next_run(
    cron_expr: str = "*",
    from_dt: datetime.datetime | None = None,
    tz: str = "UTC",
) -> datetime.datetime:
    """Return the next run datetime for a cron expression, in the given timezone.

    Supports 5-field (min hour dom mon dow) and 6-field
    (sec min hour dom mon dow) cron expressions.
    """
    tzinfo = ZoneInfo(tz)
    base = from_dt.astimezone(tzinfo) if from_dt else datetime.datetime.now(tzinfo)
    itr = croniter(cron_expr, base)
    return itr.get_next(datetime.datetime)
