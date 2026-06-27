import datetime

from sqlalchemy import (
    Boolean,
    Column,
    Enum,
    ForeignKey,
    Index,
    Integer,
    TIMESTAMP,
    Text,
    UniqueConstraint,
    UUID,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.types import String

from .base import Base, SCHEMA
from ..schemas import RunStatus, ScheduleType, TaskStatus


class ScheduledTask(Base):
    __tablename__ = "scheduled_task"
    __table_args__ = (
        UniqueConstraint("service_name", "name", name="uq_scheduled_task_service_name"),
        Index("ix_scheduled_task_service_status", "service_name", "status"),
        Index("ix_scheduled_task_next_run_at", "next_run_at"),
        {"schema": SCHEMA},
    )

    id = Column(
        UUID(as_uuid=True), primary_key=True, server_default=func.gen_random_uuid()
    )
    name = Column(String(255), nullable=False)
    handler_name = Column(String(255), nullable=False)
    service_name = Column(String(255), nullable=False)
    schedule_type = Column(
        Enum(ScheduleType, name="scheduler_schedule_type_enum"),
        nullable=False,
        default=ScheduleType.CRON,
    )
    cron_expression = Column(String(100))
    interval_seconds = Column(Integer)
    timezone = Column(String(50), nullable=False, default="UTC")
    next_run_at = Column(TIMESTAMP(timezone=True))
    last_run_at = Column(TIMESTAMP(timezone=True))
    status = Column(
        Enum(TaskStatus, name="scheduler_task_status_enum"),
        nullable=False,
        default=TaskStatus.ACTIVE,
    )
    # Total attempts per occurrence (initial run + retries), not extra retries.
    max_retries = Column(Integer, nullable=False, default=3)
    retry_backoff_base_seconds = Column(Integer, nullable=False, default=60)
    # Failed attempts already made for the current occurrence. Kept on the task
    # (not derived from scheduled_for) so next_run_at always matches the ZSET
    # score and the reconciler reload can never clobber a backoff delay.
    current_retry = Column(Integer, nullable=False, default=0)
    # Consecutive fully-failed occurrences (reset to 0 on any success). Drives the
    # optional auto-pause guard below.
    consecutive_failures = Column(
        Integer, nullable=False, default=0, server_default="0"
    )
    # Auto-pause threshold: after this many consecutive failed occurrences the
    # task is set to PAUSED instead of looping forever. NULL/0 disables it.
    max_consecutive_failures = Column(Integer)
    # When True, skip an occurrence whose prior run for this task is still RUNNING
    # (avoids overlapping executions) and advance to the next occurrence.
    skip_if_running = Column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    # When True, an interval task that missed slots (long run / downtime) advances
    # one interval at a time so every missed slot is processed (backfilled).
    backfill_missed = Column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    execution_timeout_seconds = Column(Integer, default=300)
    payload = Column(JSONB, nullable=False, default=dict, server_default="{}")
    is_system = Column(Boolean, nullable=False, default=False)
    # When False, executions are not persisted as scheduled_task_run rows. This
    # disables crash recovery, in-flight dedup, the (task_id, scheduled_for)
    # duplicate-run guard, and the lease heartbeat; use only for cheap idempotent
    # tasks.
    log_runs = Column(Boolean, nullable=False, default=True, server_default="true")
    # `metadata` is reserved by SQLAlchemy's declarative API, so the attribute is
    # exposed as `meta` while the underlying column keeps the requested name.
    meta = Column("metadata", JSONB, nullable=False, default=dict, server_default="{}")
    created_by = Column(String(255))
    updated_by = Column(String(255))
    created_at = Column(
        TIMESTAMP(timezone=True),
        nullable=False,
        default=lambda: datetime.datetime.now(datetime.UTC),
        server_default=func.now(),
    )
    updated_at = Column(
        TIMESTAMP(timezone=True),
        nullable=False,
        default=lambda: datetime.datetime.now(datetime.UTC),
        onupdate=lambda: datetime.datetime.now(datetime.UTC),
        server_default=func.now(),
    )


class ScheduledTaskRun(Base):
    __tablename__ = "scheduled_task_run"
    __table_args__ = (
        Index("ix_scheduled_task_run_task_id", "task_id"),
        Index("ix_scheduled_task_run_status", "status"),
        # Supports the reconciler's "stuck running run" (crashed pod) detection.
        Index("ix_scheduled_task_run_status_started_at", "status", "started_at"),
        # Supports the reconciler's expired-lease scan.
        Index("ix_scheduled_task_run_status_lease", "status", "lease_expires_at"),
        # Dedupe concurrent dispatch of the same scheduled occurrence across
        # replicas; ad-hoc runs (scheduled_for IS NULL) are exempt.
        Index(
            "uq_scheduled_task_run_task_scheduled_for",
            "task_id",
            "scheduled_for",
            unique=True,
            postgresql_where=text("scheduled_for IS NOT NULL"),
        ),
        {"schema": SCHEMA},
    )

    id = Column(
        UUID(as_uuid=True), primary_key=True, server_default=func.gen_random_uuid()
    )
    task_id = Column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.scheduled_task.id", ondelete="CASCADE"),
        nullable=False,
    )
    scheduled_for = Column(TIMESTAMP(timezone=True))
    attempt = Column(Integer, nullable=False, default=1)
    status = Column(
        Enum(RunStatus, name="scheduler_run_status_enum"),
        nullable=False,
        default=RunStatus.RUNNING,
    )
    started_at = Column(TIMESTAMP(timezone=True))
    finished_at = Column(TIMESTAMP(timezone=True))
    duration_ms = Column(Integer)
    # Heartbeat lease: a RUNNING run whose lease has expired is reclaimed by the
    # reconciler as lost (crashed pod). Refreshed periodically while it runs.
    lease_expires_at = Column(TIMESTAMP(timezone=True))
    instance_id = Column(String(255))
    error = Column(Text)
    output = Column(JSONB, nullable=False, default=dict, server_default="{}")
    # `metadata` is reserved by SQLAlchemy; exposed as `meta` in Python.
    meta = Column("metadata", JSONB, nullable=False, default=dict, server_default="{}")
    created_at = Column(
        TIMESTAMP(timezone=True),
        nullable=False,
        default=lambda: datetime.datetime.now(datetime.UTC),
        server_default=func.now(),
    )
