"""Pydantic DTOs and enums for the scheduler.

These are the framework-agnostic data contracts used by the management service
and the optional FastAPI integration. They are deliberately decoupled from the
SQLAlchemy models (which live in :mod:`zeitq.db.models`).
"""

import uuid
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional
from uuid import UUID

from pydantic import BaseModel, Field


class ScheduleType(str, Enum):
    CRON = "CRON"
    INTERVAL = "INTERVAL"
    ONE_SHOT = "ONE_SHOT"


class TaskStatus(str, Enum):
    ACTIVE = "ACTIVE"
    PAUSED = "PAUSED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    DELETED = "DELETED"


class RunStatus(str, Enum):
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    LOST = "LOST"
    CANCELLED = "CANCELLED"


class ScheduledTaskSchema(BaseModel):
    id: UUID = Field(default_factory=uuid.uuid4)
    name: str
    handler_name: str
    service_name: str
    schedule_type: ScheduleType = ScheduleType.CRON
    cron_expression: Optional[str] = None
    interval_seconds: Optional[int] = None
    timezone: str = "UTC"
    next_run_at: Optional[datetime] = None
    last_run_at: Optional[datetime] = None
    status: TaskStatus = TaskStatus.ACTIVE
    # Total attempts per occurrence (initial run + retries), not extra retries.
    max_retries: int = 3
    retry_backoff_base_seconds: int = 60
    current_retry: int = 0
    # Consecutive fully-failed occurrences; auto-pause threshold (None/0 = off).
    consecutive_failures: int = 0
    max_consecutive_failures: Optional[int] = None
    # Skip an occurrence overlapping a still-running prior run for this task.
    skip_if_running: bool = False
    # Advance interval tasks one slot at a time so missed slots are backfilled.
    backfill_missed: bool = False
    execution_timeout_seconds: Optional[int] = 300
    payload: Dict[str, Any] = Field(default_factory=dict)
    is_system: bool = False
    # False disables run logging, crash recovery, dedup, and the lease heartbeat.
    log_runs: bool = True
    meta: Dict[str, Any] = Field(default_factory=dict)
    created_by: Optional[str] = None
    updated_by: Optional[str] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class CreateScheduledTaskSchema(BaseModel):
    """Payload to create a DB-defined scheduled task."""

    name: str
    handler_name: str
    schedule_type: ScheduleType
    cron_expression: Optional[str] = None
    interval_seconds: Optional[int] = None
    timezone: str = "UTC"
    next_run_at: Optional[datetime] = None
    # Total attempts per occurrence (initial run + retries), not extra retries.
    max_retries: int = 3
    retry_backoff_base_seconds: int = 60
    # After this many consecutive failed occurrences the task auto-pauses
    # (None/0 disables it).
    max_consecutive_failures: Optional[int] = None
    # Skip an occurrence overlapping a still-running prior run for this task.
    skip_if_running: bool = False
    # Advance interval tasks one slot at a time so missed slots are backfilled.
    backfill_missed: bool = False
    # Must be less than the scheduler lease timeout (validated on create/update).
    execution_timeout_seconds: Optional[int] = 300
    payload: Dict[str, Any] = Field(default_factory=dict)
    # False disables run logging, crash recovery, dedup, and the lease heartbeat.
    log_runs: bool = True
    meta: Dict[str, Any] = Field(default_factory=dict)


class UpdateScheduledTaskSchema(BaseModel):
    """Partial update; only provided fields are changed."""

    name: Optional[str] = None
    status: Optional[TaskStatus] = None
    schedule_type: Optional[ScheduleType] = None
    cron_expression: Optional[str] = None
    interval_seconds: Optional[int] = None
    timezone: Optional[str] = None
    next_run_at: Optional[datetime] = None
    max_retries: Optional[int] = None
    retry_backoff_base_seconds: Optional[int] = None
    max_consecutive_failures: Optional[int] = None
    skip_if_running: Optional[bool] = None
    backfill_missed: Optional[bool] = None
    execution_timeout_seconds: Optional[int] = None
    payload: Optional[Dict[str, Any]] = None
    log_runs: Optional[bool] = None
    meta: Optional[Dict[str, Any]] = None


class ListScheduledTasksSchema(BaseModel):
    total: int
    tasks: List[ScheduledTaskSchema]


class ScheduledTaskRunSchema(BaseModel):
    id: UUID = Field(default_factory=uuid.uuid4)
    task_id: UUID
    scheduled_for: Optional[datetime] = None
    attempt: int = 1
    status: RunStatus = RunStatus.RUNNING
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    duration_ms: Optional[int] = None
    lease_expires_at: Optional[datetime] = None
    instance_id: Optional[str] = None
    error: Optional[str] = None
    output: Dict[str, Any] = Field(default_factory=dict)
    meta: Dict[str, Any] = Field(default_factory=dict)
    created_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class ListScheduledTaskRunsSchema(BaseModel):
    total: int
    runs: List[ScheduledTaskRunSchema]
