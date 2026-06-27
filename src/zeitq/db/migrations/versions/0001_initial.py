"""Initial scheduler schema: scheduled_task + scheduled_task_run.

Creates the ``scheduler`` schema, the three enum types, both tables, and all
supporting indexes (including the partial unique index that dedupes concurrent
dispatch of the same scheduled occurrence). Mirrors the production DDL the
package was extracted from, with the hardening columns and the ``CANCELLED``
run status folded in from the start.

Revision ID: 0001_initial
Revises:
Create Date: 2026-06-27
"""
from typing import Sequence, Union

from alembic import op

revision: str = "0001_initial"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS scheduler")

    # Enum types (guarded so re-runs do not fail) ---------------------------
    op.execute(
        """
        DO $$
        BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'scheduler_schedule_type_enum') THEN
                CREATE TYPE scheduler_schedule_type_enum AS ENUM ('CRON', 'INTERVAL', 'ONE_SHOT');
            END IF;
            IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'scheduler_task_status_enum') THEN
                CREATE TYPE scheduler_task_status_enum AS ENUM ('ACTIVE', 'PAUSED', 'COMPLETED', 'FAILED', 'DELETED');
            END IF;
            IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'scheduler_run_status_enum') THEN
                CREATE TYPE scheduler_run_status_enum AS ENUM ('RUNNING', 'SUCCESS', 'FAILED', 'LOST', 'CANCELLED');
            END IF;
        END
        $$;
        """
    )

    # Task definitions ------------------------------------------------------
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS scheduler.scheduled_task (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            name VARCHAR(255) NOT NULL,
            handler_name VARCHAR(255) NOT NULL,
            service_name VARCHAR(255) NOT NULL,
            schedule_type scheduler_schedule_type_enum NOT NULL DEFAULT 'CRON',
            cron_expression VARCHAR(100) NULL,
            interval_seconds INTEGER NULL,
            timezone VARCHAR(50) NOT NULL DEFAULT 'UTC',
            next_run_at TIMESTAMPTZ NULL,
            last_run_at TIMESTAMPTZ NULL,
            status scheduler_task_status_enum NOT NULL DEFAULT 'ACTIVE',
            max_retries INTEGER NOT NULL DEFAULT 3,
            retry_backoff_base_seconds INTEGER NOT NULL DEFAULT 60,
            current_retry INTEGER NOT NULL DEFAULT 0,
            consecutive_failures INTEGER NOT NULL DEFAULT 0,
            max_consecutive_failures INTEGER NULL,
            skip_if_running BOOLEAN NOT NULL DEFAULT FALSE,
            backfill_missed BOOLEAN NOT NULL DEFAULT FALSE,
            execution_timeout_seconds INTEGER NULL DEFAULT 300,
            payload JSONB NOT NULL DEFAULT '{}'::jsonb,
            is_system BOOLEAN NOT NULL DEFAULT FALSE,
            log_runs BOOLEAN NOT NULL DEFAULT TRUE,
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_by VARCHAR(255) NULL,
            updated_by VARCHAR(255) NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT uq_scheduled_task_service_name UNIQUE (service_name, name)
        );
        """
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_scheduled_task_service_status "
        "ON scheduler.scheduled_task (service_name, status);"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_scheduled_task_next_run_at "
        "ON scheduler.scheduled_task (next_run_at);"
    )

    # Execution history -----------------------------------------------------
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS scheduler.scheduled_task_run (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            task_id UUID NOT NULL REFERENCES scheduler.scheduled_task (id) ON DELETE CASCADE,
            scheduled_for TIMESTAMPTZ NULL,
            attempt INTEGER NOT NULL DEFAULT 1,
            status scheduler_run_status_enum NOT NULL DEFAULT 'RUNNING',
            started_at TIMESTAMPTZ NULL,
            finished_at TIMESTAMPTZ NULL,
            duration_ms INTEGER NULL,
            lease_expires_at TIMESTAMPTZ NULL,
            instance_id VARCHAR(255) NULL,
            error TEXT NULL,
            output JSONB NOT NULL DEFAULT '{}'::jsonb,
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        """
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_scheduled_task_run_task_id "
        "ON scheduler.scheduled_task_run (task_id);"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_scheduled_task_run_status "
        "ON scheduler.scheduled_task_run (status);"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_scheduled_task_run_status_started_at "
        "ON scheduler.scheduled_task_run (status, started_at);"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_scheduled_task_run_status_lease "
        "ON scheduler.scheduled_task_run (status, lease_expires_at);"
    )
    op.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_scheduled_task_run_task_scheduled_for "
        "ON scheduler.scheduled_task_run (task_id, scheduled_for) "
        "WHERE scheduled_for IS NOT NULL;"
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS scheduler.scheduled_task_run")
    op.execute("DROP TABLE IF EXISTS scheduler.scheduled_task")
    op.execute("DROP TYPE IF EXISTS scheduler_run_status_enum")
    op.execute("DROP TYPE IF EXISTS scheduler_task_status_enum")
    op.execute("DROP TYPE IF EXISTS scheduler_schedule_type_enum")
    op.execute("DROP SCHEMA IF EXISTS scheduler CASCADE")
