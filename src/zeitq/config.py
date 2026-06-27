"""Self-contained scheduler configuration.

``ZeitqConfig`` is a plain ``pydantic-settings`` model the host constructs
explicitly (or lets it read ``ZEITQ_*`` environment variables). Unlike the
service this was extracted from, nothing here reads an application's YAML at
import time, so importing ``zeitq`` never requires host configuration.

``service_name`` identifies both the owning worker fleet and its Redis ZSET, so
each fleet only ever pops its own due tasks. ``instance_id`` is derived at
runtime from the hostname + pid (a per-process identity, not a tunable).
"""

import os
import socket

from pydantic_settings import BaseSettings, SettingsConfigDict


def _instance_id() -> str:
    # In Kubernetes, HOSTNAME is the (unique) pod name.
    host = os.getenv("HOSTNAME") or socket.gethostname()
    return f"{host}:{os.getpid()}"


class ZeitqConfig(BaseSettings):
    """Scheduler tunables and connection settings.

    Every field has a sensible default and may be overridden via constructor
    kwargs or ``ZEITQ_``-prefixed environment variables (e.g.
    ``ZEITQ_DATABASE_URL``, ``ZEITQ_MAX_CONCURRENCY``).
    """

    model_config = SettingsConfigDict(
        env_prefix="ZEITQ_", extra="ignore", case_sensitive=False
    )

    # --- toggles / identity ------------------------------------------------
    enabled: bool = True
    service_name: str = "zeitq"

    # --- connections -------------------------------------------------------
    # Postgres DSN (the source of truth). ``postgresql://`` is upgraded to the
    # asyncpg driver automatically when zeitq builds its own engine.
    database_url: str | None = None
    # Redis URL for the due-queue, leader lock, and wake/terminate channels.
    # When omitted, zeitq falls back to the in-memory backend (single process
    # only) which is suitable for tests/dev, not production.
    redis_url: str | None = None
    # Treat ``redis_url`` as a Redis Cluster endpoint when True.
    redis_cluster: bool = False

    # --- reconciler --------------------------------------------------------
    # How often the leader reloads PG->Redis and reclaims lost runs. The
    # listener is event-driven via pub/sub, so this no longer governs latency.
    poll_interval_seconds: float = 120.0
    # Longest the listener will sleep when no task is sooner. The wake fan-out
    # is the primary latency mechanism; this is only a backstop.
    listener_safety_interval_seconds: float = 300.0
    # Extra slack added on top of poll_interval when deciding which tasks to
    # reload into the ZSET (covers reconcile runtime, clock skew, failover).
    reload_buffer_seconds: float = 30.0

    # --- executor ----------------------------------------------------------
    # Max number of tasks executing concurrently on this process.
    max_concurrency: int = 20
    # Worker processes for the optional ``isolate=True`` (pebble) path.
    isolate_max_workers: int = 4
    # A run whose lease has expired (no heartbeat) is treated as lost (crashed
    # process). Must be safely larger than any task's execution timeout.
    lease_timeout_seconds: int = 900

    # --- retry policy (defaults, overridable per task) ---------------------
    default_max_retries: int = 3
    default_backoff_base_seconds: int = 60
    # Upper bound on a single retry backoff delay (0 = uncapped).
    max_backoff_seconds: int = 0
    # Delay before re-enqueuing a task whose handler is not registered yet
    # (rolling deploys); the occurrence is retried, not lost or failed.
    handler_missing_retry_delay_seconds: int = 30

    # --- housekeeping ------------------------------------------------------
    # Age (days) past which terminal run rows are pruned by a retention task.
    run_retention_days: int = 30
    # Track in-flight log_runs=False occurrences in the Redis running registry
    # (dedup, reload-skip, lease heartbeat, crash recovery).
    track_unlogged_runs: bool = True

    @property
    def instance_id(self) -> str:
        # Recomputed lazily so a config copied/pickled across processes still
        # reflects the process actually running it.
        return _instance_id()


# Module-level default used when a component is constructed without an explicit
# config (e.g. the management service). Reads ``ZEITQ_*`` env vars if present.
default_config = ZeitqConfig()
