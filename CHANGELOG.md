# Changelog

All notable changes to `zeitq` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-06-27

### Added

- Initial release. Extracted from a production FastAPI service into a standalone,
  framework-agnostic package.
- Async scheduler engine: event-driven listener, concurrent executor, and a
  leader-elected reconciler.
- Durable, at-least-once semantics backed by PostgreSQL (source of truth) plus a
  Redis ZSET due-queue with an atomic Lua pop that is safe across replicas.
- Cron, fixed-interval, and one-shot schedules; per-occurrence retries with
  exponential backoff and jitter; consecutive-failure auto-pause; overlap
  guarding; interval backfill; self-rescheduling handlers (`Reschedule`).
- Crash recovery via heartbeat leases and a reconciler that requeues lost runs.
- Hard execution timeouts for sync handlers via process isolation (`isolate=True`).
- Cooperative termination of running occurrences across replicas.
- Code-defined "system" tasks materialized idempotently on startup.
- Bundled cache backends: in-memory (for tests/dev) and Redis Cluster / single-node.
- Optional FastAPI integration (`zeitq[fastapi]`): a CRUD + trigger + terminate router.
- Alembic migration and a `create_all` helper for the `scheduler` schema.
