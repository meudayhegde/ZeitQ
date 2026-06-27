# zeitq

A robust, horizontally-scalable async task scheduler for Python, backed by
**PostgreSQL** (the durable source of truth) and a **Redis** sorted-set
due-queue with an atomic, cluster-safe pop.

`zeitq` is batteries-included: it ships its own SQLAlchemy models, repository,
Alembic migrations, and both Redis (single-node + cluster) and in-memory cache
backends. The core is framework-agnostic; an optional FastAPI integration adds
a management API.

## Features

- **Schedules**: cron, fixed-interval, and one-shot tasks.
- **Code-defined system tasks** via a `@scheduler.task(...)` decorator, plus
  database-defined tasks created/updated at runtime through the management API.
- **Horizontally scalable**: run as many replicas as you like. An atomic Redis
  ZSET pop guarantees each due occurrence runs once; a Redis-backed leader lock
  elects a single reconciler.
- **Crash recovery**: running occurrences hold a heartbeat lease; if a pod dies,
  the reconciler reclaims the run and applies the retry policy.
- **Retries with backoff + jitter**, per-task `max_retries`, and optional
  auto-pause after N consecutive failures.
- **Hard timeouts** for sync handlers via process isolation (`isolate=True`,
  backed by `pebble`), and cooperative termination of running occurrences.
- **Overlap control** (`skip_if_running`) and interval **backfill**.
- **Event-driven low latency**: an enqueue on any replica wakes the listeners
  via Redis pub/sub; polling is only a backstop.

## Installation

```bash
pip install zeitq                # core (Postgres + Redis)
pip install "zeitq[fastapi]"     # + optional FastAPI management router
pip install "zeitq[alembic]"     # + Alembic, for migrations
pip install "zeitq[all]"         # everything (fastapi + alembic)
```

`zeitq` targets Python 3.11+.

## Quickstart

```python
import asyncio
from zeitq import scheduler, SchedulerService, ZeitqConfig


@scheduler.task(name="cleanup", cron="*/5 * * * *", is_system=True)
async def cleanup():
    # ... do periodic work ...
    return {"deleted": 12}


async def main():
    config = ZeitqConfig(
        database_url="postgresql://user:pass@localhost:5432/app",
        redis_url="redis://localhost:6379/0",
    )
    service = SchedulerService(config)
    await service.start()
    try:
        await asyncio.Event().wait()   # run forever
    finally:
        await service.stop()


asyncio.run(main())
```

Handlers may be sync or async. A sync handler runs on a worker thread; mark it
`isolate=True` to run it in a separate process with a hard-enforced timeout.
Return a `dict` to record run output, or a `zeitq.Reschedule(at=...)` to
reschedule the task from within the handler.

### Handler options

`@scheduler.task(...)` accepts:

| Argument | Default | Purpose |
| --- | --- | --- |
| `name` | `module.qualname` | Unique handler name. |
| `cron` / `interval_seconds` / `one_shot` | – | Schedule (supply exactly one for system tasks). |
| `is_system` | `False` | Materialize this handler as a task row on startup. |
| `timezone` | `"UTC"` | Timezone for cron evaluation. |
| `max_retries` | `3` | Total attempts per occurrence (initial run = attempt 1). |
| `retry_backoff_base_seconds` | `60` | Base for exponential backoff. |
| `max_consecutive_failures` | `None` | Auto-pause after this many failed occurrences. |
| `skip_if_running` | `False` | Skip an occurrence if a prior run is still running. |
| `backfill_missed` | `False` | Advance interval tasks one slot at a time. |
| `execution_timeout_seconds` | `300` | Per-run timeout (must be `< lease_timeout_seconds`). |
| `payload` | `{}` | Default kwargs passed to the handler. |
| `log_runs` | `True` | Persist run rows (enables crash recovery + dedup). |
| `isolate` | `False` | Run a sync handler in a separate process (hard timeout). |

## Configuration

`ZeitqConfig` is a `pydantic-settings` model. Every field can be set via the
constructor or a `ZEITQ_`-prefixed environment variable (e.g.
`ZEITQ_DATABASE_URL`, `ZEITQ_MAX_CONCURRENCY`).

| Field | Env var | Default | Description |
| --- | --- | --- | --- |
| `enabled` | `ZEITQ_ENABLED` | `True` | Master on/off switch. |
| `service_name` | `ZEITQ_SERVICE_NAME` | `"zeitq"` | Names the worker fleet + its Redis keys. |
| `database_url` | `ZEITQ_DATABASE_URL` | `None` | Postgres DSN (source of truth). |
| `redis_url` | `ZEITQ_REDIS_URL` | `None` | Redis URL; omit to use the in-memory backend. |
| `redis_cluster` | `ZEITQ_REDIS_CLUSTER` | `False` | Treat `redis_url` as a cluster endpoint. |
| `poll_interval_seconds` | `ZEITQ_POLL_INTERVAL_SECONDS` | `120` | Reconcile cadence (latency is driven by pub/sub). |
| `listener_safety_interval_seconds` | … | `300` | Listener sleep backstop. |
| `reload_buffer_seconds` | … | `30` | Slack added to the reload window. |
| `max_concurrency` | `ZEITQ_MAX_CONCURRENCY` | `20` | Max concurrent executions per process. |
| `isolate_max_workers` | … | `4` | Process-pool size for isolated handlers. |
| `lease_timeout_seconds` | … | `900` | Heartbeat lease; a run past it is reclaimed as lost. |
| `default_max_retries` | … | `3` | Default per-task retry count. |
| `default_backoff_base_seconds` | … | `60` | Default backoff base. |
| `max_backoff_seconds` | … | `0` | Cap on a single backoff delay (`0` = uncapped). |
| `run_retention_days` | … | `30` | Age past which terminal run rows can be pruned. |
| `track_unlogged_runs` | … | `True` | Track in-flight `log_runs=False` occurrences in Redis. |

If `redis_url` is omitted, `zeitq` falls back to an in-process in-memory backend
(useful for tests and single-process development, **not** production). If
`database_url` is omitted you must inject your own `repo_factory` or
`session_factory` (see below).

## Database setup

`zeitq` owns its schema (`scheduler`) and models. You can create the schema two
ways.

### Alembic (recommended)

The package ships an initial migration. Point Alembic at the bundled config and
set the database URL:

```bash
export ZEITQ_DATABASE_URL="postgresql://user:pass@localhost:5432/app"
alembic -c $(python -c "import zeitq, os; print(os.path.join(os.path.dirname(zeitq.__file__), '..', '..', 'alembic.ini'))") upgrade head
```

Or copy `alembic.ini` and the `src/zeitq/db/migrations/` directory into your own
migration environment and `alembic upgrade head`.

### `create_all` (no Alembic)

For tests or simple deployments:

```python
import asyncio
from zeitq.db import make_async_engine, create_all

async def setup():
    engine = make_async_engine("postgresql://user:pass@localhost:5432/app")
    await create_all(engine)   # creates the `scheduler` schema + tables

asyncio.run(setup())
```

### Bring your own engine

If your host app already owns a SQLAlchemy engine, inject a session/repo factory
instead of a DSN:

```python
from zeitq import SchedulerService, ZeitqConfig
from zeitq.db import create_session_factory, make_repo_factory

SessionLocal = create_session_factory(my_async_engine)
service = SchedulerService(
    ZeitqConfig(redis_url="redis://localhost:6379/0"),
    repo_factory=make_repo_factory(SessionLocal),
)
```

## FastAPI integration

Install `zeitq[fastapi]` and mount the management router:

```python
from fastapi import FastAPI
from zeitq import SchedulerService, ZeitqConfig
from zeitq.db import make_async_engine, create_session_factory
from zeitq.integrations.fastapi import build_router, register_exception_handlers

config = ZeitqConfig(database_url="postgresql://...", redis_url="redis://...")
engine = make_async_engine(config.database_url)
SessionLocal = create_session_factory(engine)


async def get_session():
    async with SessionLocal() as session:
        yield session


app = FastAPI()
register_exception_handlers(app)


@app.on_event("startup")
async def _startup():
    app.state.scheduler_service = SchedulerService(config)
    await app.state.scheduler_service.start()


@app.on_event("shutdown")
async def _shutdown():
    await app.state.scheduler_service.stop()


app.include_router(
    build_router(get_session=get_session),
    prefix="/scheduler",
    tags=["Scheduler"],
)
```

This exposes CRUD for tasks, run history, an ad-hoc `trigger` endpoint, and a
`terminate` endpoint for running occurrences. No authentication is baked in;
pass `dependencies=[Depends(your_auth)]` to `build_router` to protect it.
`register_exception_handlers` maps `zeitq` exceptions to HTTP status codes
(404 / 400 / 409 / 503).

## Architecture

- **Registry** – the `@task` decorator collects handlers (code-defined tasks).
- **Repository / models** – `scheduler.scheduled_task` and
  `scheduler.scheduled_task_run` in Postgres are the durable state.
- **Queue** – a Redis ZSET keyed by due time (epoch ms); an atomic Lua pop makes
  multi-replica dispatch safe. A separate registry tracks running leases.
- **Executor** – runs handlers (async on the loop, sync on a thread, or isolated
  in a process), applies retries/backoff, heartbeats the lease, and terminates
  on request.
- **Listener** – sleeps until the next task is due (woken early via pub/sub),
  then pops and dispatches.
- **Reconciler** – leader-only; reloads Postgres → Redis and reclaims lost runs.
- **LeaderLock** – Redis-backed leader election so only one replica reconciles.

## Development

```bash
pip install -e ".[dev]"
pytest                 # unit tests (in-memory cache + fake repo; no PG/Redis needed)
python -m build        # build wheel + sdist
```

## License

MIT. See [LICENSE](LICENSE).
