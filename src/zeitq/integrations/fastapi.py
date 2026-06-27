"""Optional FastAPI integration.

Provides a router factory and exception handlers so a host app can expose the
scheduler's CRUD + trigger + terminate API. The core stays framework-agnostic;
this module is only imported when you opt in (``pip install zeitq[fastapi]``).

Typical wiring::

    from fastapi import Depends, FastAPI
    from zeitq import SchedulerService, ZeitqConfig
    from zeitq.db import make_async_engine, create_session_factory
    from zeitq.integrations.fastapi import build_router, register_exception_handlers

    config = ZeitqConfig(database_url=..., redis_url=...)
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

    app.include_router(
        build_router(get_session=get_session),
        prefix="/scheduler",
        tags=["Scheduler"],
    )
"""

import inspect
import uuid
from typing import Callable, Optional, Sequence

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import JSONResponse

from ..config import ZeitqConfig
from ..exceptions import (
    HandlerNotRegisteredError,
    QueueUnavailableError,
    RunNotFoundError,
    RunNotRunningError,
    ScheduleValidationError,
    TaskNotFoundError,
    TaskNotTerminableError,
    ZeitqError,
)
from ..management import ScheduledTaskManagementService
from ..queue import TaskQueue
from ..registry import SchedulerRegistry, scheduler
from ..schemas import (
    CreateScheduledTaskSchema,
    ListScheduledTaskRunsSchema,
    ListScheduledTasksSchema,
    ScheduledTaskSchema,
    TaskStatus,
    UpdateScheduledTaskSchema,
)

# zeitq exception -> HTTP status code.
_STATUS_BY_EXC = {
    TaskNotFoundError: 404,
    RunNotFoundError: 404,
    ScheduleValidationError: 400,
    HandlerNotRegisteredError: 400,
    RunNotRunningError: 409,
    TaskNotTerminableError: 409,
    QueueUnavailableError: 503,
}


def _status_for(exc: ZeitqError) -> int:
    for exc_type, status in _STATUS_BY_EXC.items():
        if isinstance(exc, exc_type):
            return status
    return 400


def register_exception_handlers(app) -> None:
    """Register a handler that maps :class:`ZeitqError` subtypes to HTTP codes."""

    async def _handle_zeitq_error(request: Request, exc: ZeitqError) -> JSONResponse:
        return JSONResponse(
            status_code=_status_for(exc), content={"detail": str(exc)}
        )

    app.add_exception_handler(ZeitqError, _handle_zeitq_error)


def build_router(
    *,
    get_session: Callable,
    get_queue: Optional[Callable[[], Optional[TaskQueue]]] = None,
    registry: SchedulerRegistry = scheduler,
    service_name: Optional[str] = None,
    config: Optional[ZeitqConfig] = None,
    dependencies: Optional[Sequence] = None,
) -> APIRouter:
    """Build the scheduler management router.

    - ``get_session``: a FastAPI dependency yielding an ``AsyncSession``.
    - ``get_queue``: optional zero-arg callable returning the live
      :class:`TaskQueue` (or ``None``). When omitted, the queue is read from
      ``request.app.state.scheduler_service.queue`` if a scheduler is running.
      Without a queue, ``trigger``/``terminate`` raise ``QueueUnavailableError``
      (HTTP 503).
    - ``dependencies``: optional extra route dependencies (e.g. auth).

    Call :func:`register_exception_handlers` on your app so the raised
    :mod:`zeitq.exceptions` map to HTTP responses.
    """
    router = APIRouter(dependencies=list(dependencies or []))

    async def _resolve_queue(request: Request) -> Optional[TaskQueue]:
        if get_queue is not None:
            result = get_queue()
            if inspect.isawaitable(result):
                result = await result
            return result
        scheduler_service = getattr(request.app.state, "scheduler_service", None)
        return getattr(scheduler_service, "queue", None)

    def get_management_service(
        request: Request, db=Depends(get_session)
    ) -> ScheduledTaskManagementService:
        # _resolve_queue is async; resolve it eagerly so callers get a ready
        # service. FastAPI runs sub-dependencies first, so wrap as a dependency.
        return ScheduledTaskManagementService(
            db,
            registry=registry,
            queue=None,
            service_name=service_name,
            config=config,
        )

    async def service_dep(
        request: Request,
        svc: ScheduledTaskManagementService = Depends(get_management_service),
    ) -> ScheduledTaskManagementService:
        svc.queue = await _resolve_queue(request)
        return svc

    @router.get(
        "/tasks", response_model=ListScheduledTasksSchema, summary="List scheduled tasks"
    )
    async def list_tasks(
        status: Optional[TaskStatus] = Query(None, description="Filter by task status"),
        service: Optional[str] = Query(None, description="Filter by owning service"),
        skip: int = Query(0, ge=0),
        limit: int = Query(100, ge=1, le=1000),
        svc: ScheduledTaskManagementService = Depends(service_dep),
    ) -> ListScheduledTasksSchema:
        return await svc.list_tasks(
            status=status, service_name=service, skip=skip, limit=limit
        )

    @router.post(
        "/tasks", response_model=ScheduledTaskSchema, summary="Create a scheduled task"
    )
    async def create_task(
        payload: CreateScheduledTaskSchema,
        svc: ScheduledTaskManagementService = Depends(service_dep),
    ) -> ScheduledTaskSchema:
        return await svc.create_task(payload)

    @router.get(
        "/tasks/{task_id}",
        response_model=ScheduledTaskSchema,
        summary="Get a scheduled task",
    )
    async def get_task(
        task_id: uuid.UUID,
        svc: ScheduledTaskManagementService = Depends(service_dep),
    ) -> ScheduledTaskSchema:
        return await svc.get_task(task_id)

    @router.put(
        "/tasks/{task_id}",
        response_model=ScheduledTaskSchema,
        summary="Update a scheduled task",
    )
    async def update_task(
        task_id: uuid.UUID,
        payload: UpdateScheduledTaskSchema,
        svc: ScheduledTaskManagementService = Depends(service_dep),
    ) -> ScheduledTaskSchema:
        return await svc.update_task(task_id, payload)

    @router.delete(
        "/tasks/{task_id}",
        response_model=ScheduledTaskSchema,
        summary="Soft-delete a scheduled task",
    )
    async def delete_task(
        task_id: uuid.UUID,
        svc: ScheduledTaskManagementService = Depends(service_dep),
    ) -> ScheduledTaskSchema:
        return await svc.delete_task(task_id)

    @router.get(
        "/tasks/{task_id}/runs",
        response_model=ListScheduledTaskRunsSchema,
        summary="Get scheduled task run history",
    )
    async def list_task_runs(
        task_id: uuid.UUID,
        skip: int = Query(0, ge=0),
        limit: int = Query(100, ge=1, le=1000),
        svc: ScheduledTaskManagementService = Depends(service_dep),
    ) -> ListScheduledTaskRunsSchema:
        return await svc.list_runs(task_id, skip=skip, limit=limit)

    @router.post(
        "/tasks/{task_id}/trigger", summary="Trigger a scheduled task once (ad-hoc)"
    )
    async def trigger_task(
        task_id: uuid.UUID,
        svc: ScheduledTaskManagementService = Depends(service_dep),
    ) -> dict:
        await svc.trigger_task(task_id)
        return {"task_id": str(task_id), "triggered": True}

    @router.post(
        "/tasks/{task_id}/runs/{run_id}/terminate",
        status_code=202,
        summary="Terminate a running task occurrence",
    )
    async def terminate_run(
        task_id: uuid.UUID,
        run_id: uuid.UUID,
        svc: ScheduledTaskManagementService = Depends(service_dep),
    ) -> dict:
        # Termination is cooperative and asynchronous: the owning pod cancels the
        # run and finalizes it as CANCELLED. Poll the run status to confirm.
        return await svc.terminate_run(task_id, run_id)

    return router


__all__ = ["build_router", "register_exception_handlers"]
