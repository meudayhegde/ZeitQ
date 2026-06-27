"""Tests for the TaskExecutor: success, retries, exhaustion, isolation."""

import asyncio
import datetime
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FuturesTimeoutError

import pytest

from zeitq.schemas import RunStatus, ScheduleType, TaskStatus
from zeitq.engine import TaskExecutor
from zeitq.registry import SchedulerRegistry

from conftest import make_task


def utcnow():
    return datetime.datetime.now(datetime.UTC)


@pytest.fixture
def registry():
    reg = SchedulerRegistry()

    @reg.task(name="ok_sync")
    def ok_sync():
        return {"done": True}

    @reg.task(name="ok_async")
    async def ok_async():
        return {"done": "async"}

    @reg.task(name="boom")
    def boom():
        raise RuntimeError("kaboom")

    @reg.task(name="with_payload")
    def with_payload(x, y):
        return {"sum": x + y}

    @reg.task(name="slow")
    async def slow():
        await asyncio.sleep(5)

    return reg


@pytest.fixture
def executor(repo_factory, registry, queue):
    return TaskExecutor(
        repo_factory=repo_factory,
        registry=registry,
        queue=queue,
        instance_id="pod-1",
        max_concurrency=5,
    )


def _last_run(repo):
    return list(repo.runs.values())[-1]


class TestSuccess:
    async def test_interval_success_reschedules(self, executor, repo, queue):
        task = repo.add_task(make_task(handler_name="ok_sync", interval_seconds=60))
        await executor._execute(str(task.id))

        run = _last_run(repo)
        assert run.status == RunStatus.SUCCESS
        assert run.output == {"done": True}
        assert run.duration_ms is not None
        assert task.current_retry == 0
        assert task.last_run_at is not None
        assert await queue.size() == 1

    async def test_async_handler_success(self, executor, repo):
        task = repo.add_task(make_task(handler_name="ok_async", interval_seconds=60))
        await executor._execute(str(task.id))
        assert _last_run(repo).output == {"done": "async"}

    async def test_one_shot_marks_completed(self, executor, repo, queue):
        task = repo.add_task(
            make_task(
                handler_name="ok_sync",
                schedule_type=ScheduleType.ONE_SHOT,
                interval_seconds=None,
            )
        )
        await executor._execute(str(task.id))
        assert task.status == TaskStatus.COMPLETED
        assert task.next_run_at is None
        assert await queue.size() == 0

    async def test_payload_passed_as_kwargs(self, executor, repo):
        task = repo.add_task(
            make_task(handler_name="with_payload", interval_seconds=60, payload={"x": 2, "y": 3})
        )
        await executor._execute(str(task.id))
        assert _last_run(repo).output == {"sum": 5}


class TestFailureAndRetry:
    async def test_failure_schedules_retry(self, executor, repo, queue):
        task = repo.add_task(
            make_task(handler_name="boom", interval_seconds=60, max_retries=3,
                      retry_backoff_base_seconds=1)
        )
        before = utcnow()
        await executor._execute(str(task.id))

        run = _last_run(repo)
        assert run.status == RunStatus.FAILED
        assert "kaboom" in run.error
        assert task.current_retry == 1
        assert task.next_run_at > before
        assert await queue.size() == 1

    async def test_retry_exhaustion_recurring_skips_to_next(self, executor, repo, queue):
        task = repo.add_task(
            make_task(handler_name="boom", interval_seconds=60, max_retries=1)
        )
        await executor._execute(str(task.id))
        assert task.current_retry == 0
        assert task.status == TaskStatus.ACTIVE
        assert task.next_run_at is not None
        assert await queue.size() == 1

    async def test_retry_exhaustion_one_shot_marks_failed(self, executor, repo, queue):
        task = repo.add_task(
            make_task(
                handler_name="boom",
                schedule_type=ScheduleType.ONE_SHOT,
                interval_seconds=None,
                max_retries=1,
            )
        )
        await executor._execute(str(task.id))
        assert task.status == TaskStatus.FAILED
        assert task.next_run_at is None
        assert await queue.size() == 0

    async def test_missing_handler_reenqueues_without_failing(
        self, executor, repo, queue
    ):
        task = repo.add_task(
            make_task(handler_name="does_not_exist", interval_seconds=60, max_retries=3)
        )
        before_next = task.next_run_at
        await executor._execute(str(task.id))
        assert repo.runs == {}
        assert task.current_retry == 0
        assert task.status == TaskStatus.ACTIVE
        assert task.next_run_at == before_next
        assert await queue.size() == 1

    async def test_missing_handler_one_shot_not_failed(self, executor, repo, queue):
        task = repo.add_task(
            make_task(
                handler_name="does_not_exist",
                schedule_type=ScheduleType.ONE_SHOT,
                interval_seconds=None,
            )
        )
        await executor._execute(str(task.id))
        assert repo.runs == {}
        assert task.status == TaskStatus.ACTIVE
        assert await queue.size() == 1

    async def test_missing_handler_adhoc_reenqueues_adhoc(self, executor, repo, queue):
        task = repo.add_task(make_task(handler_name="does_not_exist", interval_seconds=60))
        await executor._execute(f"{task.id}#adhoc")
        assert repo.runs == {}
        assert await queue.size() == 1
        member, _ = await queue.peek_min()
        assert member == f"{task.id}#adhoc"

    async def test_timeout_is_a_failure(self, executor, repo):
        task = repo.add_task(
            make_task(handler_name="slow", interval_seconds=60, execution_timeout_seconds=1,
                      max_retries=3)
        )
        await executor._execute(str(task.id))
        assert _last_run(repo).status == RunStatus.FAILED
        assert task.current_retry == 1


class TestGuards:
    async def test_inactive_task_skipped(self, executor, repo):
        task = repo.add_task(
            make_task(handler_name="ok_sync", status=TaskStatus.PAUSED)
        )
        await executor._execute(str(task.id))
        assert repo.runs == {}

    async def test_invalid_uuid_ignored(self, executor, repo):
        await executor._execute("not-a-uuid")
        assert repo.runs == {}

    async def test_unknown_task_ignored(self, executor):
        import uuid

        await executor._execute(str(uuid.uuid4()))

    async def test_run_guarded_swallows_errors(self, executor, repo, monkeypatch):
        import uuid

        async def boom(_):
            raise RuntimeError("repo down")

        monkeypatch.setattr(repo, "get_task", boom)
        await executor._run_guarded(str(uuid.uuid4()))

    async def test_submit_and_drain(self, executor, repo):
        task = repo.add_task(make_task(handler_name="ok_sync", interval_seconds=60))
        executor.submit(str(task.id))
        assert executor.inflight_count >= 1
        await executor.drain(timeout=5)
        assert executor.inflight_count == 0
        assert _last_run(repo).status == RunStatus.SUCCESS


class TestLogRuns:
    async def test_log_runs_false_skips_run_rows_but_reschedules(
        self, executor, repo, queue
    ):
        task = repo.add_task(
            make_task(handler_name="ok_sync", interval_seconds=60, log_runs=False)
        )
        await executor._execute(str(task.id))
        assert repo.runs == {}
        assert task.current_retry == 0
        assert task.last_run_at is not None
        assert await queue.size() == 1

    async def test_log_runs_false_failure_still_retries(self, executor, repo, queue):
        task = repo.add_task(
            make_task(handler_name="boom", interval_seconds=60, max_retries=3,
                      log_runs=False)
        )
        await executor._execute(str(task.id))
        assert repo.runs == {}
        assert task.current_retry == 1
        assert await queue.size() == 1


class TestAdhocTrigger:
    async def test_adhoc_runs_once_without_reschedule(self, executor, repo, queue):
        task = repo.add_task(make_task(handler_name="ok_sync", interval_seconds=60))
        before_next = task.next_run_at
        await executor._execute(f"{task.id}#adhoc")

        run = _last_run(repo)
        assert run.status == RunStatus.SUCCESS
        assert run.meta.get("trigger") == "manual"
        assert task.next_run_at == before_next
        assert task.current_retry == 0
        assert await queue.size() == 0

    async def test_adhoc_failure_not_retried(self, executor, repo, queue):
        task = repo.add_task(
            make_task(handler_name="boom", interval_seconds=60, max_retries=3)
        )
        await executor._execute(f"{task.id}#adhoc")
        assert _last_run(repo).status == RunStatus.FAILED
        assert task.current_retry == 0
        assert await queue.size() == 0

    async def test_adhoc_runs_on_paused_task(self, executor, repo):
        task = repo.add_task(
            make_task(handler_name="ok_sync", status=TaskStatus.PAUSED)
        )
        await executor._execute(f"{task.id}#adhoc")
        assert _last_run(repo).status == RunStatus.SUCCESS

    async def test_adhoc_skipped_when_deleted(self, executor, repo):
        task = repo.add_task(
            make_task(handler_name="ok_sync", status=TaskStatus.DELETED)
        )
        await executor._execute(f"{task.id}#adhoc")
        assert repo.runs == {}

    async def test_adhoc_log_runs_false_skips_run(self, executor, repo):
        task = repo.add_task(
            make_task(handler_name="ok_sync", interval_seconds=60, log_runs=False)
        )
        await executor._execute(f"{task.id}#adhoc")
        assert repo.runs == {}


class TestNormalizeOutput:
    def test_none(self):
        assert TaskExecutor._normalize_output(None) == {}

    def test_dict(self):
        assert TaskExecutor._normalize_output({"a": 1}) == {"a": 1}

    def test_other(self):
        assert TaskExecutor._normalize_output(42) == {"result": "42"}


class TestDuplicateDispatch:
    async def test_second_dispatch_of_same_occurrence_is_skipped(
        self, executor, repo, queue
    ):
        task = repo.add_task(make_task(handler_name="ok_sync", interval_seconds=60))
        scheduled_for = task.next_run_at
        await repo.create_run(
            task_id=task.id,
            scheduled_for=scheduled_for,
            attempt=1,
            instance_id="other-pod",
        )
        runs_before = len(repo.runs)

        await executor._execute(str(task.id))

        assert len(repo.runs) == runs_before
        assert task.next_run_at == scheduled_for
        assert await queue.size() == 0

    async def test_adhoc_not_deduped(self, executor, repo):
        task = repo.add_task(make_task(handler_name="ok_sync", interval_seconds=60))
        await repo.create_run(
            task_id=task.id,
            scheduled_for=task.next_run_at,
            attempt=1,
            instance_id="other-pod",
        )
        await executor._execute(f"{task.id}#adhoc")
        assert _last_run(repo).status == RunStatus.SUCCESS


class TestInvokeKwargs:
    def test_payload_filtered_to_named_params(self):
        reg = SchedulerRegistry()

        @reg.task(name="needs_x")
        def needs_x(x):
            return {"x": x}

        handler = reg.get("needs_x")
        assert TaskExecutor._build_kwargs(handler, {"x": 1, "junk": 2}) == {"x": 1}

    def test_var_kwargs_receives_full_payload(self):
        reg = SchedulerRegistry()

        @reg.task(name="flexible")
        def flexible(**kwargs):
            return kwargs

        handler = reg.get("flexible")
        assert TaskExecutor._build_kwargs(handler, {"a": 1, "b": 2}) == {"a": 1, "b": 2}

    def test_missing_required_raises(self):
        reg = SchedulerRegistry()

        @reg.task(name="needs_y")
        def needs_y(y):
            return {"y": y}

        handler = reg.get("needs_y")
        with pytest.raises(ValueError, match="missing required"):
            TaskExecutor._build_kwargs(handler, {})

    async def test_missing_required_arg_is_a_failed_run(self, repo, repo_factory, queue):
        reg = SchedulerRegistry()

        @reg.task(name="needs_z")
        def needs_z(z):
            return {"z": z}

        ex = TaskExecutor(
            repo_factory=repo_factory,
            registry=reg,
            queue=queue,
            instance_id="pod-1",
            max_concurrency=5,
        )
        task = repo.add_task(
            make_task(handler_name="needs_z", interval_seconds=60, payload={})
        )
        await ex._execute(str(task.id))
        run = _last_run(repo)
        assert run.status == RunStatus.FAILED
        assert "missing required" in run.error


class _FakeProcessPool:
    """Stand-in for pebble.ProcessPool that resolves scheduled futures eagerly,
    so the isolate path can be tested without spawning real worker processes."""

    def __init__(self, *, result=None, exc=None):
        self._result = result
        self._exc = exc
        self.scheduled = []
        self.stopped = False
        self.joined = False

    def schedule(self, func, kwargs=None, timeout=None):
        self.scheduled.append((func, kwargs, timeout))
        fut = Future()
        if self._exc is not None:
            fut.set_exception(self._exc)
        else:
            fut.set_result(self._result)
        return fut

    def stop(self):
        self.stopped = True

    def join(self, *args, **kwargs):
        self.joined = True


class TestIsolate:
    async def test_isolated_handler_success(self, repo, repo_factory, queue, monkeypatch):
        reg = SchedulerRegistry()

        @reg.task(name="iso_ok", isolate=True)
        def iso_ok():
            return {"iso": True}

        ex = TaskExecutor(
            repo_factory=repo_factory,
            registry=reg,
            queue=queue,
            instance_id="pod-1",
            max_concurrency=5,
        )
        pool = _FakeProcessPool(result={"iso": True})
        monkeypatch.setattr(ex, "_get_process_pool", lambda: pool)

        task = repo.add_task(make_task(handler_name="iso_ok", interval_seconds=60))
        await ex._execute(str(task.id))

        run = _last_run(repo)
        assert run.status == RunStatus.SUCCESS
        assert run.output == {"iso": True}
        assert pool.scheduled and pool.scheduled[0][2] is None

    async def test_isolated_handler_timeout_is_failure(
        self, repo, repo_factory, queue, monkeypatch
    ):
        reg = SchedulerRegistry()

        @reg.task(name="iso_slow", isolate=True, execution_timeout_seconds=1)
        def iso_slow():
            return {}

        ex = TaskExecutor(
            repo_factory=repo_factory,
            registry=reg,
            queue=queue,
            instance_id="pod-1",
            max_concurrency=5,
        )
        pool = _FakeProcessPool(exc=FuturesTimeoutError())
        monkeypatch.setattr(ex, "_get_process_pool", lambda: pool)

        task = repo.add_task(
            make_task(
                handler_name="iso_slow",
                interval_seconds=60,
                execution_timeout_seconds=1,
                max_retries=3,
            )
        )
        await ex._execute(str(task.id))

        run = _last_run(repo)
        assert run.status == RunStatus.FAILED
        assert task.current_retry == 1
        assert pool.scheduled[0][2] == 1

    async def test_shutdown_stops_pool(self, repo_factory, queue, monkeypatch):
        ex = TaskExecutor(
            repo_factory=repo_factory,
            registry=SchedulerRegistry(),
            queue=queue,
            instance_id="pod-1",
            max_concurrency=5,
        )
        pool = _FakeProcessPool()
        ex._process_pool = pool
        await ex.shutdown()
        assert pool.stopped is True
        assert pool.joined is True
        assert ex._process_pool is None

    async def test_shutdown_without_pool_is_noop(self, repo_factory, queue):
        ex = TaskExecutor(
            repo_factory=repo_factory,
            registry=SchedulerRegistry(),
            queue=queue,
            instance_id="pod-1",
            max_concurrency=5,
        )
        await ex.shutdown()


class TestAutoPause:
    async def test_auto_pauses_after_threshold(self, executor, repo, queue):
        task = repo.add_task(
            make_task(
                handler_name="boom",
                interval_seconds=60,
                max_retries=1,
                max_consecutive_failures=2,
            )
        )
        await executor._execute(str(task.id))
        assert task.status == TaskStatus.ACTIVE
        assert task.consecutive_failures == 1
        assert await queue.size() == 1

        await executor._execute(str(task.id))
        assert task.status == TaskStatus.PAUSED
        assert task.consecutive_failures == 2
        assert task.next_run_at is None
        assert await queue.size() == 0

    async def test_success_resets_streak(self, executor, repo):
        task = repo.add_task(
            make_task(
                handler_name="ok_sync",
                interval_seconds=60,
                consecutive_failures=5,
                max_consecutive_failures=10,
            )
        )
        await executor._execute(str(task.id))
        assert task.consecutive_failures == 0

    async def test_no_threshold_never_pauses(self, executor, repo):
        task = repo.add_task(
            make_task(handler_name="boom", interval_seconds=60, max_retries=1)
        )
        for _ in range(3):
            await executor._execute(str(task.id))
        assert task.status == TaskStatus.ACTIVE


class TestSkipIfRunning:
    async def test_skips_when_prior_run_active(self, executor, repo, queue):
        task = repo.add_task(
            make_task(handler_name="ok_sync", interval_seconds=60, skip_if_running=True)
        )
        scheduled_for = task.next_run_at
        await repo.create_run(
            task_id=task.id,
            scheduled_for=scheduled_for - datetime.timedelta(seconds=60),
            attempt=1,
            instance_id="other-pod",
        )
        runs_before = len(repo.runs)

        await executor._execute(str(task.id))

        assert len(repo.runs) == runs_before
        assert task.next_run_at > scheduled_for
        assert await queue.size() == 1

    async def test_runs_when_no_active_run(self, executor, repo):
        task = repo.add_task(
            make_task(handler_name="ok_sync", interval_seconds=60, skip_if_running=True)
        )
        await executor._execute(str(task.id))
        assert _last_run(repo).status == RunStatus.SUCCESS


class TestCommitRetry:
    async def test_completion_write_is_retried(
        self, executor, repo, queue, monkeypatch
    ):
        calls = {"n": 0}
        original = repo.complete_run_and_reschedule

        async def flaky(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("transient commit failure")
            return await original(*args, **kwargs)

        monkeypatch.setattr(repo, "complete_run_and_reschedule", flaky)
        task = repo.add_task(make_task(handler_name="ok_sync", interval_seconds=60))

        await executor._execute(str(task.id))

        assert calls["n"] == 2
        assert _last_run(repo).status == RunStatus.SUCCESS
        assert await queue.size() == 1


class TestUnloggedRunRegistry:
    @staticmethod
    def _gated_executor(repo_factory, queue, started, release, *, track=True):
        reg = SchedulerRegistry()

        @reg.task(name="gated")
        async def gated():
            started.set()
            await release.wait()
            return {"ok": True}

        return TaskExecutor(
            repo_factory=repo_factory,
            registry=reg,
            queue=queue,
            instance_id="pod-1",
            max_concurrency=5,
            track_unlogged_runs=track,
        )

    async def test_marks_running_during_execution_then_clears(
        self, repo, repo_factory, queue
    ):
        started, release = asyncio.Event(), asyncio.Event()
        ex = self._gated_executor(repo_factory, queue, started, release)
        task = repo.add_task(
            make_task(handler_name="gated", interval_seconds=60, log_runs=False)
        )

        run = asyncio.ensure_future(ex._execute(str(task.id)))
        await asyncio.wait_for(started.wait(), 1.0)
        assert str(task.id) in await queue.running_ids()
        release.set()
        await run

        assert await queue.running_ids() == set()
        assert repo.runs == {}
        assert await queue.size() == 1

    async def test_clears_running_on_failure(self, repo, repo_factory, queue):
        reg = SchedulerRegistry()

        @reg.task(name="boom")
        def boom():
            raise RuntimeError("kaboom")

        ex = TaskExecutor(
            repo_factory=repo_factory,
            registry=reg,
            queue=queue,
            instance_id="pod-1",
            max_concurrency=5,
        )
        task = repo.add_task(
            make_task(handler_name="boom", interval_seconds=60, log_runs=False)
        )

        await ex._execute(str(task.id))
        assert await queue.running_ids() == set()

    async def test_logged_task_not_tracked(self, repo, repo_factory, queue):
        started, release = asyncio.Event(), asyncio.Event()
        ex = self._gated_executor(repo_factory, queue, started, release)
        task = repo.add_task(
            make_task(handler_name="gated", interval_seconds=60, log_runs=True)
        )

        run = asyncio.ensure_future(ex._execute(str(task.id)))
        await asyncio.wait_for(started.wait(), 1.0)
        assert await queue.running_ids() == set()
        release.set()
        await run

    async def test_adhoc_unlogged_not_tracked(self, repo, repo_factory, queue):
        from zeitq.queue import ADHOC_SUFFIX

        started, release = asyncio.Event(), asyncio.Event()
        ex = self._gated_executor(repo_factory, queue, started, release)
        task = repo.add_task(make_task(handler_name="gated", log_runs=False))

        run = asyncio.ensure_future(
            ex._execute(f"{task.id}{ADHOC_SUFFIX}")
        )
        await asyncio.wait_for(started.wait(), 1.0)
        assert await queue.running_ids() == set()
        release.set()
        await run

    async def test_tracking_disabled_does_not_mark(self, repo, repo_factory, queue):
        started, release = asyncio.Event(), asyncio.Event()
        ex = self._gated_executor(
            repo_factory, queue, started, release, track=False
        )
        task = repo.add_task(make_task(handler_name="gated", log_runs=False))

        run = asyncio.ensure_future(ex._execute(str(task.id)))
        await asyncio.wait_for(started.wait(), 1.0)
        assert await queue.running_ids() == set()
        release.set()
        await run

    async def test_skip_if_running_uses_redis_for_unlogged(
        self, repo, repo_factory, queue
    ):
        reg = SchedulerRegistry()
        calls = []

        @reg.task(name="counter")
        async def counter():
            calls.append(1)
            return {}

        ex = TaskExecutor(
            repo_factory=repo_factory,
            registry=reg,
            queue=queue,
            instance_id="pod-1",
            max_concurrency=5,
        )
        task = repo.add_task(
            make_task(
                handler_name="counter",
                interval_seconds=60,
                log_runs=False,
                skip_if_running=True,
            )
        )
        await queue.mark_running(
            str(task.id), utcnow() + datetime.timedelta(seconds=300)
        )
        before = task.next_run_at

        await ex._execute(str(task.id))

        assert calls == []
        assert task.next_run_at > before

    async def test_skip_if_running_ignores_redis_when_disabled(
        self, repo, repo_factory, queue
    ):
        reg = SchedulerRegistry()
        calls = []

        @reg.task(name="counter")
        async def counter():
            calls.append(1)
            return {}

        ex = TaskExecutor(
            repo_factory=repo_factory,
            registry=reg,
            queue=queue,
            instance_id="pod-1",
            max_concurrency=5,
            track_unlogged_runs=False,
        )
        task = repo.add_task(
            make_task(
                handler_name="counter",
                interval_seconds=60,
                log_runs=False,
                skip_if_running=True,
            )
        )
        await queue.mark_running(
            str(task.id), utcnow() + datetime.timedelta(seconds=300)
        )

        await ex._execute(str(task.id))
        assert calls == [1]


class TestHeartbeat:
    async def test_heartbeat_renews_lease(self, repo, repo_factory, queue, monkeypatch):
        reg = SchedulerRegistry()
        renews = []
        original = repo.renew_lease

        async def spy(run_id, lease_expires_at):
            renews.append(run_id)
            return await original(run_id, lease_expires_at)

        monkeypatch.setattr(repo, "renew_lease", spy)

        @reg.task(name="waits")
        async def waits():
            await asyncio.sleep(1.3)
            return {"ok": True}

        ex = TaskExecutor(
            repo_factory=repo_factory,
            registry=reg,
            queue=queue,
            instance_id="pod-1",
            max_concurrency=5,
            lease_timeout_seconds=3,
        )
        task = repo.add_task(make_task(handler_name="waits", interval_seconds=60))

        await ex._execute(str(task.id))
        assert _last_run(repo).status == RunStatus.SUCCESS
        assert len(renews) >= 1


class TestTerminate:
    @staticmethod
    def _gated_async_executor(repo_factory, queue, started, release):
        reg = SchedulerRegistry()

        @reg.task(name="gated")
        async def gated():
            started.set()
            await release.wait()
            return {"ok": True}

        return TaskExecutor(
            repo_factory=repo_factory,
            registry=reg,
            queue=queue,
            instance_id="pod-1",
            max_concurrency=5,
        )

    async def test_terminate_async_run_cancels_and_reschedules(
        self, repo, repo_factory, queue
    ):
        started, release = asyncio.Event(), asyncio.Event()
        ex = self._gated_async_executor(repo_factory, queue, started, release)
        task = repo.add_task(
            make_task(handler_name="gated", interval_seconds=60, log_runs=True)
        )

        run_fut = asyncio.ensure_future(ex._execute(str(task.id)))
        await asyncio.wait_for(started.wait(), 1.0)
        run = _last_run(repo)
        assert run.status == RunStatus.RUNNING
        assert run.id in ex._active_runs

        assert await ex.terminate(run.id) is True
        await run_fut

        assert run.status == RunStatus.CANCELLED
        assert run.error == "Terminated by operator"
        assert task.current_retry == 0
        assert await queue.size() == 1
        assert run.id not in ex._active_runs

    async def test_terminate_unknown_run_is_noop(self, executor):
        import uuid

        assert await executor.terminate(uuid.uuid4()) is False

    async def test_terminate_isolate_cancels_future(
        self, repo, repo_factory, queue, monkeypatch
    ):
        reg = SchedulerRegistry()

        @reg.task(name="iso_gated", isolate=True)
        def iso_gated():
            return {}

        ex = TaskExecutor(
            repo_factory=repo_factory,
            registry=reg,
            queue=queue,
            instance_id="pod-1",
            max_concurrency=5,
        )

        class _PendingPool:
            def __init__(self):
                self.fut = Future()

            def schedule(self, func, kwargs=None, timeout=None):
                return self.fut

        pool = _PendingPool()
        monkeypatch.setattr(ex, "_get_process_pool", lambda: pool)

        task = repo.add_task(
            make_task(handler_name="iso_gated", interval_seconds=60, log_runs=True)
        )
        run_fut = asyncio.ensure_future(ex._execute(str(task.id)))

        run = None
        for _ in range(100):
            await asyncio.sleep(0.01)
            if repo.runs:
                run = _last_run(repo)
                entry = ex._active_runs.get(run.id)
                if entry is not None and entry.future is not None:
                    break
        assert run is not None and ex._active_runs[run.id].future is not None

        assert await ex.terminate(run.id) is True
        await run_fut

        assert pool.fut.cancelled()
        assert run.status == RunStatus.CANCELLED

    async def test_terminate_adhoc_run_records_cancelled_no_reschedule(
        self, repo, repo_factory, queue
    ):
        from zeitq.queue import ADHOC_SUFFIX

        started, release = asyncio.Event(), asyncio.Event()
        ex = self._gated_async_executor(repo_factory, queue, started, release)
        task = repo.add_task(
            make_task(handler_name="gated", interval_seconds=60, log_runs=True)
        )

        run_fut = asyncio.ensure_future(ex._execute(f"{task.id}{ADHOC_SUFFIX}"))
        await asyncio.wait_for(started.wait(), 1.0)
        run = _last_run(repo)

        assert await ex.terminate(run.id) is True
        await run_fut

        assert run.status == RunStatus.CANCELLED
        assert await queue.size() == 0
