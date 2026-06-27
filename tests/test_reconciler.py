"""Tests for the TaskReconciler: PG->ZSET reload and lost-run requeue."""

import datetime

import pytest

from zeitq.schemas import RunStatus, TaskStatus
from zeitq.engine import TaskReconciler

from conftest import make_task, make_repo_factory


def utcnow():
    return datetime.datetime.now(datetime.UTC)


class StubExecutor:
    def __init__(self):
        self.requeued = []

    async def handle_failed_attempt(
        self,
        repo,
        task,
        attempt,
        log,
        *,
        run_id=None,
        error=None,
        duration_ms=None,
        run_status=None,
    ):
        self.requeued.append((task.id, attempt))
        if run_id is not None and run_status is not None:
            await repo.finish_run(run_id, status=run_status, error=error)


def make_reconciler(
    repo, queue, executor, lease_timeout_seconds=900, reload_buffer_seconds=30.0,
    leader_lock=None, track_unlogged_runs=True,
):
    return TaskReconciler(
        repo_factory=make_repo_factory(repo),
        queue=queue,
        executor=executor,
        service_name="svc",
        poll_interval_seconds=0.01,
        lease_timeout_seconds=lease_timeout_seconds,
        reload_buffer_seconds=reload_buffer_seconds,
        leader_lock=leader_lock,
        track_unlogged_runs=track_unlogged_runs,
    )


class TestReload:
    async def test_reloads_active_tasks(self, repo, queue):
        t1 = repo.add_task(make_task(handler_name="a", next_run_at=utcnow()))
        t2 = repo.add_task(make_task(handler_name="b", next_run_at=utcnow()))
        rec = make_reconciler(repo, queue, StubExecutor())

        count = await rec.reload_from_db()
        assert count == 2
        assert await queue.size() == 2

    async def test_skips_tasks_with_running_run(self, repo, queue):
        t1 = repo.add_task(make_task(handler_name="a", next_run_at=utcnow()))
        t2 = repo.add_task(make_task(handler_name="b", next_run_at=utcnow()))
        await repo.create_run(
            task_id=t2.id, scheduled_for=utcnow(), attempt=1, instance_id="pod"
        )
        rec = make_reconciler(repo, queue, StubExecutor())

        count = await rec.reload_from_db()
        assert count == 1
        assert await queue.size() == 1
        member, _ = await queue.peek_min()
        assert member == str(t1.id)

    async def test_skips_tasks_without_next_run(self, repo, queue):
        repo.add_task(make_task(handler_name="a", next_run_at=None))
        rec = make_reconciler(repo, queue, StubExecutor())
        assert await rec.reload_from_db() == 0

    async def test_windowed_reload_skips_far_future_tasks(self, repo, queue):
        in_window = repo.add_task(
            make_task(handler_name="soon", next_run_at=utcnow())
        )
        repo.add_task(
            make_task(
                handler_name="later",
                next_run_at=utcnow() + datetime.timedelta(hours=1),
            )
        )
        rec = make_reconciler(
            repo, queue, StubExecutor(), reload_buffer_seconds=30.0
        )
        count = await rec.reload_from_db()
        assert count == 1
        member, _ = await queue.peek_min()
        assert member == str(in_window.id)

    async def test_windowed_reload_includes_overdue_tasks(self, repo, queue):
        overdue = repo.add_task(
            make_task(
                handler_name="overdue",
                next_run_at=utcnow() - datetime.timedelta(hours=5),
            )
        )
        rec = make_reconciler(repo, queue, StubExecutor())
        assert await rec.reload_from_db() == 1
        member, _ = await queue.peek_min()
        assert member == str(overdue.id)


class TestRequeueLost:
    async def test_marks_lost_and_requeues(self, repo, queue):
        task = repo.add_task(make_task(handler_name="a"))
        run = await repo.create_run(
            task_id=task.id, scheduled_for=utcnow(), attempt=2, instance_id="dead-pod"
        )
        run.started_at = utcnow() - datetime.timedelta(hours=2)
        executor = StubExecutor()
        rec = make_reconciler(repo, queue, executor, lease_timeout_seconds=60)

        requeued = await rec.requeue_lost_runs()
        assert requeued == 1
        assert run.status == RunStatus.LOST
        assert executor.requeued == [(task.id, 2)]

    async def test_recent_running_run_not_touched(self, repo, queue):
        task = repo.add_task(make_task(handler_name="a"))
        run = await repo.create_run(
            task_id=task.id, scheduled_for=utcnow(), attempt=1, instance_id="pod"
        )
        executor = StubExecutor()
        rec = make_reconciler(repo, queue, executor, lease_timeout_seconds=900)

        assert await rec.requeue_lost_runs() == 0
        assert run.status == RunStatus.RUNNING
        assert executor.requeued == []

    async def test_lost_run_for_inactive_task_skipped(self, repo, queue):
        task = repo.add_task(make_task(handler_name="a", status=TaskStatus.PAUSED))
        run = await repo.create_run(
            task_id=task.id, scheduled_for=utcnow(), attempt=1, instance_id="pod"
        )
        run.started_at = utcnow() - datetime.timedelta(hours=2)
        executor = StubExecutor()
        rec = make_reconciler(repo, queue, executor, lease_timeout_seconds=60)

        requeued = await rec.requeue_lost_runs()
        assert run.status == RunStatus.LOST
        assert requeued == 0
        assert executor.requeued == []

    async def test_expired_lease_is_reclaimed(self, repo, queue):
        task = repo.add_task(make_task(handler_name="a"))
        run = await repo.create_run(
            task_id=task.id,
            scheduled_for=utcnow(),
            attempt=1,
            instance_id="dead-pod",
            lease_expires_at=utcnow() - datetime.timedelta(seconds=1),
        )
        executor = StubExecutor()
        rec = make_reconciler(repo, queue, executor, lease_timeout_seconds=900)

        assert await rec.requeue_lost_runs() == 1
        assert run.status == RunStatus.LOST
        assert executor.requeued == [(task.id, 1)]

    async def test_live_lease_not_reclaimed(self, repo, queue):
        task = repo.add_task(make_task(handler_name="a"))
        run = await repo.create_run(
            task_id=task.id,
            scheduled_for=utcnow(),
            attempt=1,
            instance_id="pod",
            lease_expires_at=utcnow() + datetime.timedelta(seconds=300),
        )
        run.started_at = utcnow() - datetime.timedelta(hours=5)
        executor = StubExecutor()
        rec = make_reconciler(repo, queue, executor, lease_timeout_seconds=60)

        assert await rec.requeue_lost_runs() == 0
        assert run.status == RunStatus.RUNNING
        assert executor.requeued == []


class TestReloadSkipsRedisRunning:
    async def test_skips_task_with_live_redis_lease(self, repo, queue):
        t1 = repo.add_task(
            make_task(handler_name="a", next_run_at=utcnow(), log_runs=False)
        )
        t2 = repo.add_task(
            make_task(handler_name="b", next_run_at=utcnow(), log_runs=False)
        )
        await queue.mark_running(
            str(t2.id), utcnow() + datetime.timedelta(seconds=300)
        )
        rec = make_reconciler(repo, queue, StubExecutor())

        count = await rec.reload_from_db()
        assert count == 1
        member, _ = await queue.peek_min()
        assert member == str(t1.id)

    async def test_ignores_registry_when_tracking_disabled(self, repo, queue):
        t = repo.add_task(
            make_task(handler_name="a", next_run_at=utcnow(), log_runs=False)
        )
        await queue.mark_running(str(t.id), utcnow() + datetime.timedelta(seconds=300))
        rec = make_reconciler(repo, queue, StubExecutor(), track_unlogged_runs=False)

        assert await rec.reload_from_db() == 1


class TestReclaimLostRedisRuns:
    async def test_requeues_expired_entry(self, repo, queue):
        task = repo.add_task(
            make_task(handler_name="a", next_run_at=utcnow(), log_runs=False)
        )
        await queue.mark_running(str(task.id), utcnow() - datetime.timedelta(seconds=1))
        rec = make_reconciler(repo, queue, StubExecutor())

        reclaimed = await rec.reclaim_lost_redis_runs()
        assert reclaimed == 1
        assert await queue.running_ids() == set()
        member, _ = await queue.peek_min()
        assert member == str(task.id)

    async def test_ignores_live_lease(self, repo, queue):
        task = repo.add_task(make_task(handler_name="a", log_runs=False))
        await queue.mark_running(
            str(task.id), utcnow() + datetime.timedelta(seconds=300)
        )
        rec = make_reconciler(repo, queue, StubExecutor())

        assert await rec.reclaim_lost_redis_runs() == 0
        assert await queue.running_ids() == {str(task.id)}
        assert await queue.size() == 0

    async def test_drops_expired_entry_for_inactive_task(self, repo, queue):
        task = repo.add_task(
            make_task(handler_name="a", status=TaskStatus.PAUSED, log_runs=False)
        )
        await queue.mark_running(str(task.id), utcnow() - datetime.timedelta(seconds=1))
        rec = make_reconciler(repo, queue, StubExecutor())

        assert await rec.reclaim_lost_redis_runs() == 0
        assert await queue.running_ids() == set()
        assert await queue.size() == 0

    async def test_noop_when_tracking_disabled(self, repo, queue):
        task = repo.add_task(make_task(handler_name="a", log_runs=False))
        await queue.mark_running(str(task.id), utcnow() - datetime.timedelta(seconds=1))
        rec = make_reconciler(repo, queue, StubExecutor(), track_unlogged_runs=False)

        assert await rec.reclaim_lost_redis_runs() == 0
        assert await queue.running_ids() == {str(task.id)}


class TestReconcileOnce:
    async def test_runs_both_steps_and_swallows_errors(self, repo, queue, monkeypatch):
        rec = make_reconciler(repo, queue, StubExecutor())

        async def boom():
            raise RuntimeError("db error")

        monkeypatch.setattr(rec, "requeue_lost_runs", boom)
        await rec.reconcile_once()

    async def test_reload_failure_is_swallowed(self, repo, queue, monkeypatch):
        rec = make_reconciler(repo, queue, StubExecutor())

        async def boom():
            raise RuntimeError("reload error")

        monkeypatch.setattr(rec, "reload_from_db", boom)
        await rec.reconcile_once()


class TestRunLoop:
    async def test_run_invokes_reconcile_then_stops(self, repo, queue, monkeypatch):
        import asyncio

        rec = make_reconciler(repo, queue, StubExecutor())
        calls = []

        async def fake_reconcile():
            calls.append(1)
            rec.stop()

        monkeypatch.setattr(rec, "reconcile_once", fake_reconcile)
        await asyncio.wait_for(rec.run(), timeout=2)
        assert calls == [1]
        assert rec._running is False


class _FakeLeaderLock:
    def __init__(self, is_leader):
        self._is_leader = is_leader
        self.released = False

    async def acquire_or_renew(self):
        return self._is_leader

    async def release(self):
        self.released = True


class TestLeaderGating:
    async def test_non_leader_skips_reconcile(self, repo, queue, monkeypatch):
        import asyncio

        lock = _FakeLeaderLock(is_leader=False)
        rec = make_reconciler(repo, queue, StubExecutor(), leader_lock=lock)
        calls = []

        async def fake_reconcile():
            calls.append(1)

        monkeypatch.setattr(rec, "reconcile_once", fake_reconcile)

        async def stop_soon():
            await asyncio.sleep(0.05)
            rec.stop()

        await asyncio.gather(asyncio.wait_for(rec.run(), timeout=2), stop_soon())
        assert calls == []
        assert lock.released is True

    async def test_leader_reconciles_and_releases(self, repo, queue, monkeypatch):
        import asyncio

        lock = _FakeLeaderLock(is_leader=True)
        rec = make_reconciler(repo, queue, StubExecutor(), leader_lock=lock)
        calls = []

        async def fake_reconcile():
            calls.append(1)
            rec.stop()

        monkeypatch.setattr(rec, "reconcile_once", fake_reconcile)
        await asyncio.wait_for(rec.run(), timeout=2)
        assert calls == [1]
        assert lock.released is True
