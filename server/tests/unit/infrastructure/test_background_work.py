import asyncio

import pytest
from loguru import logger

from infrastructure.background_work import (
    BackgroundWorkCoordinator,
    BackgroundWorkRejected,
)
from infrastructure.job.base import JobContext, JobResult
from infrastructure.job.scheduler import Scheduler


@pytest.mark.no_network
async def test_background_work_is_global_fifo_without_project_serialization():
    coordinator = BackgroundWorkCoordinator(max_concurrency=2)
    order: list[str] = []
    first_started = asyncio.Event()
    second_started = asyncio.Event()
    release = asyncio.Event()

    async def first_project_a_work():
        order.append("a-1")
        first_started.set()
        await release.wait()
        return "a-1"

    async def second_project_a_work():
        order.append("a-2")
        second_started.set()
        return "a-2"

    first = asyncio.create_task(
        coordinator.submit("project-a", first_project_a_work, name="profile")
    )
    await first_started.wait()
    second = asyncio.create_task(
        coordinator.submit("project-a", second_project_a_work, name="aac")
    )
    await second_started.wait()

    assert order == ["a-1", "a-2"]
    release.set()
    assert await asyncio.gather(first, second) == ["a-1", "a-2"]
    await coordinator.shutdown()


@pytest.mark.no_network
async def test_background_work_preserves_global_submission_order():
    coordinator = BackgroundWorkCoordinator(max_concurrency=1)
    order: list[str] = []
    first_started = asyncio.Event()
    release = asyncio.Event()

    async def operation(label: str, *, block: bool = False):
        order.append(label)
        if block:
            first_started.set()
            await release.wait()
        return label

    first = asyncio.create_task(
        coordinator.submit(
            "project-a", lambda: operation("a-1", block=True), name="profile"
        )
    )
    await first_started.wait()
    second = asyncio.create_task(
        coordinator.submit("project-a", lambda: operation("a-2"), name="profile")
    )
    third = asyncio.create_task(
        coordinator.submit("project-b", lambda: operation("b-1"), name="aac")
    )
    await asyncio.sleep(0)

    release.set()
    assert await asyncio.gather(first, second, third) == ["a-1", "a-2", "b-1"]
    assert order == ["a-1", "a-2", "b-1"]
    await coordinator.shutdown()


@pytest.mark.no_network
async def test_background_work_rejects_when_global_queue_is_full():
    coordinator = BackgroundWorkCoordinator(max_concurrency=1, max_queued_global=1)
    active_started = asyncio.Event()
    release_active = asyncio.Event()

    async def active_work():
        active_started.set()
        await release_active.wait()

    active = asyncio.create_task(
        coordinator.submit("project-a", active_work, name="profile")
    )
    await active_started.wait()
    queued = asyncio.create_task(
        coordinator.submit("project-a", active_work, name="aac")
    )
    await asyncio.sleep(0)

    with pytest.raises(BackgroundWorkRejected) as error:
        await coordinator.submit("project-b", active_work, name="document-index")

    assert error.value.details == {
        "project_id": "project-b",
        "name": "document-index",
        "reason": "global_queue_full",
        "limit": 1,
        "queued": 1,
    }
    assert coordinator.snapshot()["rejected_by_reason"] == {"global_queue_full": 1}

    release_active.set()
    await asyncio.gather(active, queued)
    await coordinator.shutdown()


@pytest.mark.no_network
async def test_background_work_coalesces_by_project_and_operation_key():
    coordinator = BackgroundWorkCoordinator()
    started = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def profile_work():
        nonlocal calls
        calls += 1
        started.set()
        await release.wait()
        return "profile-complete"

    first = asyncio.create_task(
        coordinator.submit(
            "project-a", profile_work, name="profile", coalesce_key="profile"
        )
    )
    await started.wait()
    duplicate = asyncio.create_task(
        coordinator.submit(
            "project-a", profile_work, name="profile", coalesce_key="profile"
        )
    )
    await asyncio.sleep(0)

    assert coordinator.snapshot()["coalesced"] == 1
    assert calls == 1
    release.set()
    assert await asyncio.gather(first, duplicate) == [
        "profile-complete",
        "profile-complete",
    ]
    await coordinator.shutdown()


@pytest.mark.no_network
async def test_cancel_owner_preserves_unrelated_project_work():
    coordinator = BackgroundWorkCoordinator(max_concurrency=1, max_queued_global=3)
    started = asyncio.Event()
    release = asyncio.Event()

    async def owned_work():
        started.set()
        await release.wait()

    async def unrelated_work():
        return "kept"

    active = asyncio.create_task(
        coordinator.submit(
            "project-a",
            owned_work,
            name="document-index",
            owner="project:project-a:document-index",
        )
    )
    await started.wait()
    unrelated = asyncio.create_task(
        coordinator.submit(
            "project-a",
            unrelated_work,
            name="episode",
            owner="project:project-a:episode",
        )
    )

    await coordinator.cancel_owner("project:project-a:document-index")
    with pytest.raises(asyncio.CancelledError):
        await active
    assert await unrelated == "kept"
    await coordinator.shutdown()


@pytest.mark.no_network
async def test_global_shutdown_cancels_queued_and_active_operations():
    coordinator = BackgroundWorkCoordinator(max_concurrency=1)
    active_started = asyncio.Event()
    active_stopped = asyncio.Event()

    async def active_work():
        active_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            active_stopped.set()

    async def queued_work():
        raise AssertionError("queued work must not run after shutdown")

    active = asyncio.create_task(
        coordinator.submit("project-a", active_work, name="profile")
    )
    await active_started.wait()
    queued = asyncio.create_task(
        coordinator.submit("project-b", queued_work, name="aac")
    )
    await asyncio.sleep(0)

    await coordinator.shutdown()
    await active_stopped.wait()
    with pytest.raises(asyncio.CancelledError):
        await active
    with pytest.raises(asyncio.CancelledError):
        await queued
    with pytest.raises(RuntimeError, match="closed"):
        await coordinator.submit("project-a", active_work, name="profile")


@pytest.mark.no_network
async def test_submit_waiting_for_queue_lock_is_rejected_after_shutdown_starts():
    coordinator = BackgroundWorkCoordinator()
    await coordinator.start()

    async def work():
        return "never admitted"

    async with coordinator._condition:
        pending_submit = asyncio.create_task(
            coordinator.submit("project-a", work, name="profile")
        )
        await asyncio.sleep(0)
        shutdown = asyncio.create_task(coordinator.shutdown())
        await asyncio.sleep(0)

    with pytest.raises(RuntimeError, match="closed"):
        await pending_submit
    await shutdown


@pytest.mark.no_network
async def test_scheduler_submits_stable_project_owned_coalesce_key(monkeypatch):
    async def ignore_events(*args, **kwargs):
        pass

    class RecordingBackgroundWork:
        def __init__(self):
            self.calls = []

        async def submit(
            self, project_id, operation, *, name, owner=None, coalesce_key=None
        ):
            self.calls.append((project_id, name, coalesce_key))
            return await operation()

    class ProfileJob:
        name = "profile_refinement"

        async def execute(self, _ctx):
            return JobResult(success=True, summary="profile complete")

    monkeypatch.setattr("infrastructure.job.scheduler.emit", ignore_events)
    background_work = RecordingBackgroundWork()
    scheduler = Scheduler("ada", "project-a", background_work=background_work)

    result = await scheduler._execute_job(
        ProfileJob(),
        JobContext(user_name="ada", project_id="project-a"),
    )

    assert result.success is True
    assert background_work.calls == [
        ("project-a", "profile_refinement", "job:profile_refinement")
    ]


@pytest.mark.no_network
async def test_scheduler_failure_does_not_emit_or_log_exception_content(monkeypatch):
    private_text = "private stored source passage"
    emitted = []
    logged = []

    async def capture_event(_scope, _component, _event, data):
        emitted.append(data)

    class FailingJob:
        name = "project_semantic"

        async def execute(self, _ctx):
            raise RuntimeError(private_text)

    monkeypatch.setattr("infrastructure.job.scheduler.emit", capture_event)
    sink = logger.add(lambda message: logged.append(str(message)))
    try:
        scheduler = Scheduler("ada", "project-a")
        result = await scheduler._execute_job(
            FailingJob(), JobContext(user_name="ada", project_id="project-a")
        )
    finally:
        logger.remove(sink)

    assert result is None
    assert emitted[-1] == {"name": "project_semantic", "error_type": "RuntimeError"}
    assert all(private_text not in str(record) for record in (*emitted, *logged))


@pytest.mark.no_network
async def test_scheduler_preflight_failure_does_not_log_exception_content():
    private_text = "private admission source passage"
    logged = []

    class FailingCheck:
        name = "project_semantic"
        enabled = True

        async def should_run(self, _ctx):
            raise RuntimeError(private_text)

    scheduler = Scheduler("ada", "project-a")
    scheduler.register(FailingCheck())
    scheduler._is_running = True
    sink = logger.add(lambda message: logged.append(str(message)))
    try:
        await scheduler._check_jobs()
    finally:
        logger.remove(sink)

    assert scheduler.snapshot_for_health()["check_failures_by_job"] == {
        "project_semantic": 1
    }
    assert any("RuntimeError" in record for record in logged)
    assert all(private_text not in record for record in logged)


@pytest.mark.no_network
async def test_scheduler_task_cleanup_does_not_log_exception_content():
    private_text = "private task source passage"
    logged = []

    async def fail():
        raise RuntimeError(private_text)

    scheduler = Scheduler("ada", "project-a")
    task = asyncio.create_task(fail())
    scheduler._running_tasks["project_semantic"] = task
    sink = logger.add(lambda message: logged.append(str(message)))
    try:
        await asyncio.sleep(0)
        scheduler._cleanup_task("project_semantic", task)
    finally:
        logger.remove(sink)

    assert scheduler.snapshot_for_health()["recent_outcomes"][-1]["state"] == "failed"
    assert any("RuntimeError" in record for record in logged)
    assert all(private_text not in record for record in logged)


class _StubJob:
    enabled = True

    def __init__(self, name, execute):
        self.name = name
        self._execute = execute

    async def should_run(self, _ctx):
        return False

    async def execute(self, ctx):
        return await self._execute(ctx)


@pytest.mark.no_network
async def test_scheduler_stop_cancels_running_work_after_its_grace_period(monkeypatch):
    async def ignore_events(*args, **kwargs):
        pass

    monkeypatch.setattr("infrastructure.job.scheduler.emit", ignore_events)
    started = asyncio.Event()

    async def block(_ctx):
        started.set()
        await asyncio.Event().wait()

    coordinator = BackgroundWorkCoordinator(max_concurrency=1)
    scheduler = Scheduler("ada", "project-a", background_work=coordinator)
    scheduler.SHUTDOWN_TIMEOUT = 0.2
    job = _StubJob("blocked", block)
    scheduler.register(job)
    scheduler._is_running = True
    scheduler.wake_job("blocked")
    ctx = JobContext(user_name="ada", project_id="project-a")
    try:
        await scheduler._schedule_if_due("blocked", job, ctx)
        await asyncio.wait_for(started.wait(), 2)

        await asyncio.wait_for(scheduler.stop(), 5)

        run = scheduler.snapshot_for_health()
        assert coordinator.snapshot()["active_by_owner"] == {}
        assert scheduler._job_runs["blocked"]["state"] == "cancelled"
        assert run is not None
    finally:
        await coordinator.shutdown()


@pytest.mark.no_network
async def test_scheduler_stop_drops_queued_work_and_lets_running_work_finish(monkeypatch):
    async def ignore_events(*args, **kwargs):
        pass

    monkeypatch.setattr("infrastructure.job.scheduler.emit", ignore_events)
    started = asyncio.Event()

    async def briefly(_ctx):
        started.set()
        await asyncio.sleep(0.3)
        return JobResult(success=True, summary="done")

    async def never(_ctx):
        raise AssertionError("queued work must not start after stop")

    coordinator = BackgroundWorkCoordinator(max_concurrency=1)
    scheduler = Scheduler("ada", "project-a", background_work=coordinator)
    scheduler.SHUTDOWN_TIMEOUT = 5
    running, queued = _StubJob("running", briefly), _StubJob("queued", never)
    for job in (running, queued):
        scheduler.register(job)
    scheduler._is_running = True
    ctx = JobContext(user_name="ada", project_id="project-a")
    try:
        for job in (running, queued):
            scheduler.wake_job(job.name)
            await scheduler._schedule_if_due(job.name, job, ctx)
        await asyncio.wait_for(started.wait(), 2)

        await asyncio.wait_for(scheduler.stop(), 3)

        assert scheduler._job_runs["running"]["state"] == "completed"
        assert scheduler._job_runs["queued"]["state"] == "cancelled"
    finally:
        await coordinator.shutdown()


@pytest.mark.no_network
async def test_wake_for_disabled_job_is_discarded(monkeypatch):
    scheduler = Scheduler("ada", "project-a")

    async def run_job(_ctx):
        return JobResult(success=True, summary="")

    job = _StubJob("off", run_job)
    job.enabled = False
    scheduler.register(job)
    scheduler._is_running = True
    assert scheduler.wake_job("off") is True

    await scheduler._schedule_if_due(
        "off", job, JobContext(user_name="ada", project_id="project-a")
    )

    assert scheduler._requested_jobs == set()


@pytest.mark.no_network
async def test_background_work_survives_a_synchronous_operation_failure():
    coordinator = BackgroundWorkCoordinator(max_concurrency=1)

    def raises_immediately():
        raise ValueError("boom")

    def not_awaitable():
        return 5

    async def fine():
        return "ok"

    try:
        with pytest.raises(ValueError, match="boom"):
            await asyncio.wait_for(
                coordinator.submit("p", raises_immediately, name="sync-raise"), 2
            )
        with pytest.raises(TypeError):
            await asyncio.wait_for(
                coordinator.submit("p", not_awaitable, name="sync-bad"), 2
            )
        assert await asyncio.wait_for(coordinator.submit("p", fine, name="fine"), 2) == "ok"
    finally:
        await coordinator.shutdown()


@pytest.mark.no_network
async def test_background_worker_cancel_is_not_swallowed():
    coordinator = BackgroundWorkCoordinator(max_concurrency=1)
    started = asyncio.Event()

    async def block():
        started.set()
        await asyncio.Event().wait()

    submitted = asyncio.create_task(coordinator.submit("p", block, name="block"))
    await asyncio.wait_for(started.wait(), 2)
    worker = coordinator._workers[0]

    worker.cancel()
    await asyncio.wait_for(asyncio.gather(worker, return_exceptions=True), 2)

    assert worker.cancelled()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(submitted, 2)
    await coordinator.shutdown()
