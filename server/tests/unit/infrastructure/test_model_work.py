import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from infrastructure.model_work import (
    ModelWorkCoordinator,
    ModelWorkPriority,
    ModelWorkRejected,
)
from infrastructure.work_record import WorkRecord, WorkScope, WorkStatus


@pytest.fixture
async def model_work():
    executor = ThreadPoolExecutor(max_workers=2)
    coordinator = ModelWorkCoordinator(
        executor,
        foreground_concurrency=1,
        background_concurrency=1,
        max_queued_foreground=1,
        max_queued_background=1,
        foreground_timeout_seconds=None,
    )
    try:
        yield coordinator
    finally:
        await coordinator.shutdown()
        executor.shutdown(wait=True)


@pytest.mark.no_network
async def test_model_work_rejects_a_lane_that_reaches_its_queue_limit(model_work):
    started = asyncio.Event()
    release = asyncio.Event()

    async def active_work():
        started.set()
        await release.wait()
        return "active"

    active = asyncio.create_task(
        model_work.submit(
            active_work,
            priority=ModelWorkPriority.FOREGROUND,
            name="embedding",
        )
    )
    await started.wait()
    queued = asyncio.create_task(
        model_work.submit(
            lambda: asyncio.sleep(0, result="queued"),
            priority=ModelWorkPriority.FOREGROUND,
            name="embedding",
        )
    )
    await asyncio.sleep(0)

    with pytest.raises(ModelWorkRejected) as error:
        await model_work.submit(
            lambda: asyncio.sleep(0, result="rejected"),
            priority=ModelWorkPriority.FOREGROUND,
            name="embedding",
        )

    assert error.value.details == {
        "priority": "foreground",
        "name": "embedding",
        "reason": "queue_full",
        "limit": 1,
        "queued": 1,
    }
    assert model_work.snapshot()["rejected"] == 1

    release.set()
    assert await active == "active"
    assert await queued == "queued"


@pytest.mark.no_network
async def test_model_work_cancelling_a_queued_caller_does_not_run_or_leak(model_work):
    started = asyncio.Event()
    release = asyncio.Event()
    queued_calls = 0

    async def active_work():
        started.set()
        await release.wait()

    async def queued_work():
        nonlocal queued_calls
        queued_calls += 1

    active = asyncio.create_task(
        model_work.submit(
            active_work,
            priority=ModelWorkPriority.BACKGROUND,
            name="document-index",
        )
    )
    await started.wait()
    queued = asyncio.create_task(
        model_work.submit(
            queued_work,
            priority=ModelWorkPriority.BACKGROUND,
            name="document-index",
        )
    )
    await asyncio.sleep(0)
    queued.cancel()
    with pytest.raises(asyncio.CancelledError):
        await queued

    release.set()
    await active
    await asyncio.sleep(0)
    snapshot = model_work.snapshot()
    assert queued_calls == 0
    assert snapshot["queued"] == 0
    assert snapshot["in_flight"] == 0
    assert snapshot["cancelled"] == 1


@pytest.mark.no_network
async def test_model_work_failure_without_a_message_settles_and_keeps_the_worker(model_work):
    scope = WorkScope(
        user_name="ada", project_id="project-1", session_id="session-1"
    )
    record = WorkRecord.for_model_operation("embedding", scope)

    async def fail():
        raise TimeoutError()

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(model_work.submit(
            fail,
            priority=ModelWorkPriority.BACKGROUND,
            name="embedding",
            work_record=record,
        ), 2)
    assert record.status is WorkStatus.FAILED
    assert record.summary == "TimeoutError"

    # The lane's only worker survived the failure.
    result = await asyncio.wait_for(model_work.submit(
        lambda: asyncio.sleep(0, result="embedded"),
        priority=ModelWorkPriority.BACKGROUND,
        name="embedding",
    ), 2)
    assert result == "embedded"


@pytest.mark.no_network
async def test_model_work_records_terminal_state_and_parent_summary(model_work):
    scope = WorkScope(
        user_name="ada", project_id="project-1", session_id="session-1"
    )
    parent = WorkRecord.for_semantic_window(scope, "window-1")
    child = WorkRecord.for_model_operation("embedding", scope, parent_id=parent.id)

    result = await model_work.submit(
        lambda: asyncio.sleep(0, result="embedded"),
        priority=ModelWorkPriority.FOREGROUND,
        name="embedding",
        work_record=child,
        parent_work_record=parent,
    )

    assert result == "embedded"
    assert child.status is WorkStatus.SUCCEEDED
    assert parent.metadata["model_work"][0]["status"] == WorkStatus.SUCCEEDED
    snapshot = model_work.snapshot()
    assert snapshot["queued"] == 0
    assert snapshot["in_flight"] == 0
    assert snapshot["completed"] == 1
    assert snapshot["work_by_name"]["embedding"]["queued"] == 0


@pytest.mark.no_network
async def test_model_work_worker_cancel_is_not_swallowed(model_work):
    started = asyncio.Event()

    async def block():
        started.set()
        await asyncio.Event().wait()

    submitted = asyncio.create_task(
        model_work.submit(block, priority=ModelWorkPriority.FOREGROUND, name="block")
    )
    await asyncio.wait_for(started.wait(), 2)
    workers = list(model_work._workers)

    for worker in workers:
        worker.cancel()
    await asyncio.wait_for(asyncio.gather(*workers, return_exceptions=True), 2)

    assert all(worker.cancelled() for worker in workers)
    submitted.cancel()
    await asyncio.gather(submitted, return_exceptions=True)


@pytest.mark.no_network
async def test_model_work_shutdown_is_bounded_when_work_ignores_cancel():
    executor = ThreadPoolExecutor(max_workers=1)
    coordinator = ModelWorkCoordinator(executor, foreground_timeout_seconds=None)
    coordinator.SHUTDOWN_TIMEOUT_SECONDS = 0.2
    started = asyncio.Event()
    release = asyncio.Event()

    async def stubborn():
        started.set()
        while not release.is_set():
            try:
                await asyncio.sleep(0.01)
            except asyncio.CancelledError:
                pass

    submitted = asyncio.create_task(
        coordinator.submit(
            stubborn, priority=ModelWorkPriority.FOREGROUND, name="stubborn"
        )
    )
    await asyncio.wait_for(started.wait(), 2)

    await asyncio.wait_for(coordinator.shutdown(), 3)

    release.set()
    submitted.cancel()
    await asyncio.gather(submitted, return_exceptions=True)
    executor.shutdown(wait=True)


@pytest.mark.no_network
async def test_model_work_foreground_timeout_frees_the_lane_for_the_next_call():
    executor = ThreadPoolExecutor(max_workers=2)
    coordinator = ModelWorkCoordinator(
        executor, foreground_concurrency=1, foreground_timeout_seconds=0.05
    )
    release = threading.Event()
    try:
        with pytest.raises(asyncio.TimeoutError):
            await coordinator.run_blocking(
                lambda: release.wait(5),
                priority=ModelWorkPriority.FOREGROUND,
                name="hung",
            )

        result = await asyncio.wait_for(
            coordinator.run_blocking(
                lambda: "next",
                priority=ModelWorkPriority.FOREGROUND,
                name="next",
            ),
            2,
        )
        assert result == "next"
        snapshot = coordinator.snapshot()
        assert snapshot["timed_out"] == 1
        assert snapshot["abandoned_by_priority"]["foreground"] == 1
        assert snapshot["in_flight"] == 0

        release.set()
        for _ in range(100):
            if coordinator.snapshot()["abandoned_by_priority"]["foreground"] == 0:
                break
            await asyncio.sleep(0.01)
        assert coordinator.snapshot()["abandoned_by_priority"]["foreground"] == 0
    finally:
        release.set()
        await coordinator.shutdown()
        executor.shutdown(wait=True)


@pytest.mark.no_network
async def test_model_work_abandoned_operations_are_bounded_and_fail_fast():
    executor = ThreadPoolExecutor(max_workers=4)
    coordinator = ModelWorkCoordinator(
        executor, foreground_concurrency=1, foreground_timeout_seconds=0.05
    )
    coordinator.MAX_ABANDONED_PER_LANE = 2
    release = threading.Event()
    try:
        for _ in range(2):
            with pytest.raises(asyncio.TimeoutError):
                await coordinator.run_blocking(
                    lambda: release.wait(5),
                    priority=ModelWorkPriority.FOREGROUND,
                    name="hung",
                )

        with pytest.raises(ModelWorkRejected) as error:
            await coordinator.run_blocking(
                lambda: "never",
                priority=ModelWorkPriority.FOREGROUND,
                name="next",
            )
        assert error.value.details["reason"] == "abandoned_limit"
        assert error.value.details["limit"] == 2

        # The background lane has its own budget and still works.
        assert (
            await asyncio.wait_for(
                coordinator.run_blocking(
                    lambda: "bg",
                    priority=ModelWorkPriority.BACKGROUND,
                    name="bg",
                ),
                2,
            )
            == "bg"
        )

        release.set()
        for _ in range(100):
            if coordinator.snapshot()["abandoned_by_priority"]["foreground"] == 0:
                break
            await asyncio.sleep(0.01)
        # Once the hung operations finish, the lane accepts work again.
        assert (
            await coordinator.run_blocking(
                lambda: "again",
                priority=ModelWorkPriority.FOREGROUND,
                name="next",
            )
            == "again"
        )
    finally:
        release.set()
        await coordinator.shutdown()
        executor.shutdown(wait=True)
