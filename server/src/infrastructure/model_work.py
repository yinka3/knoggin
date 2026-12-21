"""Bounded, prioritized execution for process-wide ML and NLP resources."""

import asyncio
import itertools
from concurrent.futures import Executor
from dataclasses import dataclass
from enum import IntEnum
from functools import partial
from time import perf_counter
from typing import Awaitable, Callable, Optional, TypeVar

from loguru import logger

from common.exceptions import EngineError
from common.schema.health import sanitize_health_details
from infrastructure.work_record import WorkRecord

ResultT = TypeVar("ResultT")


class ModelWorkPriority(IntEnum):
    """Lower values are scheduled before higher values."""

    FOREGROUND = 0
    BACKGROUND = 10


class ModelWorkRejected(EngineError):
    """Raised when a model-work lane reaches its bounded queue limit."""

    def __init__(
        self,
        *,
        priority: ModelWorkPriority,
        name: str,
        limit: int,
        queued: int,
        reason: str = "queue_full",
    ):
        lane = priority.name.lower()
        message = (
            f"Model work '{name}' was rejected because the {lane} lane has "
            f"{queued} timed-out operations still running"
            if reason == "abandoned_limit"
            else f"Model work '{name}' was rejected because the {lane} queue is full"
        )
        super().__init__(
            message,
            code="model_work_rejected",
            details={
                "priority": lane,
                "name": name,
                "reason": reason,
                "limit": limit,
                "queued": queued,
            },
        )


@dataclass
class QueuedModelTask:
    """Runtime-only queue payload owned by workflow telemetry."""

    future: asyncio.Future
    operation: Optional[Callable[[], Awaitable]]
    queued_at: float
    name: str
    work_record: Optional[WorkRecord] = None
    parent_work_record: Optional[WorkRecord] = None
    cancellation_summary: str = "Caller cancelled before execution"
    # Resolved by the caller's deadline handler to release a running task's
    # worker slot while the operation itself keeps running.
    abandon: Optional[asyncio.Future] = None
    running: bool = False


class _OperationAbandoned(Exception):
    """The caller's deadline passed while the operation was still running."""


class ModelWorkCoordinator:
    """Run ML/NLP work in bounded foreground and background execution lanes.

    The foreground lane is reserved for interactive agent requests.  Background
    work therefore cannot occupy its slot, even while it is running.
    """

    SHUTDOWN_TIMEOUT_SECONDS = 30.0
    # A timed-out operation cannot be stopped (executor threads are not
    # cancellable), so it is abandoned: it stops holding its lane's worker slot
    # but still runs.  This bounds how many may pile up per lane.
    MAX_ABANDONED_PER_LANE = 4

    def __init__(
        self,
        executor: Executor,
        *,
        foreground_concurrency: int = 1,
        background_concurrency: int = 1,
        max_queued_foreground: int = 32,
        max_queued_background: int = 64,
        foreground_timeout_seconds: float | None = 30.0,
    ):
        if foreground_concurrency < 1 or background_concurrency < 1:
            raise ValueError("each model-work lane must have at least one worker")
        if max_queued_foreground < 1 or max_queued_background < 1:
            raise ValueError("each model-work queue limit must be positive")
        if foreground_timeout_seconds is not None and foreground_timeout_seconds <= 0:
            raise ValueError("foreground_timeout_seconds must be positive or None")
        self._executor = executor
        self._foreground_concurrency = foreground_concurrency
        self._background_concurrency = background_concurrency
        self._max_queued = {
            ModelWorkPriority.FOREGROUND: max_queued_foreground,
            ModelWorkPriority.BACKGROUND: max_queued_background,
        }
        self._foreground_timeout_seconds = foreground_timeout_seconds
        self._queues = {
            ModelWorkPriority.FOREGROUND: asyncio.PriorityQueue(),
            ModelWorkPriority.BACKGROUND: asyncio.PriorityQueue(),
        }
        self._sequence = itertools.count()
        self._workers: list[asyncio.Task] = []
        self._closed = False
        self._shutdown_task: asyncio.Task | None = None
        self._in_flight_by_priority = {
            priority.name.lower(): 0 for priority in ModelWorkPriority
        }
        self._submitted = 0
        self._completed = 0
        self._failed = 0
        self._timed_out = 0
        self._abandoned_by_priority = {
            priority.name.lower(): 0 for priority in ModelWorkPriority
        }
        self._cancelled = 0
        self._rejected = 0
        self._wait_seconds_total = 0.0
        self._run_seconds_total = 0.0
        self._queued_by_priority = {
            priority.name.lower(): 0 for priority in ModelWorkPriority
        }
        self._work_by_name: dict[str, dict[str, float | int]] = {}

    async def start(self) -> None:
        if self._workers:
            return
        if self._closed:
            raise RuntimeError("ModelWorkCoordinator is closed")
        self._workers = [
            *[
                asyncio.create_task(
                    self._worker(ModelWorkPriority.FOREGROUND, index),
                    name=f"model-work:foreground:{index}",
                )
                for index in range(self._foreground_concurrency)
            ],
            *[
                asyncio.create_task(
                    self._worker(ModelWorkPriority.BACKGROUND, index),
                    name=f"model-work:background:{index}",
                )
                for index in range(self._background_concurrency)
            ],
        ]

    async def run_blocking(
        self,
        operation: Callable[[], ResultT],
        *,
        priority: ModelWorkPriority,
        name: str,
        work_record: Optional[WorkRecord] = None,
        parent_work_record: Optional[WorkRecord] = None,
        timeout_seconds: float | None = None,
    ) -> ResultT:
        loop = asyncio.get_running_loop()
        return await self.submit(
            lambda: loop.run_in_executor(self._executor, operation),
            priority=priority,
            name=name,
            work_record=work_record,
            parent_work_record=parent_work_record,
            timeout_seconds=timeout_seconds,
        )

    async def submit(
        self,
        operation: Callable[[], Awaitable[ResultT]],
        *,
        priority: ModelWorkPriority,
        name: str,
        work_record: Optional[WorkRecord] = None,
        parent_work_record: Optional[WorkRecord] = None,
        timeout_seconds: float | None = None,
    ) -> ResultT:
        if self._closed:
            raise RuntimeError("ModelWorkCoordinator is closed")
        self._require_work_record("work_record", work_record)
        self._require_work_record("parent_work_record", parent_work_record)
        await self.start()

        loop = asyncio.get_running_loop()
        future = loop.create_future()
        queued_at = perf_counter()
        priority_name = priority.name.lower()
        abandoned = self._abandoned_by_priority[priority_name]
        if abandoned >= self.MAX_ABANDONED_PER_LANE:
            self._rejected += 1
            raise ModelWorkRejected(
                priority=priority,
                name=name,
                limit=self.MAX_ABANDONED_PER_LANE,
                queued=abandoned,
                reason="abandoned_limit",
            )
        queued = self._queued_by_priority[priority_name]
        limit = self._max_queued[priority]
        if queued >= limit:
            self._rejected += 1
            raise ModelWorkRejected(
                priority=priority,
                name=name,
                limit=limit,
                queued=queued,
            )
        self._submitted += 1
        self._queued_by_priority[priority_name] += 1
        metrics = self._work_by_name.setdefault(
            name,
            {
                "submitted": 0,
                "completed": 0,
                "failed": 0,
                "queued": 0,
                "wait_seconds_total": 0.0,
                "run_seconds_total": 0.0,
            },
        )
        metrics["submitted"] += 1
        metrics["queued"] += 1
        task = QueuedModelTask(
            future=future,
            operation=operation,
            queued_at=queued_at,
            name=name,
            work_record=work_record,
            parent_work_record=parent_work_record,
            abandon=future.get_loop().create_future(),
        )
        if work_record is not None:
            work_record.mark_queued()
        await self._queues[priority].put((int(priority), next(self._sequence), task))
        deadline = timeout_seconds
        if deadline is None and priority is ModelWorkPriority.FOREGROUND:
            deadline = self._foreground_timeout_seconds
        if deadline is None:
            return await future
        try:
            return await asyncio.wait_for(asyncio.shield(future), timeout=deadline)
        except asyncio.TimeoutError:
            if not future.done():
                task.cancellation_summary = "Foreground deadline exceeded before completion"
                future.cancel()
                self._timed_out += 1
                # If the operation is already running, free its worker slot.
                # Counted here, not in the worker, so the very next submit
                # already sees it.
                if task.running and not task.abandon.done():
                    self._abandoned_by_priority[priority_name] += 1
                    task.abandon.set_result(None)
            raise
        except asyncio.CancelledError:
            if not future.done():
                task.cancellation_summary = "Caller cancelled before model work completed"
                future.cancel()
            raise

    async def _worker(self, lane: ModelWorkPriority, index: int) -> None:
        queue = self._queues[lane]
        while True:
            priority_value, _, task = await queue.get()
            if task.operation is None:
                queue.task_done()
                return

            priority_name = ModelWorkPriority(priority_value).name.lower()
            self._queued_by_priority[priority_name] -= 1
            metrics = self._work_by_name[task.name]
            metrics["queued"] -= 1
            if task.future.cancelled():
                self._mark_cancelled(task, task.cancellation_summary)
                queue.task_done()
                continue

            self._in_flight_by_priority[priority_name] += 1
            wait_seconds = perf_counter() - task.queued_at
            self._wait_seconds_total += wait_seconds
            metrics["wait_seconds_total"] += wait_seconds
            if task.work_record is not None:
                task.work_record.mark_running()
            started_at = perf_counter()
            task.running = True
            try:
                result = await self._await_operation(task, priority_name)
            except _OperationAbandoned:
                self._failed += 1
                metrics["failed"] += 1
                self._mark_cancelled(task, task.cancellation_summary)
            except BaseException as exc:
                self._failed += 1
                metrics["failed"] += 1
                if isinstance(exc, asyncio.CancelledError):
                    self._mark_cancelled(task, "Model work cancelled during execution")
                elif task.work_record is not None:
                    # Some exceptions (a bare TimeoutError()) have no message,
                    # and a failed record requires one.
                    task.work_record.mark_failed(str(exc).strip() or type(exc).__name__)
                    self._attach_child_summary(task)
                if not task.future.done():
                    task.future.set_exception(exc)
                if (
                    isinstance(exc, asyncio.CancelledError)
                    and asyncio.current_task().cancelling()
                ):
                    # The worker itself was cancelled, not just the operation.
                    raise
            else:
                self._completed += 1
                metrics["completed"] += 1
                if task.work_record is not None:
                    task.work_record.mark_succeeded()
                    self._attach_child_summary(task)
                if not task.future.done():
                    task.future.set_result(result)
            finally:
                run_seconds = perf_counter() - started_at
                self._run_seconds_total += run_seconds
                metrics["run_seconds_total"] += run_seconds
                self._in_flight_by_priority[priority_name] -= 1
                queue.task_done()

    async def _await_operation(self, task: QueuedModelTask, priority_name: str):
        """Await the operation, or stop waiting if the caller's deadline passes."""
        operation = asyncio.ensure_future(task.operation())
        try:
            await asyncio.wait(
                {operation, task.abandon}, return_when=asyncio.FIRST_COMPLETED
            )
        except asyncio.CancelledError:
            operation.cancel()
            raise
        if not operation.done():
            operation.add_done_callback(partial(self._abandoned_finished, priority_name))
            raise _OperationAbandoned
        if task.abandon.done():
            # Finished in the same tick the deadline passed: nothing is left running.
            self._abandoned_by_priority[priority_name] -= 1
        return operation.result()

    def _abandoned_finished(self, priority_name: str, operation: asyncio.Future) -> None:
        self._abandoned_by_priority[priority_name] -= 1
        if not operation.cancelled():
            # Nobody awaits an abandoned operation; consume its outcome.
            error = operation.exception()
            if error is not None:
                logger.debug("Abandoned model work finished with an error: {!r}", error)

    @staticmethod
    def _attach_child_summary(task: QueuedModelTask) -> None:
        if task.work_record is not None and task.parent_work_record is not None:
            task.parent_work_record.add_model_work_summary(task.work_record)

    def _mark_cancelled(self, task: QueuedModelTask, summary: str) -> None:
        self._cancelled += 1
        if task.work_record is not None:
            task.work_record.mark_cancelled(summary)
            self._attach_child_summary(task)

    @staticmethod
    def _require_work_record(name: str, value: Optional[WorkRecord]) -> None:
        if value is not None and not isinstance(value, WorkRecord):
            raise TypeError(f"{name} must be a WorkRecord")

    def snapshot(self) -> dict[str, object]:
        """Return cheap in-memory metrics suitable for future API instrumentation."""
        return {
            "foreground_concurrency": self._foreground_concurrency,
            "background_concurrency": self._background_concurrency,
            "foreground_timeout_seconds": self._foreground_timeout_seconds,
            "max_queued_by_priority": {
                priority.name.lower(): limit
                for priority, limit in self._max_queued.items()
            },
            "queued": sum(queue.qsize() for queue in self._queues.values()),
            "queued_by_priority": dict(self._queued_by_priority),
            "in_flight": sum(self._in_flight_by_priority.values()),
            "in_flight_by_priority": dict(self._in_flight_by_priority),
            "submitted": self._submitted,
            "completed": self._completed,
            "failed": self._failed,
            "timed_out": self._timed_out,
            "abandoned_by_priority": dict(self._abandoned_by_priority),
            "cancelled": self._cancelled,
            "rejected": self._rejected,
            "wait_seconds_total": self._wait_seconds_total,
            "run_seconds_total": self._run_seconds_total,
            "work_by_name": {
                name: dict(metrics) for name, metrics in self._work_by_name.items()
            },
        }

    def snapshot_for_health(self) -> dict[str, object]:
        """Return a bounded public projection of the internal metrics."""

        return sanitize_health_details(self.snapshot())

    async def shutdown(self) -> None:
        if self._shutdown_task is None:
            self._closed = True
            self._shutdown_task = asyncio.create_task(self._finish_shutdown())
        await asyncio.shield(self._shutdown_task)

    async def _finish_shutdown(self) -> None:

        for lane, queue in self._queues.items():
            while not queue.empty():
                priority_value, _, task = queue.get_nowait()
                if task.operation is not None and not task.future.done():
                    task.future.cancel()
                    priority_name = ModelWorkPriority(priority_value).name.lower()
                    self._queued_by_priority[priority_name] -= 1
                    self._work_by_name[task.name]["queued"] -= 1
                    self._mark_cancelled(task, "Coordinator shutdown before execution")
                queue.task_done()

            worker_count = (
                self._foreground_concurrency
                if lane is ModelWorkPriority.FOREGROUND
                else self._background_concurrency
            )
            for _ in range(worker_count):
                future = asyncio.get_running_loop().create_future()
                await queue.put(
                    (
                        99,
                        next(self._sequence),
                        QueuedModelTask(
                            future=future,
                            operation=None,
                            queued_at=perf_counter(),
                            name="shutdown",
                        ),
                    )
                )
        if self._workers:
            _, pending = await asyncio.wait(
                self._workers, timeout=self.SHUTDOWN_TIMEOUT_SECONDS
            )
            if pending:
                running = dict(self._in_flight_by_priority)
                logger.warning(
                    "Model work shutdown timed out with {} workers still running "
                    "(in flight by priority: {})",
                    len(pending),
                    running,
                )
                for worker in pending:
                    worker.cancel()
                await asyncio.wait(pending, timeout=self.SHUTDOWN_TIMEOUT_SECONDS)
        self._workers.clear()
