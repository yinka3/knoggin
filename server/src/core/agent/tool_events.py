"""Events a tool sends while it is still running, such as command output."""

from __future__ import annotations

import asyncio
from contextvars import ContextVar, Token
from typing import Any, AsyncIterator, Awaitable, Callable
from uuid import uuid4


class _Sink:
    """Where one tool call's events go. Mutable and shared by every context
    copied from the call, so closing it also silences work the call handed
    to the background."""

    __slots__ = ("queue", "call_id", "tool", "open")

    def __init__(self, queue: asyncio.Queue, call_id: str, tool: str) -> None:
        self.queue, self.call_id, self.tool, self.open = queue, call_id, tool, True


_sink: ContextVar[_Sink | None] = ContextVar("tool_event_sink", default=None)

RESULTS = "__tool_results__"


def emit_tool_event(event: str, data: dict[str, Any]) -> None:
    """Send an event to the run from inside a running tool. Outside a run,
    for example in a unit test calling the tool directly, it does nothing."""

    sink = _sink.get()
    if sink is None or not sink.open:
        return  # outside a run, or the work moved to the background
    sink.queue.put_nowait(
        {"event": event, "data": {**data, "call_id": sink.call_id, "tool": sink.tool}}
    )


async def stream_tool_calls(
    calls: list[tuple[str, str, Callable[[], Awaitable[Any]]]],
) -> AsyncIterator[dict]:
    """Run (call_id, tool, invoke) calls together, yielding their events as
    they arrive, then one ``RESULTS`` item holding each call's result or
    exception in order. Cancelling the stream cancels the calls."""

    queue: asyncio.Queue = asyncio.Queue()

    async def run(call_id: str, tool: str, invoke):
        _sink.set(_Sink(queue, call_id, tool))
        try:
            return await invoke()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # returned so one call's failure does not stop the rest
            return exc

    tasks = [asyncio.create_task(run(*call)) for call in calls]
    waiter: asyncio.Future | None = None
    try:
        while True:
            waiter = asyncio.ensure_future(queue.get())
            done, _ = await asyncio.wait(
                [waiter, *tasks], return_when=asyncio.FIRST_COMPLETED
            )
            if waiter in done:
                yield waiter.result()
                continue
            if not waiter.cancel() and not waiter.cancelled():
                # It finished just after wait() returned; keep that event.
                yield waiter.result()
            if all(task.done() for task in tasks):
                break
        while not queue.empty():
            yield queue.get_nowait()
        yield {"event": RESULTS, "data": [task.result() for task in tasks]}
    finally:
        # The queue waiter too: a stream cancelled mid-wait would otherwise
        # leave it pending ("Task was destroyed but it is pending").
        pending = [*tasks, *([waiter] if waiter is not None else [])]
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)


class DecisionBroker:
    """Questions a run's tools are waiting on, answered by the user through
    the API. One per run; closing it gives every waiting tool its default."""

    def __init__(self) -> None:
        self._pending: dict[str, tuple[asyncio.Future, tuple[str, ...]]] = {}

    async def ask(
        self, question: str, options: tuple[str, ...], *, timeout_seconds: float, default: str,
    ) -> str:
        if default not in options:
            raise ValueError("default must be one of the options")
        decision_id = str(uuid4())
        future = asyncio.get_running_loop().create_future()
        self._pending[decision_id] = (future, options)
        emit_tool_event("decision_required", {
            "decision_id": decision_id, "question": question, "options": list(options),
            "default": default, "timeout_seconds": timeout_seconds,
        })
        try:
            return await asyncio.wait_for(asyncio.shield(future), timeout_seconds)
        except TimeoutError:
            return default
        finally:
            self._pending.pop(decision_id, None)
            if future.done() and not future.cancelled():
                choice = future.result()
                emit_tool_event("decision_resolved", {"decision_id": decision_id, "choice": choice})

    def answer(self, decision_id: str, choice: str) -> bool:
        """Deliver the user's choice; False when nothing is waiting under that
        id. Raises ValueError for a choice that was not offered."""
        entry = self._pending.get(decision_id)
        if entry is None or entry[0].done():
            return False
        future, options = entry
        if choice not in options:
            raise ValueError(f"choice must be one of {', '.join(options)}")
        future.set_result(choice)
        return True

    def close(self) -> None:
        for future, _ in self._pending.values():
            if not future.done():
                future.cancel()


_broker: ContextVar[DecisionBroker | None] = ContextVar("decision_broker", default=None)


def bind_decision_broker(broker: DecisionBroker) -> Token:
    return _broker.set(broker)


def unbind_decision_broker(token: Token) -> None:
    try:
        _broker.reset(token)
    except ValueError:
        pass  # closed from another task; that task's context never had it


async def ask_user(
    question: str, options: tuple[str, ...], *, timeout_seconds: float, default: str,
) -> str:
    """Ask the user from inside a running tool and wait for the choice. With
    no one to ask (no live run) or no answer in time, returns ``default``."""

    broker = _broker.get()
    if broker is None:
        return default
    try:
        return await broker.ask(question, options, timeout_seconds=timeout_seconds, default=default)
    except asyncio.CancelledError:
        if asyncio.current_task().cancelling():
            raise
        return default  # the run ended; the broker was closed


# The chat a running tool belongs to, for handing its work to the background.
# (registry, project_id, session_id, may_hand_off) where may_hand_off says
# whether a stopped run should keep the work: not when the user pressed stop.
_handoff: ContextVar[tuple | None] = ContextVar("tool_handoff", default=None)


def bind_handoffs(registry, *, project_id: str, session_id: str, may_hand_off) -> Token:
    return _handoff.set((registry, project_id, session_id, may_hand_off))


def unbind_handoffs(token: Token) -> None:
    try:
        _handoff.reset(token)
    except ValueError:
        pass


def hand_off(work: asyncio.Task, *, tool: str, label: str, describe=str) -> dict:
    """Move running work to the background now, for example when the user
    chose to. Raises RuntimeError when there is no chat to hand it to, or the
    chat is at its limit; the caller decides what happens to the work."""

    context = _handoff.get()
    if context is None:
        raise RuntimeError("No chat to continue this in the background")
    registry, project_id, session_id, _ = context
    try:
        return registry.adopt(
            work, project_id=project_id, session_id=session_id, tool=tool,
            label=label, describe=describe,
        )
    except Exception as exc:
        raise RuntimeError(str(exc)) from exc


class HandedOff(asyncio.CancelledError):
    """The run stopped but the tool's work moved to the background. A
    CancelledError, so the run still unwinds; callers that keep records (the
    tool audit) can tell it from work that was stopped."""


async def finish_or_hand_off(work, *, tool: str, label: str, describe=str):
    """Await long tool work. If the run stops before it finishes because
    nobody was watching, the work keeps going in the background and reports
    to the chat when done. A stop the user asked for, a shutdown, or a chat
    already at its limit stops the work too."""

    task = asyncio.ensure_future(work)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        context = _handoff.get()
        if not task.done() and context is not None and context[3]():
            try:
                hand_off(task, tool=tool, label=label, describe=describe)
            except RuntimeError:
                pass
            else:
                # Nobody reads the finished run's events; its report says
                # how the work ended.
                sink = _sink.get()
                if sink is not None:
                    sink.open = False
                raise HandedOff from None
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise
