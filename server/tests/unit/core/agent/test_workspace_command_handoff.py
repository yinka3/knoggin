import asyncio
from types import SimpleNamespace

import pytest

from common.schema.settings import RootConfig
from core.agent.tool_events import HandedOff, bind_handoffs, unbind_handoffs
from core.agent.tools.commands import WorkspaceCommandTools, describe_command_result
from core.session.tool_handoffs import ToolHandoffs


class FakeSandbox:
    def __init__(self):
        self.release = asyncio.Event()
        self.cancelled = False

    async def run_command(self, project_id, workspace, command, *, cwd, timeout_seconds, on_event,
                          visible_paths=None):
        self.visible_paths = visible_paths
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        return {
            "stdout": "collected 12 items\n12 passed", "stderr": "", "exit_code": 0,
            "timed_out": False, "killed": False, "output_truncated": False,
        }


class Tools(WorkspaceCommandTools):
    def __init__(self, sandbox):
        self.sandbox = sandbox
        self.project_id = "p1"


class Chat:
    def __init__(self):
        self.reports = []

    async def queue_report(self, text, *, origin, metadata):
        self.reports.append(text)
        return {"queued": True}


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize("may_hand_off", [True, False])
async def test_a_command_outlives_an_unwatched_run_but_not_a_user_stop(may_hand_off):
    chat = Chat()

    async def get_or_resume_session(_session_id):
        return chat

    handoffs = ToolHandoffs(
        SimpleNamespace(user_name="ada", get_or_resume_session=get_or_resume_session),
        SimpleNamespace(config=RootConfig()),
    )
    sandbox = FakeSandbox()
    token = bind_handoffs(
        handoffs, project_id="p1", session_id="s1", may_hand_off=lambda: may_hand_off,
    )
    try:
        seen = []

        async def run_and_record():
            # Inside the task, as the tool audit sees it.
            try:
                await Tools(sandbox).run_workspace_command("api", "pytest  -q")
            except asyncio.CancelledError as exc:
                seen.append(exc)
                raise

        call = asyncio.create_task(run_and_record())
    finally:
        unbind_handoffs(token)
    await asyncio.sleep(0)

    call.cancel()  # the run stopped
    await asyncio.gather(call, return_exceptions=True)
    assert isinstance(seen[0], HandedOff) is may_hand_off

    if may_hand_off:
        assert not sandbox.cancelled
        [item] = handoffs.list(session_id="s1")
        assert item["state"] == "running" and item["label"] == "pytest -q"
        sandbox.release.set()
        await asyncio.gather(*list(handoffs._tasks.values()), return_exceptions=True)
        [report] = chat.reports
        assert "Exit code: 0" in report and "12 passed" in report
    else:
        assert sandbox.cancelled
        assert handoffs.list(session_id="s1") == []


@pytest.mark.unit
@pytest.mark.no_network
async def test_an_uninterrupted_command_returns_its_full_result():
    sandbox = FakeSandbox()
    sandbox.release.set()

    result = await Tools(sandbox).run_workspace_command("api", "pytest  -q", cwd="tests")

    assert result["stdout"] == "collected 12 items\n12 passed"
    source = result["source_context"]
    assert source["source_kind"] == "command_output"
    assert source["locator"] == {"kind": "command_output"}
    assert source["metadata"] == {
        "command": "pytest -q", "network": False, "exit_code": 0,
        "workspace": "api", "cwd": "tests",
    }
    # The excerpt is the bounded report; the hash covers all the output.
    assert source["excerpt"] == describe_command_result(result)
    assert len(source["content_hash"]) == 64


@pytest.mark.unit
@pytest.mark.no_network
def test_a_result_without_an_exit_code_is_not_a_source():
    from core.agent.tools.commands import _with_output_source

    result = {"stdout": "", "error_kind": "unavailable"}

    assert _with_output_source(result, command="make", network=False) is result


@pytest.mark.unit
def test_the_report_keeps_how_it_ended_and_the_end_of_the_output():
    text = describe_command_result({
        "stdout": "x" * 5_000 + "TAIL", "stderr": "boom", "exit_code": 137,
        "timed_out": False, "killed": True, "kill_reason": "Exceeded the memory limit.",
        "output_truncated": False,
    })

    assert "Exit code: 137" in text and "Exceeded the memory limit." in text
    assert text.count("x") <= 2_000 and "TAIL" in text and "boom" in text



@pytest.mark.unit
@pytest.mark.no_network
async def test_handed_off_work_no_longer_writes_to_the_finished_run():
    from core.agent import tool_events

    chat = Chat()

    async def get_or_resume_session(_session_id):
        return chat

    handoffs = ToolHandoffs(
        SimpleNamespace(user_name="ada", get_or_resume_session=get_or_resume_session),
        SimpleNamespace(config=RootConfig()),
    )
    queue: asyncio.Queue = asyncio.Queue()
    release = asyncio.Event()

    async def work():
        tool_events.emit_tool_event("command_output", {"text": "before"})
        await release.wait()
        tool_events.emit_tool_event("command_output", {"text": "after the handoff"})
        return "done"

    async def tool_call():
        # As stream_tool_calls sets it up for one call.
        tool_events._sink.set(tool_events._Sink(queue, "c1", "run_workspace_command"))
        await tool_events.finish_or_hand_off(work(), tool="run_workspace_command", label="make")

    token = bind_handoffs(handoffs, project_id="p1", session_id="s1", may_hand_off=lambda: True)
    try:
        call = asyncio.create_task(tool_call())
    finally:
        unbind_handoffs(token)
    await asyncio.sleep(0)
    call.cancel()  # the run stops; the work moves to the background
    await asyncio.gather(call, return_exceptions=True)
    release.set()
    await asyncio.gather(*list(handoffs._tasks.values()), return_exceptions=True)

    texts = [queue.get_nowait()["data"]["text"] for _ in range(queue.qsize())]
    assert texts == ["before"]
    assert chat.reports  # the chat still hears how it ended
