from datetime import datetime, timezone

import pytest

from core.agent.run_capture import RunCapture

pytestmark = [pytest.mark.storage, pytest.mark.requires_postgres, pytest.mark.no_network]


async def _sessions(client):
    await client.execute(
        "INSERT INTO public.sessions (session_id, project_id, user_name) "
        "VALUES ('chat-1', 'project-1', 'ada'), ('chat-2', 'project-2', 'ada')"
    )


def _capture(client, run_id="run-1", **overrides):
    values = dict(
        run_id=run_id, user_name="ada", project_id="project-1", session_id="chat-1",
        readable_project_ids=["project-2"], max_bytes=1_000_000, max_runs_per_project=10,
    )
    values.update(overrides)
    return RunCapture(client, **values)


async def _events(client, run_id="run-1"):
    return await client.fetch_all(
        "SELECT kind, payload FROM public.agent_run_capture_events "
        "WHERE run_id = %s ORDER BY sequence", (run_id,),
    )


async def test_a_run_is_recorded_with_its_inputs_tool_results_and_outcome(real_postgres_client):
    client = real_postgres_client
    await _sessions(client)
    capture = _capture(client)

    await capture.start({"question": "What changed?", "at": datetime(2026, 12, 23, tzinfo=timezone.utc)})
    capture.briefing("brief", "context", "documents")
    capture.briefing("brief", "context", "documents")  # unchanged: not recorded again
    capture.record("step", {"phase": "PLAN", "tools": ["search_knowledge_messages"]})
    result = {"data": [{"message_id": 1, "message": "Profile changed"}]}
    capture.record("tool_result", {
        "call_id": "c1", "tool": "search_knowledge_messages", "args": {"query": "profile"},
        "result": result, "admitted": True,
    })
    result["data"].append({"message_id": 2})  # later changes are not kept
    await capture.finish("answered", {"final_content": "It changed."})

    row = await client.fetch_one("SELECT * FROM public.agent_run_captures WHERE run_id = 'run-1'")
    assert row["status"] == "answered"
    assert row["readable_project_ids"] == ["project-1", "project-2"]
    assert row["inputs"]["question"] == "What changed?"
    assert row["inputs"]["at"].startswith("2026-12-23")
    assert row["outcome"] == {"final_content": "It changed."}
    assert row["finished_at"] is not None and row["truncated"] is False
    events = await _events(client)
    assert [event["kind"] for event in events] == ["briefing", "step", "tool_result"]
    assert events[2]["payload"]["result"] == {
        "data": [{"message_id": 1, "message": "Profile changed"}]
    }


async def test_a_result_past_the_size_limit_keeps_the_call_without_its_body(real_postgres_client):
    client = real_postgres_client
    await _sessions(client)
    capture = _capture(client, max_bytes=400)
    await capture.start({"question": "q"})

    capture.record("tool_result", {
        "call_id": "c1", "tool": "read_file", "args": {"path": "a.py"},
        "result": {"content": "x" * 2_000}, "admitted": True,
    })
    await capture.finish("answered", {})

    [event] = await _events(client)
    assert event["payload"]["call_id"] == "c1"
    assert event["payload"]["args"] == {"path": "a.py"}
    assert event["payload"]["result"]["omitted_bytes"] > 2_000
    row = await client.fetch_one("SELECT truncated FROM public.agent_run_captures")
    assert row["truncated"] is True


async def test_only_the_newest_runs_of_a_project_are_kept(real_postgres_client):
    client = real_postgres_client
    await _sessions(client)
    for run_id in ("run-1", "run-2", "run-3"):
        await _capture(client, run_id, max_runs_per_project=2).start({"question": run_id})
    await _capture(client, "other", project_id="project-2", session_id="chat-2",
                   readable_project_ids=[], max_runs_per_project=2).start({"question": "q"})

    rows = await client.fetch_all(
        "SELECT run_id FROM public.agent_run_captures ORDER BY run_id"
    )
    assert [row["run_id"] for row in rows] == ["other", "run-2", "run-3"]


async def test_a_capture_erased_while_its_run_ran_is_not_written_back(real_postgres_client):
    client = real_postgres_client
    await _sessions(client)
    capture = _capture(client)
    await capture.start({"question": "q"})
    capture.record("step", {"phase": "PLAN"})
    await client.execute("DELETE FROM public.agent_run_captures WHERE run_id = 'run-1'")

    await capture.finish("answered", {})

    assert await client.fetch_one("SELECT 1 FROM public.agent_run_captures") is None
    assert await _events(client) == []


async def test_a_capture_that_cannot_be_started_records_nothing(real_postgres_client):
    client = real_postgres_client  # no session row: the insert fails
    capture = _capture(client)

    await capture.start({"question": "q"})
    capture.record("step", {"phase": "PLAN"})
    await capture.finish("answered", {})

    assert capture.started is False
    assert await client.fetch_one("SELECT 1 FROM public.agent_run_captures") is None
