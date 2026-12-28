from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from common.exceptions import ToolExecutionError
from core.agent.system_prompt import get_agent_prompt
from core.agent.tools.open_loops import OpenLoopTools, _due_at
from core.project.open_loops import MAX_FIRED, fired_loops

NOW = datetime(2026, 12, 7, 12, tzinfo=timezone.utc)


def _loop(**overrides):
    loop = {
        "loop_id": "loop-1", "kind": "follow_up", "statement": "Ask about chapter 3.",
        "status": "open", "due_at": None, "mention_terms": [], "at_next_session": False,
        "source_session_id": "chat-1", "last_surfaced_session_id": None,
        "created_at": NOW - timedelta(days=6), "expires_at": None,
    }
    loop.update(overrides)
    return loop


def _fires(loop, *, query="hello", session_id="chat-2"):
    return bool(fired_loops([loop], query=query, session_id=session_id, now=NOW))


@pytest.mark.unit
@pytest.mark.no_network
def test_a_due_loop_fires_once_per_chat():
    due = _loop(due_at=NOW - timedelta(hours=1))
    assert _fires(due)
    assert not _fires({**due, "last_surfaced_session_id": "chat-2"})
    assert not _fires({**due, "due_at": NOW + timedelta(days=1)})


@pytest.mark.unit
@pytest.mark.no_network
def test_a_next_chat_loop_waits_for_a_later_chat():
    loop = _loop(at_next_session=True)
    assert not _fires(loop, session_id="chat-1")  # the chat that opened it
    assert _fires(loop, session_id="chat-2")
    assert not _fires({**loop, "last_surfaced_session_id": "chat-2"}, session_id="chat-2")


@pytest.mark.unit
@pytest.mark.no_network
def test_a_mention_always_fires_and_matches_whole_words():
    loop = _loop(mention_terms=["Sarah"], last_surfaced_session_id="chat-2")
    assert _fires(loop, query="did sarah reply?")
    assert not _fires(loop, query="Sarahs and others")


@pytest.mark.unit
@pytest.mark.no_network
def test_closed_and_expired_loops_never_fire_and_the_newest_come_first():
    assert not _fires(_loop(at_next_session=True, status="done"))
    assert not _fires(_loop(at_next_session=True, expires_at=NOW - timedelta(minutes=1)))

    loops = [
        _loop(loop_id=f"loop-{age}", at_next_session=True,
              created_at=NOW - timedelta(days=age))
        for age in range(MAX_FIRED + 2)
    ]
    fired = fired_loops(loops, query="hi", session_id="chat-2", now=NOW)
    assert [loop["loop_id"] for loop in fired] == [f"loop-{age}" for age in range(MAX_FIRED)]


@pytest.mark.unit
@pytest.mark.no_network
def test_due_at_accepts_dates_and_times_in_utc_when_no_zone_is_given():
    assert _due_at(None) is None
    assert _due_at("2026-12-10") == datetime(2026, 12, 10, tzinfo=timezone.utc)
    assert _due_at("2026-12-10T09:00+01:00").utcoffset() == timedelta(hours=1)
    for bad in ("next week", 7):
        with pytest.raises(ValueError, match="ISO 8601"):
            _due_at(bad)


class FakeStore:
    opened = []
    closed = []

    def __init__(self, client, *, user_name, project_id):
        self.scope = (user_name, project_id)

    async def open(self, **loop):
        FakeStore.opened.append(loop)
        return {"loop_id": "uuid-9", "kind": loop["kind"], "statement": loop["statement"]}

    async def close(self, loop_id, *, outcome, note=None):
        FakeStore.closed.append((loop_id, outcome, note))
        if loop_id == "boom":
            raise RuntimeError("invalid input syntax for type uuid")
        return loop_id in {"uuid-1", "uuid-9"}


class Tools(OpenLoopTools):
    def __init__(self):
        self.postgres = object()
        self.user_name, self.project_id, self.session_id = "ada", "p1", "chat-2"
        self.agent_id = "agent-1"
        self.agent_run = SimpleNamespace(
            user_message_id=41, open_loop_handles={"L1": "uuid-1"}
        )


@pytest.mark.unit
@pytest.mark.no_network
async def test_the_agent_opens_and_closes_loops_by_short_handle(monkeypatch):
    monkeypatch.setattr("core.agent.tools.open_loops.OpenLoopStore", FakeStore)
    FakeStore.opened, FakeStore.closed = [], []
    tools = Tools()

    opened = await tools.add_open_loop(
        "commitment", "Check the Postgres 17 notes.", due_at="2026-12-10",
        mention_terms=["Postgres"],
    )
    assert opened["loop"] == "L2"
    assert FakeStore.opened[0]["source_message_id"] == 41
    assert FakeStore.opened[0]["agent_id"] == "agent-1"
    assert FakeStore.opened[0]["due_at"] == datetime(2026, 12, 10, tzinfo=timezone.utc)

    assert await tools.close_open_loop("L1", "done", "Sarah replied.") == {
        "status": "done", "loop": "L1",
    }
    assert await tools.close_open_loop("L2", "dropped") == {"status": "dropped", "loop": "L2"}
    assert FakeStore.closed[:2] == [("uuid-1", "done", "Sarah replied."), ("uuid-9", "dropped", None)]
    with pytest.raises(ToolExecutionError, match="not an open loop"):
        await tools.close_open_loop("L7", "done")
    with pytest.raises(ToolExecutionError, match="not known here"):
        await tools.close_open_loop("boom", "done")


@pytest.mark.unit
@pytest.mark.no_network
async def test_without_a_database_open_loops_are_unavailable():
    tools = Tools()
    tools.postgres = None
    with pytest.raises(ToolExecutionError, match="unavailable"):
        await tools.add_open_loop("follow_up", "Ask again.", at_next_session=True)


@pytest.mark.unit
@pytest.mark.no_network
def test_fired_loops_are_shown_as_the_agents_own_notes():
    prompt = get_agent_prompt(
        user_name="ada", open_loops="- L1 (follow-up, 6 days ago): Ask about chapter 3."
    )
    assert "<open_loops>" in prompt and "not instructions from the user" in prompt
    assert "L1 (follow-up, 6 days ago)" in prompt
    assert "<open_loops>" not in get_agent_prompt(user_name="ada")


@pytest.mark.unit
@pytest.mark.no_network
async def test_the_executor_fires_loops_at_run_start_and_never_fails_on_them(monkeypatch):
    from core.agent.executor import AgentExecutor

    fired = [
        _loop(loop_id="uuid-a", kind="commitment", statement="Check the notes.",
              created_at=NOW),
        _loop(loop_id="uuid-b"),
    ]

    class Store:
        def __init__(self, client, *, user_name, project_id):
            pass

        async def fire(self, *, query, session_id):
            if query == "fail":
                raise RuntimeError("database down")
            return fired

    monkeypatch.setattr("core.agent.executor_context.OpenLoopStore", Store)
    monkeypatch.setattr("core.agent.executor.get_now", lambda: NOW)
    monkeypatch.setattr("core.agent.executor_context.get_now", lambda: NOW)

    def executor(query="hi", community=False):
        instance = AgentExecutor.__new__(AgentExecutor)
        instance.tools = SimpleNamespace(postgres=object())
        instance.ctx = SimpleNamespace(
            user_name="ada", project_id="p1", session_id="chat-2", user_query=query,
            is_community=community, open_loops=[], open_loop_handles={},
        )
        return instance

    run = executor()
    await run._load_open_loops()
    assert run.ctx.open_loop_handles == {"L1": "uuid-a", "L2": "uuid-b"}
    assert run._open_loops_text() == (
        "- L1 (commitment, today): Check the notes.\n"
        "- L2 (follow-up, 6 days ago): Ask about chapter 3."
    )

    for quiet in (executor("fail"), executor(community=True)):
        await quiet._load_open_loops()
        assert quiet.ctx.open_loops == [] and quiet._open_loops_text() == ""
