from datetime import datetime, timedelta, timezone

import pytest

from core.project.open_loops import MAX_OPEN_PER_PROJECT, OpenLoopStore


async def _seed(client):
    await client.execute(
        "INSERT INTO public.projects (project_id, user_name, name, domain_config) VALUES "
        "('p1', 'ada', 'P1', '{}'::jsonb), ('p3', 'bob', 'P3', '{}'::jsonb)"
    )
    await client.execute(
        "INSERT INTO public.agents (agent_id, user_name, name) VALUES ('agent-1', 'ada', 'R')"
    )
    await client.execute(
        "INSERT INTO public.sessions (session_id, user_name, project_id) VALUES "
        "('chat-1', 'ada', 'p1')"
    )
    await client.execute(
        "INSERT INTO public.messages (user_name, session_id, message_id, project_id, role, "
        "content) VALUES ('ada', 'chat-1', 41, 'p1', 'user', 'Did Sarah reply?')"
    )


def _store(client, project_id="p1", user_name="ada"):
    return OpenLoopStore(client, user_name=user_name, project_id=project_id)


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_loop_fires_in_the_next_chat_once_and_closes(real_postgres_client):
    await _seed(real_postgres_client)
    store = _store(real_postgres_client)
    loop = await store.open(
        kind="follow_up", statement="  Ask whether   Sarah's feedback came. ",
        session_id="chat-1", agent_id="agent-1", source_message_id=41,
        at_next_session=True, mention_terms=["Sarah", "sarah", " "],
    )
    assert loop["statement"] == "Ask whether Sarah's feedback came."
    assert loop["mention_terms"] == ["Sarah", "sarah"]

    assert await store.fire(query="hi", session_id="chat-1") == []
    [fired] = await store.fire(query="hi", session_id="chat-2")
    assert fired["loop_id"] == loop["loop_id"]
    assert await store.fire(query="hi", session_id="chat-2") == []  # once per chat
    assert len(await store.fire(query="any news from Sarah", session_id="chat-2")) == 1

    assert await store.close(str(loop["loop_id"]), outcome="done", note="She replied.")
    assert not await store.close(str(loop["loop_id"]), outcome="done")
    assert await store.fire(query="Sarah", session_id="chat-3") == []


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_loops_need_a_trigger_a_kind_and_room(real_postgres_client):
    await _seed(real_postgres_client)
    store = _store(real_postgres_client)

    for bad, message in (
        ({"kind": "wish"}, "kind must be"),
        ({"statement": " "}, "1 to 500"),
        ({"mention_terms": [], "at_next_session": False}, "needs a way to come back"),
        ({"mention_terms": ["a", "b", "c", "d", "e", "f"]}, "at most 5"),
    ):
        loop = {"kind": "commitment", "statement": "Check it.", "session_id": "chat-1",
                "mention_terms": ["x"]} | bad
        with pytest.raises(ValueError, match=message):
            await store.open(**loop)
    with pytest.raises(ValueError, match="done or dropped"):
        await store.close("00000000-0000-0000-0000-000000000001", outcome="maybe")

    hypothesis = await store.open(
        kind="hypothesis", statement="Maybe antivirus.", session_id="chat-1",
        due_at=datetime.now(timezone.utc) - timedelta(days=1),
    )
    assert hypothesis["expires_at"] > datetime.now(timezone.utc) + timedelta(days=29)

    for index in range(MAX_OPEN_PER_PROJECT - 1):
        await store.open(kind="commitment", statement=f"Task {index}.",
                         session_id="chat-1", at_next_session=True)
    with pytest.raises(ValueError, match="was not opened"):
        await store.open(kind="commitment", statement="One more.",
                         session_id="chat-1", at_next_session=True)
    # Another user's project is out of reach.
    with pytest.raises(ValueError, match="was not opened"):
        await _store(real_postgres_client, "p3").open(
            kind="commitment", statement="Not mine.", session_id="chat-1",
            at_next_session=True,
        )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_forgetting_the_message_a_loop_answered_forgets_the_loop(real_postgres_client):
    from core.knowledge.db.writers.message_lifecycle_writer import (
        MessageLifecycleWriter,
    )

    await _seed(real_postgres_client)
    store = _store(real_postgres_client)
    await store.open(kind="follow_up", statement="Ask about Sarah.", session_id="chat-1",
                     source_message_id=41, at_next_session=True)
    await store.open(kind="follow_up", statement="Unrelated.", session_id="chat-1",
                     at_next_session=True)

    await MessageLifecycleWriter(real_postgres_client, None).forget_messages(
        user_name="ada", project_id="p1", values=(), message_ids=(41,), block_ids=(),
    )

    rows = await real_postgres_client.fetch_all(
        "SELECT statement FROM public.project_open_loops ORDER BY statement"
    )
    assert [row["statement"] for row in rows] == ["Unrelated."]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_the_user_can_list_loops_by_status_and_remove_them(real_postgres_client):
    await _seed(real_postgres_client)
    store = _store(real_postgres_client)
    done = await store.open(kind="commitment", statement="Send the notes.",
                            session_id="chat-1", agent_id="agent-1", at_next_session=True)
    lapsed = await store.open(kind="hypothesis", statement="Maybe antivirus.",
                              session_id="chat-1", mention_terms=["antivirus"])
    waiting = await store.open(kind="follow_up", statement="Ask about Sarah.",
                               session_id="chat-1", source_message_id=41,
                               due_at=datetime.now(timezone.utc) + timedelta(days=2))
    await store.close(str(done["loop_id"]), outcome="done", note="Sent.")
    await real_postgres_client.execute(
        "UPDATE public.project_open_loops SET expires_at = now() - interval '1 day' "
        "WHERE loop_id = %s", (lapsed["loop_id"],)
    )

    open_loops = await store.list_loops()
    assert [loop["statement"] for loop in open_loops] == ["Ask about Sarah.", "Maybe antivirus."]
    assert [loop["expired"] for loop in open_loops] == [False, True]
    assert open_loops[0]["source_message_id"] == 41
    [closed] = await store.list_loops(status="closed")
    assert (closed["status"], closed["close_note"], closed["agent_id"]) == (
        "done", "Sent.", "agent-1"
    )
    assert closed["expired"] is False and closed["closed_at"] is not None
    assert len(await store.list_loops(status="all")) == 3
    assert len(await store.list_loops(status="all", limit=1)) == 1
    # Another user's project shows nothing.
    assert await _store(real_postgres_client, "p3", "bob").list_loops(status="all") == []
    for bad, message in (({"status": "maybe"}, "status must be"), ({"limit": 0}, "limit"),
                         ({"limit": 201}, "limit"), ({"limit": True}, "limit")):
        with pytest.raises(ValueError, match=message):
            await store.list_loops(**bad)

    # Removing works on open and closed loops, once, and only in this project.
    assert not await _store(real_postgres_client, "p3", "bob").delete(str(waiting["loop_id"]))
    assert await store.delete(str(waiting["loop_id"]))
    assert await store.delete(str(done["loop_id"]))
    assert not await store.delete(str(done["loop_id"]))
    assert [loop["statement"] for loop in await store.list_loops(status="all")] == [
        "Maybe antivirus."
    ]
