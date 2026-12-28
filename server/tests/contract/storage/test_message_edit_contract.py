"""Editing an answered message replaces its exchange and forgets the old one."""

from datetime import datetime, timedelta, timezone

import pytest

from common.exceptions import MessageNotReplaceableError
from core.knowledge.db.readers.forget_reader import ForgetReader
from core.knowledge.db.readers.message_reader import MessageReader
from core.knowledge.db.writers.message_lifecycle_writer import MessageLifecycleWriter
from core.knowledge.db.writers.message_writer import MessageWriter

pytestmark = [pytest.mark.storage, pytest.mark.requires_postgres, pytest.mark.no_network]

SCOPE = {"user_name": "ada", "project_id": "project-1"}


async def _seed(client):
    """An answered exchange (10, 11) in chat-1, and an empty chat-2."""

    await client.execute(
        "INSERT INTO public.sessions (session_id, project_id, user_name) "
        "VALUES ('chat-1', 'project-1', 'ada'), ('chat-2', 'project-1', 'ada')"
    )
    for message_id, role, content, user_msg_id in (
        (10, "user", "I live in Boston.", None),
        (11, "assistant", "Noted: you live in Boston.", 10),
    ):
        user = role == "user"
        await client.execute(
            """INSERT INTO public.messages
               (user_name, session_id, project_id, message_id, role, content,
                user_msg_id, timestamp_ms, exchange_state, exchange_outcome,
                exchange_closed_at_ms)
               VALUES ('ada', 'chat-1', 'project-1', %s, %s, %s, %s, %s, %s, %s, %s)""",
            (message_id, role, content, user_msg_id, message_id * 1000,
             "closed" if user else "open", "assistant_final" if user else None,
             message_id * 1000 if user else None),
        )


def _edit(message_id, content, replaces, *, key, session_id="chat-1"):
    return {
        **SCOPE, "session_id": session_id, "id": message_id, "role": "user",
        "content": content, "timestamp": message_id * 1000,
        "metadata": {"request_fingerprint": key},
        "acceptance_key": f"request:{key}", "request_fingerprint": key,
        "replaces_message_id": replaces,
    }


async def _states(client):
    rows = await client.fetch_all(
        "SELECT message_id, lifecycle_state, replaces_message_id FROM public.messages"
        " ORDER BY message_id"
    )
    return {row["message_id"]: (row["lifecycle_state"], row["replaces_message_id"]) for row in rows}


async def test_an_edit_replaces_the_exchange_and_its_memory_is_cleaned_up(real_postgres_client):
    client = real_postgres_client
    await _seed(client)
    writer = MessageLifecycleWriter(client, MessageWriter(client))

    accepted = await writer.create_editable_user_message(
        _edit(12, "I live in Denver.", 10, key="edit-1"), edit_window_seconds=600
    )
    assert accepted.created and accepted.message_id == 12
    assert await _states(client) == {
        10: ("forgotten", None), 11: ("forgotten", None), 12: ("editable", 10),
    }
    record = await client.fetch_one(
        "SELECT origin, request_message_ids, message_ids, values"
        " FROM public.project_forget_records"
    )
    assert record["origin"] == "edit" and record["request_message_ids"] == []
    assert sorted(record["message_ids"]) == [10, 11] and record["values"] == []
    # The semantic job has cleanup to do, as for any forget.
    forgets = ForgetReader(client)
    assert (await forgets.get_forget_cleanup_work(**SCOPE))["pending"] is True

    # The chat shows the replacement, linked to the message it replaced.
    history = await MessageReader(client).get_session_history(
        user_name="ada", session_id="chat-1", limit=10
    )
    assert [(row["message_id"], row["replaces_message_id"]) for row in history] == [(12, 10)]

    # A retry of the same request returns the replacement and changes nothing.
    again = await writer.create_editable_user_message(
        _edit(13, "I live in Denver.", 10, key="edit-1"), edit_window_seconds=600
    )
    assert (again.message_id, again.created) == (12, False)
    assert len(await client.fetch_all("SELECT 1 FROM public.project_forget_records")) == 1

    # The earlier wording is kept: erasure and the forget list skip edits.
    await client.execute("UPDATE public.project_forget_records SET cleanup_completed_at = now()")
    future = datetime.now(timezone.utc) + timedelta(days=365)
    assert await forgets.get_due_forget_records(**SCOPE, cutoff=future) == []
    assert await forgets.list_forget_records(**SCOPE) == []
    old = await client.fetch_one("SELECT content FROM public.messages WHERE message_id = 10")
    assert old["content"] == "I live in Boston."


async def test_only_a_finished_user_turn_of_the_session_can_be_replaced(real_postgres_client):
    client = real_postgres_client
    await _seed(client)
    writer = MessageLifecycleWriter(client, MessageWriter(client))
    await writer.create_editable_user_message(
        _edit(12, "I live in Denver.", 10, key="edit-1"), edit_window_seconds=600
    )

    for message, reason in (
        (_edit(13, "Lisbon", 10, key="edit-2"), "not_found"),  # already replaced
        (_edit(13, "Lisbon", 12, key="edit-3"), "not_finished"),  # still being answered
        (_edit(13, "Lisbon", 11, key="edit-4"), "not_found"),  # not a user message
        (_edit(13, "Lisbon", 99, key="edit-5"), "not_found"),
        (_edit(13, "Lisbon", 12, key="edit-6", session_id="chat-2"), "not_found"),
    ):
        with pytest.raises(MessageNotReplaceableError) as refused:
            await writer.create_editable_user_message(message, edit_window_seconds=600)
        assert refused.value.reason == reason
    # A refused edit saves nothing.
    assert set(await _states(client)) == {10, 11, 12}


async def test_a_later_forget_erases_the_words_an_edit_kept(real_postgres_client):
    client = real_postgres_client
    await _seed(client)
    writer = MessageLifecycleWriter(client, MessageWriter(client))
    await writer.create_editable_user_message(
        _edit(12, "I moved.", 10, key="edit-1"), edit_window_seconds=600
    )

    outcome = await writer.forget_on_request(**SCOPE, values=("Boston",))

    # Nothing current holds the word, but the kept wording does, so the
    # request is recorded and its erasure will reach both old messages.
    assert outcome is not None and outcome.message_ids == ()
    record = await client.fetch_one(
        "SELECT message_ids FROM public.project_forget_records WHERE origin = 'user'"
    )
    assert sorted(record["message_ids"]) == [10, 11]
    assert await writer.forget_on_request(**SCOPE, values=("Boston",)) is None
