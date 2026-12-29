"""A chat's change to a user note waits as a review, and forgetting clears it."""

from uuid import uuid4

import pytest

from core.knowledge.context.updater import NoteProposal
from core.knowledge.db.writers.message_lifecycle_writer import MessageLifecycleWriter
from core.knowledge.db.writers.message_writer import MessageWriter
from core.knowledge.store import KnowledgeStore

pytestmark = [pytest.mark.storage, pytest.mark.requires_postgres, pytest.mark.no_network]

SCOPE = {"user_name": "ada", "project_id": "p1"}


async def _seed(client):
    await client.execute(
        "INSERT INTO public.projects (project_id, user_name, name, domain_config) "
        "VALUES ('p1', 'ada', 'P1', '{}'::jsonb)"
    )
    await client.execute(
        "INSERT INTO public.sessions (session_id, project_id, user_name) VALUES ('chat-1', 'p1', 'ada')"
    )
    for message_id, content in ((10, "I water the garden in the evening now."),
                                (11, "Priya says hi.")):
        await client.execute(
            """INSERT INTO public.messages
               (user_name, session_id, project_id, message_id, role, content, timestamp_ms,
                exchange_state, exchange_outcome, exchange_closed_at_ms)
               VALUES ('ada', 'chat-1', 'p1', %s, 'user', %s, %s, 'closed', 'assistant_final', %s)""",
            (message_id, content, message_id * 1000, message_id * 1000),
        )


def _proposal(block_id, markdown, message_id=10, current="I water the garden every morning."):
    return NoteProposal(
        block_id=block_id, section_key="current_state", markdown=markdown,
        current_markdown=current, current_hash="a" * 64,
        messages=((message_id, "chat-1"),),
    )


async def _reviews(client):
    rows = await client.fetch_all(
        "SELECT review_id, status, proposed_plan ->> 'markdown' AS markdown"
        " FROM public.maintenance_reviews WHERE kind = 'context_note_change' ORDER BY created_at"
    )
    return [(row["status"], row["markdown"]) for row in rows]


async def test_a_newer_proposal_replaces_an_open_one_and_a_retry_adds_nothing(real_postgres_client):
    client = real_postgres_client
    await _seed(client)
    store = KnowledgeStore(client, object())
    note = uuid4()

    first = await store.open_context_note_proposal(
        **SCOPE, proposal=_proposal(note, "I water in the evening.")
    )
    again = await store.open_context_note_proposal(
        **SCOPE, proposal=_proposal(note, "I water in the evening.")
    )
    assert again.review_id == first.review_id
    assert first.expected_state["current_markdown"] == "I water the garden every morning."
    assert [(ref.kind, ref.identifier) for ref in first.evidence_refs] == [
        ("context_block", str(note)), ("message", "10"),
    ]

    await store.open_context_note_proposal(**SCOPE, proposal=_proposal(note, None))
    assert await _reviews(client) == [("stale", "I water in the evening."), ("open", None)]


@pytest.mark.parametrize("forget", [
    {"values": ("evening",)},       # words in the proposed note
    {"values": ("every morning",)},  # words in the note it would change
    {"message_ids": (10,)},          # the chat behind it
])
async def test_forgetting_removes_a_proposal_that_holds_forgotten_words(real_postgres_client, forget):
    client = real_postgres_client
    await _seed(client)
    store = KnowledgeStore(client, object())
    await store.open_context_note_proposal(
        **SCOPE, proposal=_proposal(uuid4(), "I water in the evening.")
    )
    other = await store.open_context_note_proposal(
        **SCOPE, proposal=_proposal(uuid4(), "Priya visits on Sundays.", message_id=11,
                           current="Priya is my neighbor.")
    )
    # A forget that also matches nothing else still clears the proposal.
    if "message_ids" in forget:
        await MessageLifecycleWriter(client, MessageWriter(client)).forget_messages(
            **SCOPE, values=(), message_ids=forget["message_ids"], block_ids=(),
        )
    else:
        await MessageLifecycleWriter(client, MessageWriter(client)).forget_on_request(
            **SCOPE, values=forget["values"],
        )

    rows = await client.fetch_all("SELECT review_id FROM public.maintenance_reviews")
    assert [row["review_id"] for row in rows] == [other.review_id]
