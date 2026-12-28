import pytest

from core.agent.brain_outcomes import (
    BrainOutcome,
    Rewording,
    ToolUse,
    VocabularyResult,
    tool_key,
    vocabulary_key,
)
from core.agent.brain_store import BrainStore

_DB = vocabulary_key("db", "postgres")


async def _seed(client):
    await client.execute(
        "INSERT INTO public.agents (agent_id, user_name, name) VALUES "
        "('agent-1', 'ada', 'Researcher'), ('agent-2', 'bob', 'Helper')"
    )


async def _item(client, key):
    return await client.fetch_one(
        "SELECT status, strength, uses, successes, failures, learned_in, "
        "last_confirmed_at IS NOT NULL AS confirmed "
        "FROM public.brain_items WHERE item_key = %s",
        (key,),
    )


def _store(client, user_name="ada", agent_id="agent-1"):
    return BrainStore(client, user_name=user_name, agent_id=agent_id)


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_tool_counts_accumulate_and_become_active_after_three_calls(
    real_postgres_client,
):
    await _seed(real_postgres_client)
    store = _store(real_postgres_client)
    use = ToolUse("past_conversations", "search_episodes", 2, 1)

    await store.record(BrainOutcome(tool_uses=[use]), project_id="knoggin")
    first = await _item(real_postgres_client, tool_key(use.question_type, use.tool))
    await store.record(BrainOutcome(tool_uses=[use]), project_id="thesis")
    second = await _item(real_postgres_client, tool_key(use.question_type, use.tool))

    assert (first["status"], first["uses"], first["successes"]) == ("candidate", 2, 1)
    assert first["strength"] == pytest.approx(0.5)  # (1 + 1) / (2 + 2)
    assert (second["status"], second["uses"], second["successes"]) == ("active", 4, 2)
    assert sorted(second["learned_in"]) == ["knoggin", "thesis"]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_rewording_becomes_active_vocabulary_and_failures_retire_it(
    real_postgres_client,
):
    await _seed(real_postgres_client)
    store = _store(real_postgres_client)
    seen = BrainOutcome(rewordings=[Rewording("db", "postgres")])

    await store.record(seen, project_id="knoggin")
    assert (await _item(real_postgres_client, _DB))["status"] == "candidate"
    assert await store.active_vocabulary() == ()

    await store.record(seen, project_id="knoggin")
    item = await _item(real_postgres_client, _DB)
    assert (item["status"], item["successes"], item["confirmed"]) == ("active", 2, True)
    assert await store.active_vocabulary() == ({
        "item_key": _DB, "user_term": "db", "canonical_term": "postgres",
        "learned_in": ["knoggin"], "strength": pytest.approx(2 / 3),
    },)

    missed = BrainOutcome(vocabulary_results=[VocabularyResult(_DB, cited=False)] * 3)
    await store.record(missed, project_id="knoggin")
    await store.record(missed, project_id="knoggin")
    item = await _item(real_postgres_client, _DB)
    assert (item["uses"], item["failures"], item["status"]) == (6, 6, "retired")
    assert await store.active_vocabulary() == ()


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_items_belong_to_one_agent_of_its_own_user(real_postgres_client):
    await _seed(real_postgres_client)
    outcome = BrainOutcome(tool_uses=[ToolUse("web", "search_web", 1, 1)])

    # bob does not own agent-1: nothing is written for him.
    await _store(real_postgres_client, user_name="bob").record(outcome, project_id="p")
    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.brain_items"
    ) == {"count": 0}
    await _store(real_postgres_client).record(BrainOutcome(), project_id="p")

    await _store(real_postgres_client).record(outcome, project_id="p")
    await real_postgres_client.execute("DELETE FROM public.agents WHERE agent_id = 'agent-1'")
    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.brain_items"
    ) == {"count": 0}


async def _seed_conversation(client):
    await client.execute(
        "INSERT INTO public.projects (project_id, user_name, name, domain_config) VALUES "
        "('p1', 'ada', 'P1', '{}'::jsonb), ('p2', 'ada', 'P2', '{}'::jsonb)"
    )
    await client.execute(
        "INSERT INTO public.sessions (session_id, user_name, project_id) VALUES "
        "('s1', 'ada', 'p1'), ('s2', 'ada', 'p2')"
    )
    await client.execute(
        "INSERT INTO public.messages (user_name, session_id, message_id, project_id, role, "
        "content, user_msg_id) VALUES "
        "('ada', 's1', 101, 'p1', 'user', 'the DB', NULL), "
        "('ada', 's1', 102, 'p1', 'assistant', 'Answer', 101), "
        "('ada', 's1', 103, 'p1', 'user', 'Postgres backup', NULL), "
        "('ada', 's2', 201, 'p2', 'user', 'the DB again', NULL)"
    )


async def _supports(client):
    rows = await client.fetch_all(
        "SELECT ref_id FROM public.brain_item_supports ORDER BY ref_id"
    )
    return [row["ref_id"] for row in rows]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_forgetting_the_messages_an_item_was_learned_from_forgets_it(
    real_postgres_client,
):
    from core.knowledge.db.writers.message_lifecycle_writer import (
        MessageLifecycleWriter,
    )

    client = real_postgres_client
    await _seed(client)
    await _seed_conversation(client)
    store = _store(client)
    seen = BrainOutcome(rewordings=[Rewording("db", "postgres")])
    await store.record(seen, project_id="p1", support_message_id=101)
    await store.record(seen, project_id="p1", support_message_id=103)
    # A search the learned meaning helped confirms it, and cites that run too.
    await store.record(
        BrainOutcome(vocabulary_results=[VocabularyResult(_DB, cited=True)]),
        project_id="p1", support_message_id=103,
    )
    assert await _supports(client) == ["101", "103"]
    assert (await _item(client, _DB))["status"] == "active"

    writer = MessageLifecycleWriter(client, None)
    await writer.forget_messages(
        user_name="ada", project_id="p1", values=(), message_ids=(101,), block_ids=(),
    )
    # Still supported by another message, but its evidence changed.
    assert await _supports(client) == ["103"]
    assert (await _item(client, _DB))["status"] == "suspended"
    assert await store.active_vocabulary() == ()

    await writer.forget_messages(
        user_name="ada", project_id="p1", values=(), message_ids=(103,), block_ids=(),
    )
    assert await _item(client, _DB) is None


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_an_edited_message_suspends_what_it_taught(real_postgres_client):
    from core.agent.brain_store import mark_messages_changed_in_brain

    client = real_postgres_client
    await _seed(client)
    await _seed_conversation(client)
    store = _store(client)
    seen = BrainOutcome(rewordings=[Rewording("db", "postgres")])
    await store.record(seen, project_id="p1", support_message_id=101)
    await store.record(seen, project_id="p1", support_message_id=101)
    assert (await _item(client, _DB))["status"] == "active"

    async with client.transaction() as cursor:
        await mark_messages_changed_in_brain(cursor, project_id="p1", message_ids=[999])
    assert (await _item(client, _DB))["status"] == "active"  # not its message
    async with client.transaction() as cursor:
        await mark_messages_changed_in_brain(cursor, project_id="p1", message_ids=[101])
    assert (await _item(client, _DB))["status"] == "suspended"

    # New evidence for the same meaning brings it back.
    await store.record(seen, project_id="p1", support_message_id=103)
    assert (await _item(client, _DB))["status"] == "active"


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_deleting_a_project_forgets_what_was_learned_only_there(real_postgres_client):
    from core.knowledge.db.writers.project_deletion_writer import ProjectDeletionWriter

    client = real_postgres_client
    await _seed(client)
    await _seed_conversation(client)
    store = _store(client)
    await store.record(
        BrainOutcome(rewordings=[Rewording("db", "postgres")]),
        project_id="p2", support_message_id=201,
    )
    use = ToolUse("web", "search_web", 1, 1)
    await store.record(BrainOutcome(tool_uses=[use]), project_id="p1")
    await store.record(BrainOutcome(tool_uses=[use]), project_id="p2")

    assert await ProjectDeletionWriter(client).delete_project(user_name="ada", project_id="p2")

    assert await _item(client, _DB) is None
    # A track record stays, without the deleted project's label.
    assert (await _item(client, tool_key("web", "search_web")))["learned_in"] == ["p1"]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_shown_items_are_recorded_against_the_message_and_forgotten_with_it(
    real_postgres_client,
):
    from core.agent.brain_store import forget_messages_in_brain

    client = real_postgres_client
    await _seed(client)
    await _seed_conversation(client)
    await client.execute(
        "UPDATE public.projects SET description = 'literature review' WHERE project_id = 'p2'"
    )
    await client.execute(
        "INSERT INTO public.brain_items (item_id, user_name, agent_id, layer, item_key, "
        "status, payload, learned_in, strength) VALUES "
        "('00000000-0000-0000-0000-0000000000a1', 'ada', 'agent-1', 'user_model', "
        "'brief', 'active', '{\"statement\": \"wants it brief\"}', ARRAY['p2'], 0.7), "
        "('00000000-0000-0000-0000-0000000000a2', 'ada', 'agent-1', 'user_model', "
        "'old', 'retired', '{\"statement\": \"wants detail\"}', ARRAY['p2'], 0.1)"
    )
    store = _store(client)

    [item] = await store.active_items()
    assert (item["payload"], item["learned_in"]) == ({"statement": "wants it brief"}, ["p2"])
    assert await store.project_labels(["p2", "p3-not-mine"]) == {
        "p2": {"name": "P2", "description": "literature review"},
    }
    assert await store.project_labels([]) == {}

    item_id = str(item["item_id"])
    shown = BrainOutcome(shown_item_ids=[item_id])
    used = BrainOutcome(shown_item_ids=[item_id], used_item_ids=[item_id])

    # Shown but not followed: recorded, but not a use, and not judged later.
    await store.record(shown, project_id="p1", support_message_id=101)
    assert (await _item(client, "brief"))["uses"] == 0
    exposure = "SELECT count(*) AS count, bool_and(used) AS used FROM public.brain_item_exposures"
    assert await client.fetch_one(exposure) == {"count": 1, "used": False}
    view = await store.consolidation_view(project_id="p1", user_message_ids=[101])
    assert view["shown"] == []

    # Followed: one use per message, however often it is recorded.
    await store.record(used, project_id="p1", support_message_id=101)
    await store.record(used, project_id="p1", support_message_id=101)
    assert (await _item(client, "brief"))["uses"] == 1
    assert await client.fetch_one(exposure) == {"count": 1, "used": True}
    view = await store.consolidation_view(project_id="p1", user_message_ids=[101])
    assert [str(row["item_id"]) for row in view["shown"]] == [item_id]

    # Suspended since: it is re-checked on its evidence, not listed as followed.
    await client.execute(
        "UPDATE public.brain_items SET status = 'suspended' WHERE item_key = 'brief'"
    )
    view = await store.consolidation_view(project_id="p1", user_message_ids=[101])
    assert view["shown"] == []
    await client.execute(
        "UPDATE public.brain_items SET status = 'active' WHERE item_key = 'brief'"
    )

    async with client.transaction() as cursor:
        await forget_messages_in_brain(cursor, project_id="p1", message_ids=[101])
    assert await client.fetch_one(
        "SELECT count(*) AS count FROM public.brain_item_exposures"
    ) == {"count": 0}


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_upkeep_lets_unconfirmed_and_unused_items_fade(real_postgres_client):
    from core.agent.brain_store import upkeep_brain

    client = real_postgres_client
    await _seed(client)
    rows = [
        # key, layer, status, days since updated, days since confirmed
        ("old-candidate", "user_model", "candidate", 61, None),
        ("new-candidate", "user_model", "candidate", 5, None),
        ("stale-user", "user_model", "active", 1, 91),
        ("fresh-user", "user_model", "active", 1, 10),
        ("old-lesson", "track_record", "active", 1, 181),
        ("young-lesson", "track_record", "active", 1, 100),
        ("long-suspended", "track_record", "suspended", 61, 10),
        ("old-retired", "track_record", "retired", 181, None),
        ("tools:web:search_web", "track_record", "candidate", 400, None),
    ]
    for key, layer, status, updated_days, confirmed_days in rows:
        await client.execute(
            "INSERT INTO public.brain_items (item_id, user_name, agent_id, layer, item_key, "
            "status, payload, created_at, updated_at, last_confirmed_at) VALUES "
            "(gen_random_uuid(), 'ada', 'agent-1', %s, %s, %s, '{}', "
            "now() - interval '400 days', now() - make_interval(days => %s), "
            "CASE WHEN %s::int IS NULL THEN NULL ELSE now() - make_interval(days => %s) END)",
            (layer, key, status, updated_days, confirmed_days, confirmed_days or 0),
        )
    # bob's items are his own.
    await client.execute(
        "INSERT INTO public.brain_items (item_id, user_name, agent_id, layer, item_key, "
        "status, payload, updated_at) VALUES (gen_random_uuid(), 'bob', 'agent-2', "
        "'user_model', 'bobs', 'candidate', '{}', now() - interval '90 days')"
    )

    counts = await upkeep_brain(client, user_name="ada")

    assert counts == {
        "candidates_deleted": 1, "retired": 3, "retired_deleted": 1,
        "exposures_deleted": 0,
    }
    left = {
        row["item_key"]: row["status"] for row in await client.fetch_all(
            "SELECT item_key, status FROM public.brain_items"
        )
    }
    assert left == {
        "new-candidate": "candidate",
        "stale-user": "retired",
        "fresh-user": "active",
        "old-lesson": "retired",
        "young-lesson": "active",
        "long-suspended": "retired",
        "tools:web:search_web": "candidate",
        "bobs": "candidate",
    }


def _vector(*weights):
    """A 768-dimensional vector with the given leading weights."""
    return tuple(list(weights) + [0.0] * (768 - len(weights)))


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_past_questions_guess_a_new_ones_type_and_are_kept_and_forgotten(
    real_postgres_client, monkeypatch,
):
    from core.agent import brain_store
    from core.agent.brain_outcomes import GUESS_KEY, QuestionExample
    from core.agent.brain_store import forget_messages_in_brain

    client = real_postgres_client
    await _seed(client)
    await _seed_conversation(client)
    store = _store(client)
    examples = [
        (101, "past_conversations", _vector(1.0, 0.05)),
        (103, "past_conversations", _vector(1.0, 0.10)),
        (None, "past_conversations", _vector(1.0, 0.15)),
        (None, "web", _vector(0.0, 1.0)),
    ]
    for message_id, kind, vector in examples:
        await store.record(
            BrainOutcome(question_example=QuestionExample(vector, "fp-1", kind)),
            project_id="p1", support_message_id=message_id,
        )

    assert await store.guess_question_type(_vector(1.0, 0.1), fingerprint="fp-1") == (
        "past_conversations"
    )
    # Vectors from another embedding configuration are never compared.
    assert await store.guess_question_type(_vector(1.0, 0.1), fingerprint="fp-2") is None
    assert await _store(client, user_name="bob", agent_id="agent-2").guess_question_type(
        _vector(1.0, 0.1), fingerprint="fp-1"
    ) is None

    # The guess's record: matched once, missed once.
    await store.record(BrainOutcome(guess_matched=True), project_id="p1")
    await store.record(BrainOutcome(guess_matched=False), project_id="p1")
    guess = await _item(client, GUESS_KEY)
    assert (guess["uses"], guess["successes"]) == (2, 1)

    # Forgetting a question's message forgets it; then too few agree.
    async with client.transaction() as cursor:
        await forget_messages_in_brain(cursor, project_id="p1", message_ids=[101])
    assert await store.guess_question_type(_vector(1.0, 0.1), fingerprint="fp-1") is None

    # Each agent keeps only its newest examples.
    monkeypatch.setattr(brain_store, "MAX_QUESTION_EXAMPLES", 2)
    await store.record(
        BrainOutcome(question_example=QuestionExample(_vector(0.5, 0.5), "fp-1", "advice")),
        project_id="p1",
    )
    kinds = await client.fetch_all(
        "SELECT question_type FROM public.brain_question_examples ORDER BY created_at"
    )
    assert [row["question_type"] for row in kinds] == ["web", "advice"]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_wiping_a_brain_forgets_everything_learned_and_keeps_the_identity(
    real_postgres_client,
):
    from core.agent.brain_outcomes import QuestionExample
    from core.agent.brain_store import wipe_brain
    from core.project.open_loops import OpenLoopStore

    client = real_postgres_client
    await _seed(client)
    await _seed_conversation(client)
    await client.execute(
        "UPDATE public.agents SET persona = 'Careful', brain_revision = 4, brain = %s "
        "WHERE agent_id = 'agent-1'",
        ("# Self-Conception\nI am Researcher.\n\n# Behavioral Directives\nCheck dates.\n\n"
         "# Project Context\nThesis facts\n\n# User Preferences & Lessons Learned\nBrief",),
    )
    await client.execute(
        "INSERT INTO public.agent_brain_snapshots (agent_id, revision, user_name, content) "
        "VALUES ('agent-1', 1, 'ada', 'old brain')"
    )
    store = _store(client)
    seen = BrainOutcome(rewordings=[Rewording("db", "postgres")])
    await store.record(seen, project_id="p1", support_message_id=101)
    await store.record(
        BrainOutcome(question_example=QuestionExample(_vector(1.0), "fp", "web")),
        project_id="p1",
    )
    await OpenLoopStore(client, user_name="ada", project_id="p1").open(
        kind="follow_up", statement="Ask again.", session_id="s1", at_next_session=True,
    )
    other = _store(client, user_name="bob", agent_id="agent-2")
    await client.execute(
        "INSERT INTO public.brain_items (item_id, user_name, agent_id, layer, item_key, "
        "payload) VALUES (gen_random_uuid(), 'bob', 'agent-2', 'user_model', 'b', '{}')"
    )

    assert await wipe_brain(client, user_name="bob", agent_id="agent-1") is None
    counts = await wipe_brain(client, user_name="ada", agent_id="agent-1")

    assert counts == {"items": 1, "question_examples": 1, "snapshots": 1}
    agent = await client.fetch_one(
        "SELECT brain, persona, brain_revision FROM public.agents WHERE agent_id = 'agent-1'"
    )
    assert agent["brain"] == (
        "# Self-Conception\nI am Researcher.\n\n# Behavioral Directives\n- [Empty]\n\n"
        "# User Preferences & Lessons Learned\n- [Empty]"
    )
    assert (agent["persona"], agent["brain_revision"]) == ("Careful", 5)
    for table in ("brain_items", "brain_item_supports", "brain_question_examples"):
        rows = await client.fetch_all(f"SELECT agent_id FROM public.{table}"
                                      if table != "brain_item_supports"
                                      else "SELECT item_id FROM public.brain_item_supports")
        assert rows == ([] if table != "brain_items" else [{"agent_id": "agent-2"}])
    assert await store.active_vocabulary() == ()
    assert await other.active_items() == []  # bob's candidate is untouched, not active
    # The follow-up owed in the project stays with the project.
    assert await client.fetch_one(
        "SELECT count(*) AS count FROM public.project_open_loops"
    ) == {"count": 1}


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_exposures_recorded_before_answers_named_items_count_as_used(
    real_postgres_client,
):
    from pathlib import Path

    client = real_postgres_client
    migration = (
        Path(__file__).parents[3] / "src" / "infrastructure" / "migrations"
        / "0028_brain_exposure_used.sql"
    ).read_text(encoding="utf-8")
    # The table as it was before the migration, with one exposure in it.
    await client.execute(
        "CREATE TABLE public.exposures_before (item_id uuid, user_message_id bigint)"
    )
    await client.execute(
        "INSERT INTO public.exposures_before VALUES (gen_random_uuid(), 101)"
    )
    await client.execute(
        migration.replace("public.brain_item_exposures", "public.exposures_before")
    )
    await client.execute(
        "INSERT INTO public.exposures_before VALUES (gen_random_uuid(), 102)"
    )

    rows = await client.fetch_all(
        "SELECT user_message_id, used FROM public.exposures_before ORDER BY 1"
    )
    assert [(row["user_message_id"], row["used"]) for row in rows] == [
        (101, True), (102, False),
    ]
