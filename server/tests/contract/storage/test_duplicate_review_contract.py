import pytest

from core.knowledge.entity.maintenance_service import EntityMaintenanceService
from core.knowledge.entity.merge_advisor import EntityMergeAdvice


class MergeLLM:
    merge_model = "merge-model-test"

    def __init__(self, advice):
        self.advice = advice
        self.calls = 0

    async def generate_structured(self, **_kwargs):
        self.calls += 1
        return self.advice


async def _seed_duplicates(pg):
    """Two stored identities for one person, linked by an alias and each
    mentioned in its own message."""

    await pg.execute(
        "INSERT INTO public.entities (entity_id, user_name, canonical_name) "
        "VALUES (2, 'ada', 'Ada Lovelace'), (3, 'ada', 'Augusta Ada King')"
    )
    await pg.execute(
        """INSERT INTO public.project_entity_contexts
               (project_id, entity_id, user_name, entity_type, topic)
           VALUES ('project-1', 2, 'ada', 'Concept', 'General'),
                  ('project-1', 3, 'ada', 'Concept', 'General')"""
    )
    await pg.execute("INSERT INTO public.entity_aliases (entity_id, alias) VALUES (2, 'Augusta Ada King')")
    await pg.execute(
        "INSERT INTO public.sessions (session_id, user_name, project_id, status) "
        "VALUES ('chat', 'ada', 'project-1', 'open')"
    )
    for message_id, text in ((901, "Ada Lovelace wrote the first program."),
                             (902, "Augusta Ada King is Ada Lovelace.")):
        await _mention(pg, message_id, text, 2 if message_id == 901 else 3)


async def _mention(pg, message_id, text, entity_id):
    # An open exchange is not waiting on semantic memory, so merges are allowed.
    await pg.execute(
        """INSERT INTO public.messages
               (user_name, session_id, message_id, project_id, role, content, timestamp_ms)
           VALUES ('ada', 'chat', %s, 'project-1', 'user', %s, %s)""",
        (message_id, text, message_id),
    )
    await pg.execute(
        "INSERT INTO public.message_entity_refs (message_id, entity_id) VALUES (%s, %s)",
        (message_id, entity_id),
    )


async def _reviews(pg):
    return await pg.fetch_all(
        "SELECT dedupe_key, status FROM public.maintenance_reviews WHERE kind = 'entity_merge'"
    )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_confirmed_duplicate_becomes_one_review_and_is_not_proposed_again(real_postgres_client):
    pg = real_postgres_client
    await _seed_duplicates(pg)
    llm = MergeLLM(EntityMergeAdvice(
        verdict="merge", preferred_survivor_id=2,
        reasoning="Message 902 says they are the same person.",
        evidence_message_ids=[901, 902],
    ))
    service = EntityMaintenanceService(pg, "ada", llm=llm)

    first = await service.review_duplicates(max_pairs=10)
    assert first == {"checked": 1, "proposed": 1, "blocked": 0, "failed": 0}
    assert await _reviews(pg) == [{"dedupe_key": "2:3", "status": "open"}]
    # Nothing was merged: both identities are still active.
    assert {row["status"] for row in await pg.fetch_all("SELECT status FROM public.entities WHERE entity_id IN (2, 3)")} == {"active"}

    # Open, then dismissed by the user: never sent to the model again.
    await service.review_duplicates(max_pairs=10)
    await pg.execute("UPDATE public.maintenance_reviews SET status = 'dismissed'")
    await _mention(pg, 903, "Ada again.", 3)
    await service.review_duplicates(max_pairs=10)
    assert llm.calls == 1 and len(await _reviews(pg)) == 1


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_pair_kept_separate_is_checked_again_only_after_it_changes(real_postgres_client):
    pg = real_postgres_client
    await _seed_duplicates(pg)
    llm = MergeLLM(EntityMergeAdvice(verdict="keep_separate", reasoning="Different people."))
    service = EntityMaintenanceService(pg, "ada", llm=llm)

    assert (await service.review_duplicates(max_pairs=10))["checked"] == 1
    assert (await service.review_duplicates(max_pairs=10))["checked"] == 0
    assert llm.calls == 1

    await _mention(pg, 903, "Augusta Ada King again.", 3)
    assert (await service.review_duplicates(max_pairs=10))["checked"] == 1
    assert llm.calls == 2 and await _reviews(pg) == []


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_review_checks_at_most_max_pairs(real_postgres_client):
    pg = real_postgres_client
    await _seed_duplicates(pg)
    await pg.execute(
        "INSERT INTO public.entities (entity_id, user_name, canonical_name) "
        "VALUES (4, 'ada', 'Rae'), (5, 'ada', 'Rae')"
    )
    await pg.execute(
        """INSERT INTO public.project_entity_contexts
               (project_id, entity_id, user_name, entity_type, topic)
           VALUES ('project-1', 4, 'ada', 'Concept', 'General'),
                  ('project-1', 5, 'ada', 'Concept', 'General')"""
    )
    await _mention(pg, 904, "Rae.", 4)
    await _mention(pg, 905, "Rae.", 5)
    llm = MergeLLM(EntityMergeAdvice(verdict="uncertain", reasoning="Thin evidence."))
    service = EntityMaintenanceService(pg, "ada", llm=llm)

    assert (await service.review_duplicates(max_pairs=1))["checked"] == 1
    assert (await service.review_duplicates(max_pairs=1))["checked"] == 1
    assert (await service.review_duplicates(max_pairs=1))["checked"] == 0
    assert llm.calls == 2


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_pair_waiting_on_memory_is_skipped_without_a_model_call(real_postgres_client):
    pg = real_postgres_client
    await _seed_duplicates(pg)
    # A finished exchange not yet built into memory blocks merges in its project.
    await pg.execute(
        """UPDATE public.messages SET exchange_state = 'closed', exchange_outcome = 'user_only',
                  exchange_closed_at_ms = 1 WHERE message_id = 902"""
    )
    llm = MergeLLM(EntityMergeAdvice(verdict="keep_separate", reasoning="Different people."))
    service = EntityMaintenanceService(pg, "ada", llm=llm)

    assert (await service.review_duplicates(max_pairs=10))["checked"] == 0
    assert llm.calls == 0
    assert await pg.fetch_all("SELECT 1 FROM public.entity_duplicate_checks") == []


def _confirmed():
    return MergeLLM(EntityMergeAdvice(
        verdict="merge", preferred_survivor_id=3,
        reasoning="Message 902 says they are the same person.",
        evidence_message_ids=[901, 902],
    ))


async def _blocked_pair(pg):
    """A confirmed pair whose types differ in project-1: only the user can choose."""

    await _seed_duplicates(pg)
    await pg.execute("UPDATE public.project_entity_contexts SET entity_type = 'Person' WHERE entity_id = 2")


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_pair_needing_a_type_choice_waits_in_the_inbox_until_the_user_submits_it(real_postgres_client):
    pg = real_postgres_client
    await _blocked_pair(pg)
    service = EntityMaintenanceService(pg, "ada", llm=_confirmed())

    assert (await service.review_duplicates(max_pairs=10))["blocked"] == 1
    assert await _reviews(pg) == []
    [item] = await service.list_blocked_duplicates()
    assert (item["survivor_entity_id"], item["retired_entity_id"]) == (3, 2)
    assert item["survivor_name"] == "Augusta Ada King"
    assert item["reasoning"].startswith("Message 902")
    assert item["evidence_refs"] == [
        {"kind": "message", "identifier": "901"}, {"kind": "message", "identifier": "902"},
    ]

    # The user picks the type; the ordinary merge proposal accepts it.
    await service.propose(
        survivor_entity_id=3, retired_entity_id=2, reasoning=item["reasoning"],
        evidence_refs=item["evidence_refs"],
        context_choices=[{"project_id": "project-1", "entity_type": "Person", "topic": "General"}],
    )
    assert await service.list_blocked_duplicates() == []
    assert await _reviews(pg) == [{"dedupe_key": "3:2", "status": "open"}]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_dismissed_pair_leaves_the_inbox_and_is_never_checked_again(real_postgres_client):
    pg = real_postgres_client
    await _blocked_pair(pg)
    llm = _confirmed()
    service = EntityMaintenanceService(pg, "ada", llm=llm)
    await service.review_duplicates(max_pairs=10)

    assert await service.dismiss_duplicate(3, 2) is True
    assert await service.list_blocked_duplicates() == []
    await _mention(pg, 903, "Augusta Ada King again.", 3)
    assert (await service.review_duplicates(max_pairs=10))["checked"] == 0
    assert llm.calls == 1
    assert await service.dismiss_duplicate(7, 8) is False


async def _second_pair(pg):
    await pg.execute(
        "INSERT INTO public.entities (entity_id, user_name, canonical_name) "
        "VALUES (4, 'ada', 'Rae'), (5, 'ada', 'Rae')"
    )
    await pg.execute(
        """INSERT INTO public.project_entity_contexts
               (project_id, entity_id, user_name, entity_type, topic)
           VALUES ('project-1', 4, 'ada', 'Concept', 'General'),
                  ('project-1', 5, 'ada', 'Concept', 'General')"""
    )
    await _mention(pg, 904, "Rae.", 4)
    await _mention(pg, 905, "Rae.", 5)


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_an_alias_stored_with_extra_spaces_still_finds_its_duplicate(real_postgres_client):
    pg = real_postgres_client
    await _seed_duplicates(pg)
    await pg.execute("UPDATE public.entity_aliases SET alias = 'Augusta   Ada  King'")

    pairs = await EntityMaintenanceService(pg, "ada").discover_duplicate_candidates()

    assert [(p["entity_a_id"], p["entity_b_id"]) for p in pairs] == [(2, 3)]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_one_preview_per_pair_and_one_failing_pair_does_not_stop_the_run(real_postgres_client):
    pg = real_postgres_client
    await _seed_duplicates(pg)
    await _second_pair(pg)
    service = EntityMaintenanceService(pg, "ada", llm=_confirmed_in_turn())
    previews = []
    real_preview = service.preview_merge
    real_propose = service.propose

    async def counting_preview(**kwargs):
        previews.append((kwargs["survivor_entity_id"], kwargs["retired_entity_id"]))
        return await real_preview(**kwargs)

    async def propose(**kwargs):
        if kwargs["survivor_entity_id"] in (2, 3):
            raise RuntimeError("storage hiccup")
        return await real_propose(**kwargs)

    service.preview_merge = counting_preview
    service.propose = propose

    result = await service.review_duplicates(max_pairs=10)

    assert result["failed"] == 1 and result["checked"] == 2
    assert sorted(previews) == [(2, 3), (4, 5)]


class _TurnLLM(MergeLLM):
    def __init__(self, answers):
        super().__init__(None)
        self.answers = list(answers)

    async def generate_structured(self, **_kwargs):
        self.calls += 1
        return self.answers.pop(0)


def _confirmed_in_turn():
    # Pairs are asked about in rank order: (2, 3), then (4, 5).
    return _TurnLLM([
        EntityMergeAdvice(verdict="merge", reasoning="Same.", evidence_message_ids=[901, 902]),
        EntityMergeAdvice(verdict="merge", reasoning="Same.", evidence_message_ids=[904, 905]),
    ])


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_handled_pairs_do_not_use_up_the_candidate_page(real_postgres_client, monkeypatch):
    import core.knowledge.entity.maintenance_service as maintenance

    pg = real_postgres_client
    await _seed_duplicates(pg)
    await _second_pair(pg)
    # The stronger pair (2, 3) is already dismissed; (4, 5) ranks below it.
    await _mention(pg, 906, "Ada Lovelace again.", 2)
    await pg.execute(
        "INSERT INTO public.entity_duplicate_checks "
        "(user_name, entity_a_id, entity_b_id, state_hash, verdict, advice) "
        "VALUES ('ada', 2, 3, 'x', 'dismissed', '{}'::jsonb)"
    )
    monkeypatch.setattr(maintenance, "_CANDIDATE_PAGE_SIZE", 1)
    llm = MergeLLM(EntityMergeAdvice(verdict="keep_separate", reasoning="Different."))

    result = await EntityMaintenanceService(pg, "ada", llm=llm).review_duplicates(max_pairs=1)

    assert result["checked"] == 1 and llm.calls == 1


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_blocked_inbox_skips_a_row_whose_survivor_is_no_longer_in_the_pair(real_postgres_client):
    pg = real_postgres_client
    await _blocked_pair(pg)
    service = EntityMaintenanceService(pg, "ada", llm=_confirmed())
    await service.review_duplicates(max_pairs=10)
    await pg.execute(
        "UPDATE public.entity_duplicate_checks SET advice = jsonb_set(advice, '{preferred_survivor_id}', '99')"
    )

    assert await service.list_blocked_duplicates() == []


async def _person(pg, entity_id, name, entity_type="Person"):
    await pg.execute(
        "INSERT INTO public.entities (entity_id, user_name, canonical_name) VALUES (%s, 'ada', %s)",
        (entity_id, name),
    )
    await pg.execute(
        """INSERT INTO public.project_entity_contexts
               (project_id, entity_id, user_name, entity_type, topic)
           VALUES ('project-1', %s, 'ada', %s, 'General')""",
        (entity_id, entity_type),
    )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_shorter_form_of_a_name_is_a_duplicate_candidate(real_postgres_client):
    pg = real_postgres_client
    await _person(pg, 2, "Priya Raman")
    await _person(pg, 3, "P. Raman")
    await _person(pg, 4, "Priya Labs", "Company")
    await _person(pg, 5, "Priya Raman")

    found = await EntityMaintenanceService(pg, "ada").discover_duplicate_candidates()

    signals = {(row["entity_a_id"], row["entity_b_id"]): row["signal"] for row in found}
    # The exact copy keeps its exact signal; "Priya Labs" is not a person.
    assert signals == {(2, 3): "name_form", (2, 5): "canonical_name", (3, 5): "name_form"}
