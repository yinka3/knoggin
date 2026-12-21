"""Current-read and historical-evidence boundaries for observations."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from core.knowledge.conflict.conflict_discovery import ConflictPacketBuilder
from core.knowledge.conflict.conflicts import (
    ConflictDiscoveryCursor,
    ConflictDiscoveryPackage,
    LLMConflictCandidate,
)
from core.knowledge.db.readers.conflict_discovery_reader import (
    ConflictDiscoveryReader,
)
from core.knowledge.db.readers.entity_reader import EntityReader
from core.knowledge.db.readers.evidence_traversal_reader import (
    EvidenceTraversalReader,
)
from core.knowledge.db.readers.graph_reader import GraphReader
from core.knowledge.db.readers.knowledge_query_reader import KnowledgeQueryReader
from core.knowledge.evidence_service import EvidenceService
from core.project.maintenance_service import ProjectMaintenanceService

_PROJECT_ONE_RELATIONSHIP = "project-1:2:3:works_at"
_PROJECT_TWO_RELATIONSHIP = "project-2:2:4:works_at"
_NOW_MS = 1_700_000_100_000


class EvidenceStore:
    def __init__(self, client) -> None:
        self.evidence = EvidenceService(EvidenceTraversalReader(client))

    async def get_relationship_observations_evidence(self, observation_ids, **kwargs):
        return await self.evidence.for_relationship_observations(
            observation_ids,
            **kwargs,
        )


def _discovery_package(cursor: ConflictDiscoveryCursor) -> ConflictDiscoveryPackage:
    return ConflictDiscoveryPackage(
        cursor=cursor,
        observations=({"observation_id": 1}, {"observation_id": 2}),
        next_observation_id=2,
        prompt="RELATIONSHIP EVIDENCE",
        estimated_tokens=12,
    )


def _discovery_candidate() -> LLMConflictCandidate:
    return LLMConflictCandidate(
        evidence_ids=[1, 2],
        kind="possible_contradiction",
        rationale="The two cited relationship observations need review.",
        confidence=0.7,
    )


async def _seed_observation_matrix(client) -> None:
    await client.execute(
        """
        INSERT INTO sessions (session_id, user_name, project_id)
        VALUES ('session-1', 'ada', 'project-1');

        INSERT INTO messages (
            user_name, session_id, message_id, project_id, role, content,
            timestamp_ms
        ) VALUES
            ('ada', 'session-1', 101, 'project-1', 'user',
             'Ade works at Acme.', 1700000000000),
            ('ada', 'session-1', 102, 'project-1', 'user',
             'Ade no longer works at Acme.', 1700000001000);

        INSERT INTO entities (entity_id, user_name, canonical_name)
        VALUES
            (2, 'ada', 'Ade'),
            (3, 'ada', 'Acme'),
            (4, 'ada', 'Other Co');

        INSERT INTO project_entity_contexts (
            project_id, entity_id, user_name, entity_type, topic
        ) VALUES
            ('project-1', 2, 'ada', 'Identity', 'Identity'),
            ('project-1', 3, 'ada', 'Concept', 'General'),
            ('project-2', 2, 'ada', 'Identity', 'Identity'),
            ('project-2', 4, 'ada', 'Concept', 'General');

        INSERT INTO relationships (
            relationship_id, user_name, project_id,
            entity_a_id, entity_b_id, relationship_type
        ) VALUES
            ('project-1:2:3:works_at', 'ada', 'project-1', 2, 3, 'works_at'),
            ('project-2:2:4:works_at', 'ada', 'project-2', 2, 4, 'works_at');

        INSERT INTO project_semantic_windows (
            window_id, user_name, project_id, origin, stage, domain_version,
            policy_snapshot, source_token_count, token_estimator,
            token_estimator_version, completed_at
        ) VALUES
            ('11111111-1111-4111-8111-111111111111', 'ada', 'project-1',
             'conversation', 'completed', 1, '{}'::jsonb, 0, 'test', 'v1', now()),
            ('22222222-2222-4222-8222-222222222222', 'ada', 'project-1',
             'conversation', 'completed', 1, '{}'::jsonb, 0, 'test', 'v1', now()),
            ('33333333-3333-4333-8333-333333333333', 'ada', 'project-2',
             'conversation', 'completed', 1, '{}'::jsonb, 0, 'test', 'v1', now());

        INSERT INTO project_context_blocks (
            block_id, project_id, section_key, markdown, content_hash,
            assertion_kind, source_time_ms
        ) VALUES
            ('44444444-4444-4444-8444-444444444444', 'project-1',
             'current_state', 'Ade works at Acme.', repeat('a', 64),
             'source_grounded', 200),
            ('55555555-5555-4555-8555-555555555555', 'project-1',
             'current_state', 'Ade no longer works at Acme.', repeat('b', 64),
             'source_grounded', 900);

        INSERT INTO project_context_block_supports (
            block_id, project_id, message_id, session_id, support_kind
        ) VALUES
            ('44444444-4444-4444-8444-444444444444', 'project-1', 101,
             'session-1', 'user_message'),
            ('55555555-5555-4555-8555-555555555555', 'project-1', 102,
             'session-1', 'user_message');

        INSERT INTO message_entity_refs (message_id, entity_id)
        VALUES (101, 2), (102, 2);

        INSERT INTO relationship_observations (
            observation_id, relationship_id, project_id, user_name,
            semantic_window_id, source_entity_id, target_entity_id,
            observed_relationship_label, support_key, context, observed_at_ms,
            retired_at, retired_reason
        ) VALUES
            (1, 'project-1:2:3:works_at', 'project-1', 'ada',
             '11111111-1111-4111-8111-111111111111', 2, 3, 'works at',
             md5('44444444-4444-4444-8444-444444444444'),
             'Ade works at Acme.', 200, NULL, NULL),
            (2, 'project-1:2:3:works_at', 'project-1', 'ada',
             '22222222-2222-4222-8222-222222222222', 2, 3, 'works at',
             md5('55555555-5555-4555-8555-555555555555'),
             'Ade no longer works at Acme.', 900, now(), 'test_replaced'),
            (3, 'project-2:2:4:works_at', 'project-2', 'ada',
             '33333333-3333-4333-8333-333333333333', 2, 4, 'works at',
             md5('[]'), 'Ade works at Other Co.', 300, NULL, NULL);

        INSERT INTO relationship_observation_messages (
            observation_id, project_id, message_id
        ) VALUES
            (1, 'project-1', 101),
            (2, 'project-1', 102);
        """
    )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_current_message_backed_observations_reach_conflict_discovery(
    real_postgres_client,
):
    await _seed_observation_matrix(real_postgres_client)
    evidence = EvidenceService(EvidenceTraversalReader(real_postgres_client))

    async def load_evidence(observation_ids):
        return await evidence.for_relationship_observations(
            observation_ids,
            user_name="ada",
            project_id="project-1",
        )

    package = await ConflictPacketBuilder(
        ConflictDiscoveryReader(real_postgres_client),
        evidence_loader=load_evidence,
    ).build(
        ConflictDiscoveryCursor("ada", "project-1", 0),
        max_span_days=60,
        max_tokens=50_000,
    )

    assert package is not None
    assert [row["observation_id"] for row in package.observations] == [1]
    assert package.observations[0]["evidence_origin"] == "conversation"


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_visible_observation_evidence_uses_the_readable_project_scope(
    real_postgres_client,
):
    await _seed_observation_matrix(real_postgres_client)
    evidence = EvidenceService(EvidenceTraversalReader(real_postgres_client))

    readable = await evidence.for_visible_relationship_observation(
        1,
        user_name="ada",
        visible_project_ids=["project-1", "project-2"],
    )
    excluded = await evidence.for_visible_relationship_observation(
        1,
        user_name="ada",
        visible_project_ids=["project-2"],
    )

    assert next(
        node.status
        for node in readable.nodes
        if node.pointer.kind == "relationship_observation"
    ) == "active"
    assert next(
        node.status
        for node in excluded.nodes
        if node.pointer.kind == "relationship_observation"
    ) == "missing"


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_new_direct_conflict_review_is_current_against_its_cited_evidence(
    real_postgres_client,
):
    await _seed_observation_matrix(real_postgres_client)

    async def project_lookup(_project_id):
        return {"status": "active"}

    service = ProjectMaintenanceService(
        resources=SimpleNamespace(
            postgres=real_postgres_client,
            knowledge_store=EvidenceStore(real_postgres_client),
        ),
        user_name="ada",
        project_lookup=project_lookup,
        active_projects={},
        project_leases={},
    )
    service._conflict_service.notify_detection = AsyncMock()

    result = await service.record_conflict_detection(
        "project-1",
        origin="user_created",
        kind="possible_contradiction",
        rationale="The two cited relationship observations need review.",
        confidence=0.7,
        evidence_ids=[2, 1],
    )
    detail = await service.get_maintenance_review_detail(
        "project-1", result.group.conflict_id
    )

    assert detail.evidence_state == "current"
    assert detail.stored_snapshot == detail.review.evidence_snapshot
    assert detail.stored_snapshot.state_token == EvidenceService.snapshot(
        detail.current_evidence
    ).state_token


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_conflict_completion_rolls_back_a_failed_review_write_and_retries_once(
    real_postgres_client,
    monkeypatch,
):
    await _seed_observation_matrix(real_postgres_client)

    async def project_lookup(_project_id):
        return {"status": "active"}

    service = ProjectMaintenanceService(
        resources=SimpleNamespace(
            postgres=real_postgres_client,
            knowledge_store=EvidenceStore(real_postgres_client),
        ),
        user_name="ada",
        project_lookup=project_lookup,
        active_projects={},
        project_leases={},
    )
    service._conflict_service.notify_detection = AsyncMock()
    cursor = await service._conflict_discovery_reader.get_cursor(
        user_name="ada",
        project_id="project-1",
    )
    package = _discovery_package(cursor)
    candidate = _discovery_candidate()
    original_record_detection = service._conflict_writer.record_detection

    async def fail_after_review_write(**kwargs):
        await original_record_detection(**kwargs)
        raise RuntimeError("forced review write failure")

    monkeypatch.setattr(
        service._conflict_writer,
        "record_detection",
        fail_after_review_write,
    )
    with pytest.raises(RuntimeError, match="forced review write failure"):
        await service.complete_conflict_discovery(package, candidates=[candidate])

    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.maintenance_reviews"
    ) == {"count": 0}
    assert await real_postgres_client.fetch_one(
        """
        SELECT last_reviewed_observation_id
        FROM public.maintenance_review_checkpoints
        WHERE user_name = 'ada' AND project_id = 'project-1'
        """
    ) == {"last_reviewed_observation_id": 0}

    monkeypatch.setattr(
        service._conflict_writer,
        "record_detection",
        original_record_detection,
    )
    assert await service.complete_conflict_discovery(package, candidates=[candidate]) == 1
    assert await service.complete_conflict_discovery(package, candidates=[candidate]) == 0
    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.maintenance_reviews"
    ) == {"count": 1}
    assert await real_postgres_client.fetch_one(
        """
        SELECT last_reviewed_observation_id
        FROM public.maintenance_review_checkpoints
        WHERE user_name = 'ada' AND project_id = 'project-1'
        """
    ) == {"last_reviewed_observation_id": 2}


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_conflict_completion_rolls_back_when_cursor_advance_fails(
    real_postgres_client,
    monkeypatch,
):
    await _seed_observation_matrix(real_postgres_client)

    async def project_lookup(_project_id):
        return {"status": "active"}

    service = ProjectMaintenanceService(
        resources=SimpleNamespace(
            postgres=real_postgres_client,
            knowledge_store=EvidenceStore(real_postgres_client),
        ),
        user_name="ada",
        project_lookup=project_lookup,
        active_projects={},
        project_leases={},
    )
    service._conflict_service.notify_detection = AsyncMock()
    cursor = await service._conflict_discovery_reader.get_cursor(
        user_name="ada",
        project_id="project-1",
    )
    package = _discovery_package(cursor)
    candidate = _discovery_candidate()
    original_advance = service._conflict_discovery_reader.advance

    async def fail_after_cursor_update(*args, **kwargs):
        await original_advance(*args, **kwargs)
        raise RuntimeError("forced cursor advance failure")

    monkeypatch.setattr(
        service._conflict_discovery_reader,
        "advance",
        fail_after_cursor_update,
    )
    with pytest.raises(RuntimeError, match="forced cursor advance failure"):
        await service.complete_conflict_discovery(package, candidates=[candidate])

    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.maintenance_reviews"
    ) == {"count": 0}
    assert await real_postgres_client.fetch_one(
        """
        SELECT last_reviewed_observation_id
        FROM public.maintenance_review_checkpoints
        WHERE user_name = 'ada' AND project_id = 'project-1'
        """
    ) == {"last_reviewed_observation_id": 0}


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_current_readers_exclude_retired_observations_and_history_retains_them(
    real_postgres_client,
    monkeypatch,
):
    await _seed_observation_matrix(real_postgres_client)
    monkeypatch.setattr(
        "core.knowledge.db.readers.knowledge_query_reader.get_now_ms",
        lambda: _NOW_MS,
    )

    related = await EntityReader(real_postgres_client).get_related_entities(
        [2],
        visible_project_ids=["project-1"],
    )

    assert len(related) == 1
    relationship = related[0]
    assert relationship["project_id"] == "project-1"
    assert relationship["relationship_id"] == _PROJECT_ONE_RELATIONSHIP
    assert relationship["connection_strength"] == 1.0
    assert relationship["observation_count"] == 1
    assert relationship["evidence_message_count"] == 1
    assert relationship["first_observed"] == 200
    assert relationship["last_observed"] == 200
    assert relationship["evidence_refs"] == [
        {
            "project_id": "project-1",
            "user_name": "ada",
            "session_id": "session-1",
            "message_id": 101,
        }
    ]
    assert relationship["observation_refs"] == [
        {
            "observation_id": 1,
            "observed_relationship_label": "works at",
            "relationship_type": "works_at",
            "observed_at_ms": 200,
            "context": "Ade works at Acme.",
        }
    ]

    path_refs = await GraphReader(real_postgres_client)._relationship_observation_refs(
        [_PROJECT_ONE_RELATIONSHIP, _PROJECT_TWO_RELATIONSHIP],
        ["project-1"],
    )
    assert path_refs[0] == [
        {
            "kind": "relationship_observation",
            "project_id": "project-1",
            "user_name": "ada",
            "observation_id": 1,
        }
    ]
    assert path_refs[1] == []

    activity = await KnowledgeQueryReader(real_postgres_client).get_recent_activity(
        2,
        visible_project_ids=["project-1"],
        hours=1,
    )
    activity_by_message = {
        item["evidence_refs"][0]["message_id"]: item for item in activity
    }
    assert set(activity_by_message) == {101, 102}
    assert activity_by_message[101]["observation_refs"] == [
        {
            "relationship_id": _PROJECT_ONE_RELATIONSHIP,
            "project_id": "project-1",
            "observation_id": 1,
            "observed_at_ms": 200,
        }
    ]
    assert activity_by_message[102]["observation_refs"] == []

    historical = await EvidenceService(
        EvidenceTraversalReader(real_postgres_client)
    ).for_relationship_observation(
        2,
        user_name="ada",
        project_id="project-1",
    )
    observation = next(
        node
        for node in historical.nodes
        if node.pointer.kind == "relationship_observation"
    )
    assert observation.pointer.identifier == "2"
    assert observation.status == "retired"
    assert {
        (node.pointer.kind, node.pointer.identifier) for node in historical.nodes
    } == {
        ("relationship_observation", "2"),
        ("message", "102"),
    }


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_evidence_leaves_out_forgotten_messages(real_postgres_client):
    client = real_postgres_client
    await _seed_observation_matrix(client)
    # Message 103 also supports observation 1 and the first Context block,
    # and message 102 is the only support of observation 2. Both are forgotten.
    await client.execute(
        """
        INSERT INTO messages (
            user_name, session_id, message_id, project_id, role, content,
            timestamp_ms
        ) VALUES ('ada', 'session-1', 103, 'project-1', 'user',
                  'Ade said so again.', 1700000002000);
        INSERT INTO relationship_observation_messages (
            observation_id, project_id, message_id
        ) VALUES (1, 'project-1', 103);
        INSERT INTO project_context_block_supports (
            block_id, project_id, message_id, session_id, support_kind
        ) VALUES ('44444444-4444-4444-8444-444444444444', 'project-1', 103,
                  'session-1', 'user_message');
        UPDATE messages SET lifecycle_state = 'forgotten', forgotten_at = now()
        WHERE message_id IN (102, 103);
        """
    )
    evidence = EvidenceService(EvidenceTraversalReader(client))

    def messages(bundle):
        return [n.pointer.identifier for n in bundle.nodes if n.pointer.kind == "message"]

    supported, only_forgotten = await evidence.for_relationship_observations(
        [1, 2], user_name="ada", project_id="project-1"
    )
    block = await evidence.for_context_block(
        "44444444-4444-4444-8444-444444444444", user_name="ada", project_id="project-1"
    )
    forgotten = await evidence.for_message(103, user_name="ada", project_id="project-1")
    kept = await evidence.for_message(101, user_name="ada", project_id="project-1")

    assert messages(supported) == ["101"]
    assert [n.status for n in only_forgotten.nodes] == ["missing"]
    assert messages(block) == ["101"]
    assert [n.status for n in forgotten.nodes] == ["missing"]
    assert messages(kept) == ["101"]
