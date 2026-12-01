from uuid import uuid4

import pytest

from core.knowledge.db.readers.evidence_traversal_reader import EvidenceTraversalReader
from core.knowledge.evidence_service import EvidenceService

_HASH = "a" * 64


async def _revision(client, revision_id, number, origin, parent=None):
    await client.execute(
        "INSERT INTO public.project_context_revisions (revision_id, project_id, "
        "revision_number, parent_revision_id, origin, domain_version, content_hash) "
        "VALUES (%s, 'p1', %s, %s, %s, 1, %s)",
        (revision_id, number, parent, origin, _HASH),
    )


async def _block(client, block_id, assertion_kind, revisions):
    await client.execute(
        "INSERT INTO public.project_context_blocks (block_id, project_id, section_key, "
        "markdown, content_hash, assertion_kind) VALUES (%s, 'p1', 'notes', %s, %s, %s)",
        (block_id, f"A {assertion_kind} block.", _HASH, assertion_kind),
    )
    for revision_id, ordinal in revisions:
        await client.execute(
            "INSERT INTO public.project_context_revision_blocks "
            "(revision_id, project_id, block_id, ordinal) VALUES (%s, 'p1', %s, %s)",
            (revision_id, block_id, ordinal),
        )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_hand_written_block_points_at_the_edit_that_introduced_it(
    real_postgres_client,
):
    client = real_postgres_client
    await client.execute(
        "INSERT INTO public.projects (project_id, user_name, name, domain_config) "
        "VALUES ('p1', 'ada', 'P1', '{}'::jsonb)"
    )
    edit, later = uuid4(), uuid4()
    await _revision(client, edit, 1, "human_edit")
    await _revision(client, later, 2, "conversation", parent=edit)
    human, derived = uuid4(), uuid4()
    # The hand-written block survives into the later revision too.
    await _block(client, human, "human_asserted", [(edit, 0), (later, 0)])
    await _block(client, derived, "agent_derived", [(later, 1)])
    service = EvidenceService(EvidenceTraversalReader(client))

    written = await service.for_context_block(human, user_name="ada", project_id="p1")
    unsupported = await service.for_context_block(derived, user_name="ada", project_id="p1")
    other_user = await service.for_context_block(human, user_name="bob", project_id="p1")

    revisions = [node for node in written.nodes if node.pointer.kind == "context_revision"]
    assert [node.pointer.identifier for node in revisions] == [str(edit)]
    assert revisions[0].label == "Written by the user in Context revision 1"
    assert revisions[0].timestamp_ms > 0
    assert [(edge.source.identifier, edge.target.identifier) for edge in written.edges] == [
        (str(edit), str(human))
    ]
    assert not any(node.pointer.kind == "context_revision" for node in unsupported.nodes)
    assert unsupported.edges == ()
    assert [node.status for node in other_user.nodes] == ["missing"]
