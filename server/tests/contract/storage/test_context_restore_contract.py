from uuid import uuid4

import pytest

from common.conf.domain_config import (
    DEFAULT_CONTEXT_SECTIONS,
    ContextSectionDefinition,
    DomainConfig,
)
from common.schema.context import (
    AssertionKind,
    ContextBlockRecord,
    ContextRevisionOrigin,
)
from common.schema.settings import EntityResolutionSettings, ExtractionSettings
from core.ingestion.policy import IngestionPolicy
from core.knowledge.context.models import (
    ContextMaterialization,
    ContextRevisionConflictError,
    ContextWindowActiveError,
)
from core.knowledge.context.projection import ContextProjection
from core.knowledge.context.render import context_block_hash, context_document_hash
from core.knowledge.db.readers.project_context_reader import ProjectContextReader
from core.knowledge.db.writers.forget_writer import ERASED_CONTEXT
from core.knowledge.db.writers.project_context_writer import ProjectContextWriter
from core.knowledge.documents.filesystem import ProjectFilesystem

pytestmark = [pytest.mark.storage, pytest.mark.requires_postgres, pytest.mark.no_network]

SCOPE = {"user_name": "ada", "project_id": "project-1"}


def _domain():
    return DomainConfig(version=1, topics=(), entity_types=()).compile()


def _wide_domain():
    # The domain before the user dropped a section.
    return DomainConfig(
        version=1, topics=(), entity_types=(),
        context_sections=(
            *DEFAULT_CONTEXT_SECTIONS, ContextSectionDefinition(key="goals", title="Goals"),
        ),
    ).compile()


def _block(markdown, *, section_key="current_state", supersedes=None):
    return ContextBlockRecord(
        block_id=uuid4(), project_id="project-1", section_key=section_key,
        markdown=markdown, content_hash=context_block_hash(markdown),
        assertion_kind=AssertionKind.AGENT_DERIVED, supersedes_block_id=supersedes,
    )


async def _commit(writer, parent, blocks, *, new, domain=None):
    return await writer.commit_revision(
        **SCOPE, expected_parent_revision_id=parent, window_id=None,
        origin=ContextRevisionOrigin.CONVERSATION, domain_version=1,
        edit_summary="Conversation",
        materialization=ContextMaterialization(
            blocks=tuple(blocks),
            content_hash=context_document_hash(tuple(blocks), domain or _domain()),
            new_block_ids=frozenset(block.block_id for block in new),
        ),
    )


def _policy():
    return IngestionPolicy.capture(
        extraction=ExtractionSettings(),
        entity_resolution=EntityResolutionSettings(),
        compiled_domain=_domain(),
    )


async def _history(real_postgres_client, tmp_path):
    writer = ProjectContextWriter(real_postgres_client)
    reader = ProjectContextReader(real_postgres_client)
    await writer.ensure_context(**SCOPE)
    home = _block("Lives in Boston.")
    tea = _block("Likes green tea.")
    phone = _block("Old phone number.")
    goal = _block("Run a marathon.", section_key="goals")
    kept = _block("Prefers short answers.")
    first = await _commit(
        writer, None, [home, tea, phone, kept, goal],
        new=[home, tea, phone, kept, goal], domain=_wide_domain(),
    )
    moved = _block("Lives in Denver.", supersedes=home.block_id)
    job = _block("Works at a bakery.")
    second = await _commit(writer, first.revision_id, [moved, kept, job], new=[moved, job])
    # The user forgot what they drink, and erasure already ran for the phone.
    await real_postgres_client.execute(
        """INSERT INTO public.project_forget_records (
               forget_id, project_id, user_name, request_message_ids, "values", origin
           ) VALUES (%s, 'project-1', 'ada', '{}', ARRAY['green tea'], 'user')""",
        (uuid4(),),
    )
    await real_postgres_client.execute(
        "UPDATE public.project_context_blocks SET markdown = %s, content_hash = %s"
        " WHERE block_id = %s",
        (ERASED_CONTEXT, context_block_hash(ERASED_CONTEXT), phone.block_id),
    )
    projection = ContextProjection(
        reader=reader, writer=writer, filesystem=ProjectFilesystem(tmp_path / "project-1"),
    )
    await projection.reconcile(**SCOPE, domain=_domain())
    blocks = {"home": home, "tea": tea, "phone": phone, "goal": goal, "kept": kept,
              "moved": moved, "job": job}
    return writer, reader, projection, first, second, blocks


async def test_restore_brings_back_blocks_unchanged_and_leaves_out_what_was_forgotten(
    real_postgres_client, tmp_path,
):
    writer, reader, projection, first, second, b = await _history(real_postgres_client, tmp_path)

    plan = await projection.plan_restore(**SCOPE, domain=_domain(), revision_id=first.revision_id)
    assert plan.current_revision_id == second.revision_id
    assert [block.block_id for block in plan.restored] == [b["home"].block_id]
    assert {block.block_id for block in plan.removed} == {b["moved"].block_id, b["job"].block_id}
    assert plan.kept == 1
    assert {(block.block_id, reason) for block, reason in plan.left_out} == {
        (b["tea"].block_id, "forgotten"),
        (b["phone"].block_id, "erased"),
        (b["goal"].block_id, "section_removed"),
    }

    with pytest.raises(ContextRevisionConflictError):
        await projection.restore_revision(
            **SCOPE, ingestion_policy=_policy(), revision_id=first.revision_id,
            expected_revision_id=first.revision_id,
        )

    restored, _ = await projection.restore_revision(
        **SCOPE, ingestion_policy=_policy(), revision_id=first.revision_id,
        expected_revision_id=second.revision_id,
    )
    assert restored.revision_number == 3
    assert restored.parent_revision_id == second.revision_id
    # The same stored blocks come back, so their sources come with them.
    assert [block for block in restored.blocks] == [b["home"], b["kept"]]
    assert "Lives in Boston." in (tmp_path / "project-1" / "CONTEXT.md").read_text()

    history = await reader.list_revisions(**SCOPE)
    assert [(row["revision_number"], row["change"], row["is_current"]) for row in history] == [
        (3, "restore", True), (2, "conversation", False), (1, "conversation", False),
    ]
    assert history[0]["block_count"] == 2
    assert [row["revision_number"] for row in await reader.list_revisions(
        **SCOPE, limit=1, before_number=3
    )] == [2]

    # A restore is one more revision, so it can be restored away once the
    # memory job finishes its edit window.
    with pytest.raises(ContextWindowActiveError):
        await projection.restore_revision(
            **SCOPE, ingestion_policy=_policy(), revision_id=second.revision_id,
            expected_revision_id=restored.revision_id,
        )
    await real_postgres_client.execute(
        "UPDATE public.project_semantic_windows SET stage = 'completed', completed_at = NOW()"
        " WHERE project_id = 'project-1'"
    )
    again, _ = await projection.restore_revision(
        **SCOPE, ingestion_policy=_policy(), revision_id=second.revision_id,
        expected_revision_id=restored.revision_id,
    )
    assert [block.block_id for block in again.blocks] == [
        b["moved"].block_id, b["kept"].block_id, b["job"].block_id,
    ]
    unchanged, plan = await projection.restore_revision(
        **SCOPE, ingestion_policy=_policy(), revision_id=second.revision_id,
        expected_revision_id=again.revision_id,
    )
    assert unchanged is None and not plan.changes


async def test_history_hides_forgotten_words_and_a_late_forget_stops_the_restore(
    real_postgres_client, tmp_path,
):
    writer, reader, projection, first, second, b = await _history(real_postgres_client, tmp_path)

    reasons = await reader.get_forgotten_block_reasons(
        [block.block_id for block in first.blocks], **SCOPE
    )
    assert reasons == {b["tea"].block_id: "forgotten", b["phone"].block_id: "erased"}
    assert await reader.get_forgotten_block_reasons(
        [b["tea"].block_id], user_name="someone-else", project_id="project-1"
    ) == {}

    # A forget that lands after the plan was made: the commit checks again
    # under the lock and refuses.
    plan = await projection.plan_restore(**SCOPE, domain=_domain(), revision_id=first.revision_id)
    await real_postgres_client.execute(
        """INSERT INTO public.project_forget_records (
               forget_id, project_id, user_name, request_message_ids, "values",
               block_ids, origin
           ) VALUES (%s, 'project-1', 'ada', '{}', '{}', ARRAY[%s]::uuid[], 'user')""",
        (uuid4(), b["home"].block_id),
    )
    with pytest.raises(ContextRevisionConflictError):
        await writer.commit_revision(
            **SCOPE, expected_parent_revision_id=second.revision_id, window_id=None,
            origin=ContextRevisionOrigin.HUMAN_EDIT, domain_version=1,
            edit_summary="Restored revision 1",
            materialization=ContextMaterialization(
                blocks=plan.blocks,
                content_hash=context_document_hash(plan.blocks, _domain()),
                new_block_ids=frozenset(),
                reinstated_block_ids=frozenset(block.block_id for block in plan.restored),
            ),
        )
    current = await reader.get_current_revision(**SCOPE)
    assert current.revision_id == second.revision_id

    # Planned again, the newly forgotten block stays out.
    plan = await projection.plan_restore(**SCOPE, domain=_domain(), revision_id=first.revision_id)
    assert plan.restored == ()
    assert (b["home"], "forgotten") in plan.left_out
