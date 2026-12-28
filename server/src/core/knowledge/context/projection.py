"""Controlled ``CONTEXT.md`` projection and user-edit importer."""

from __future__ import annotations

import asyncio
import hashlib
import re
from dataclasses import dataclass
from enum import Enum
from uuid import UUID, uuid4

from loguru import logger

from common.conf.domain_config import CompiledDomain
from common.schema.context import (
    AssertionKind,
    ContextBlockRecord,
    ContextRevisionOrigin,
    ContextRevisionRecord,
    ContextSnapshot,
)
from common.schema.semantic_window import (
    SemanticWindowOrigin,
    SemanticWindowRecord,
    SemanticWindowStage,
)
from core.ingestion.policy import IngestionPolicy
from core.knowledge.context.models import (
    ContextMaterialization,
    ContextProjectionConflictError,
    ContextRevisionConflictError,
    ContextUserEditSynchronizationError,
)
from core.knowledge.context.render import (
    _BLOCK_MARKER_PREFIX,
    _BLOCK_MARKER_SUFFIX,
    _impact_with_current_neighbors,
    _ordered_blocks,
    context_block_hash,
    context_document_hash,
    normalize_block_markdown,
    render_context_markdown,
)
from core.knowledge.db.readers.project_context_reader import ProjectContextReader
from core.knowledge.db.writers.project_context_writer import ProjectContextWriter
from core.knowledge.documents.filesystem import (
    ProjectFilesystem,
    ProjectFilesystemConflictError,
)
from core.project.project_files import CONTEXT_FILE_PATH

_MARKER = re.compile(
    rf"^{re.escape(_BLOCK_MARKER_PREFIX)}([0-9a-fA-F-]{{36}}){re.escape(_BLOCK_MARKER_SUFFIX)}$"
)
_PARAGRAPH_BOUNDARY = re.compile(r"\n[ \t]*\n+")


@dataclass(frozen=True, slots=True)
class ContextProjectionResult:
    """The outcome of projecting or accepting one Context file change."""

    snapshot: ContextSnapshot | None
    changed: bool
    reconciliation_window_id: UUID | None = None


class ContextSynchronizationStatus(str, Enum):
    """Whether Context synchronization permits new conversation admission."""

    SYNCED = "synced"
    PROJECTION_PENDING = "projection_pending"
    USER_EDIT_BLOCKED = "user_edit_blocked"


@dataclass(frozen=True, slots=True)
class ContextSynchronizationOutcome:
    """Processor-facing result of one Context synchronization attempt."""

    status: ContextSynchronizationStatus
    projection: ContextProjectionResult | None = None

    @property
    def allows_semantic_admission(self) -> bool:
        return self.status is not ContextSynchronizationStatus.USER_EDIT_BLOCKED


@dataclass(frozen=True, slots=True)
class _ParsedBlock:
    section_key: str
    markdown: str
    marker_block_id: UUID | None


@dataclass(frozen=True, slots=True)
class ContextRestorePlan:
    """What restoring an earlier Context revision would change.

    ``restored`` are the target's blocks that come back, ``removed`` the
    current blocks the target lacks, and ``kept`` how many target blocks are
    current already. ``left_out`` are target blocks that stay out, each with
    why: ``forgotten`` or ``erased`` (a forget covers it) or
    ``section_removed`` (the active domain no longer has its section).
    """

    current_revision_id: UUID | None
    target: ContextRevisionRecord
    blocks: tuple[ContextBlockRecord, ...]
    restored: tuple[ContextBlockRecord, ...]
    removed: tuple[ContextBlockRecord, ...]
    kept: int
    left_out: tuple[tuple[ContextBlockRecord, str], ...]

    @property
    def changes(self) -> bool:
        return bool(self.restored or self.removed)


class ContextProjection:
    """One project-local controlled Context file boundary.

    The database snapshot is authoritative.  File writes are atomic through the
    existing filesystem precondition, while a database commit intentionally
    survives a later filesystem failure and is repaired by ``reconcile``.
    """

    def __init__(
        self,
        *,
        reader: ProjectContextReader,
        writer: ProjectContextWriter,
        filesystem: ProjectFilesystem,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._filesystem = filesystem

    async def change_user_note(
        self,
        *,
        user_name: str,
        project_id: str,
        ingestion_policy: IngestionPolicy,
        expected_revision_id: UUID | None,
        operation: str,
        block_id: UUID | None = None,
        section_key: str | None = None,
        markdown: str | None = None,
    ) -> ContextSnapshot:
        """Commit one versioned human note, then repair its Context projection."""
        if operation not in {"add", "replace", "delete"}:
            raise ValueError("unsupported user note operation")
        if operation == "add" and block_id is not None:
            raise ValueError("new user notes cannot specify a block ID")
        if operation != "add" and block_id is None:
            raise ValueError("user note block ID is required")
        domain = ingestion_policy.domain
        if operation != "delete":
            if section_key not in domain.context_section_by_key:
                raise ValueError("user note section is not configured")
            markdown = normalize_block_markdown(markdown)

        await self._writer.ensure_context(user_name=user_name, project_id=project_id)
        revision = await self._reader.get_current_revision(
            user_name=user_name, project_id=project_id
        )
        current_id = revision.revision_id if revision else None
        if current_id != expected_revision_id:
            raise ContextRevisionConflictError("Context changed before the note edit")
        snapshot = (
            await self._reader.get_snapshot(
                current_id, user_name=user_name, project_id=project_id
            ) if current_id else None
        )
        if current_id is None and self._read_file_or_none() is not None:
            raise ContextProjectionConflictError(
                "CONTEXT.md must be synchronized before adding user notes"
            )
        # Resolve any known stale projection and reject unimported local edits
        # before committing another authoritative revision.
        await self.reconcile(
            user_name=user_name, project_id=project_id, domain=domain
        )
        existing = None
        parsed = []
        for block in snapshot.blocks if snapshot else ():
            if block.block_id == block_id:
                existing = block
                if operation == "delete":
                    continue
                parsed.append(_ParsedBlock(section_key, markdown, block.block_id))
            else:
                parsed.append(_ParsedBlock(
                    block.section_key, normalize_block_markdown(block.markdown),
                    block.block_id,
                ))
        if operation != "add" and (
            existing is None or existing.assertion_kind is not AssertionKind.HUMAN_ASSERTED
        ):
            raise FileNotFoundError("User note not found")
        if operation == "add":
            parsed.append(_ParsedBlock(section_key, markdown, None))
        materialization = _materialize_human_edit(snapshot, parsed, domain, project_id)
        if materialization is None:
            return snapshot
        window = SemanticWindowRecord(
            window_id=uuid4(), user_name=user_name, project_id=project_id,
            origin=SemanticWindowOrigin.HUMAN_EDIT,
            stage=SemanticWindowStage.CONTEXT_COMMITTED,
            domain_version=domain.version,
            policy_snapshot={
                "kind": "context_user_note",
                "compiled_domain": domain.to_dict(),
                "ingestion_policy": ingestion_policy.semantic_window_snapshot(),
            },
            source_token_count=0,
            token_estimator="context-user-note",
            token_estimator_version="1",
        )
        committed = await self._writer.commit_revision(
            user_name=user_name, project_id=project_id,
            expected_parent_revision_id=current_id,
            window_id=window.window_id,
            origin=ContextRevisionOrigin.HUMAN_EDIT,
            domain_version=domain.version,
            edit_summary=f"User note {operation}",
            materialization=materialization,
            new_human_edit_window=window,
        )
        await self.reconcile(
            user_name=user_name, project_id=project_id, domain=domain
        )
        return committed

    async def add_user_notes(
        self,
        *,
        user_name: str,
        project_id: str,
        ingestion_policy: IngestionPolicy,
        notes: list[tuple[str, str]],
    ) -> ContextSnapshot | None:
        """Add several user notes, each ``(section_key, markdown)``, as one
        revision, as an import does. Returns None when there are none."""

        domain = ingestion_policy.domain
        new = []
        for section_key, markdown in notes:
            if section_key not in domain.context_section_by_key:
                raise ValueError("user note section is not configured")
            new.append(_ParsedBlock(section_key, normalize_block_markdown(markdown), None))
        if not new:
            return None
        await self._writer.ensure_context(user_name=user_name, project_id=project_id)
        await self.reconcile(user_name=user_name, project_id=project_id, domain=domain)
        revision = await self._reader.get_current_revision(
            user_name=user_name, project_id=project_id
        )
        snapshot = (
            await self._reader.get_snapshot(
                revision.revision_id, user_name=user_name, project_id=project_id
            ) if revision else None
        )
        if revision is None and self._read_file_or_none() is not None:
            raise ContextProjectionConflictError(
                "CONTEXT.md must be synchronized before adding user notes"
            )
        kept = [
            _ParsedBlock(
                block.section_key, normalize_block_markdown(block.markdown), block.block_id
            )
            for block in (snapshot.blocks if snapshot else ())
        ]
        materialization = _materialize_human_edit(snapshot, kept + new, domain, project_id)
        if materialization is None:
            return snapshot
        window = SemanticWindowRecord(
            window_id=uuid4(), user_name=user_name, project_id=project_id,
            origin=SemanticWindowOrigin.HUMAN_EDIT,
            stage=SemanticWindowStage.CONTEXT_COMMITTED,
            domain_version=domain.version,
            policy_snapshot={
                "kind": "context_user_note",
                "compiled_domain": domain.to_dict(),
                "ingestion_policy": ingestion_policy.semantic_window_snapshot(),
            },
            source_token_count=0,
            token_estimator="context-user-note",
            token_estimator_version="1",
        )
        committed = await self._writer.commit_revision(
            user_name=user_name, project_id=project_id,
            expected_parent_revision_id=revision.revision_id if revision else None,
            window_id=window.window_id,
            origin=ContextRevisionOrigin.HUMAN_EDIT,
            domain_version=domain.version,
            edit_summary=f"Imported {len(new)} user notes",
            materialization=materialization,
            new_human_edit_window=window,
        )
        await self.reconcile(user_name=user_name, project_id=project_id, domain=domain)
        return committed

    async def plan_restore(
        self,
        *,
        user_name: str,
        project_id: str,
        domain: CompiledDomain,
        revision_id: UUID,
    ) -> ContextRestorePlan:
        """How current Context would change if it went back to one revision.

        Raises FileNotFoundError when the project has no such revision.
        """

        target = await self._reader.get_snapshot(
            revision_id, user_name=user_name, project_id=project_id
        )
        if target is None:
            raise FileNotFoundError("Context revision not found")
        current_revision = await self._reader.get_current_revision(
            user_name=user_name, project_id=project_id
        )
        current = (
            await self._reader.get_snapshot(
                current_revision.revision_id, user_name=user_name, project_id=project_id
            ) if current_revision else None
        )
        current_ids = {block.block_id for block in current.blocks} if current else set()
        candidates = [block for block in target.blocks if block.block_id not in current_ids]
        reasons = await self._reader.get_forgotten_block_reasons(
            [block.block_id for block in candidates],
            user_name=user_name, project_id=project_id,
        )
        for block in candidates:
            if block.block_id not in reasons and (
                block.section_key not in domain.context_section_by_key
            ):
                reasons[block.block_id] = "section_removed"
        blocks = tuple(block for block in target.blocks if block.block_id not in reasons)
        target_ids = {block.block_id for block in blocks}
        return ContextRestorePlan(
            current_revision_id=current_revision.revision_id if current_revision else None,
            target=ContextRevisionRecord.model_validate(
                target.model_dump(exclude={"blocks"})
            ),
            blocks=blocks,
            restored=tuple(block for block in blocks if block.block_id not in current_ids),
            removed=tuple(
                block for block in (current.blocks if current else ())
                if block.block_id not in target_ids
            ),
            kept=sum(1 for block in blocks if block.block_id in current_ids),
            left_out=tuple(
                (block, reasons[block.block_id])
                for block in target.blocks if block.block_id in reasons
            ),
        )

    async def restore_revision(
        self,
        *,
        user_name: str,
        project_id: str,
        ingestion_policy: IngestionPolicy,
        revision_id: UUID,
        expected_revision_id: UUID | None,
    ) -> tuple[ContextSnapshot | None, ContextRestorePlan]:
        """Make an earlier revision's blocks current again, as a new revision.

        History is not rewritten: the restore is one more human edit, so the
        next memory update builds on it and it can itself be restored away.
        Blocks come back unchanged, with their sources. Forgotten blocks and
        blocks of a section the domain dropped stay out. Returns no snapshot
        when Context already matches.
        """

        domain = ingestion_policy.domain
        await self._writer.ensure_context(user_name=user_name, project_id=project_id)
        plan = await self.plan_restore(
            user_name=user_name, project_id=project_id, domain=domain,
            revision_id=revision_id,
        )
        if plan.current_revision_id != expected_revision_id:
            raise ContextRevisionConflictError("Context changed before the restore")
        # Resolve a known stale projection and reject unimported CONTEXT.md
        # edits before committing another authoritative revision.
        await self.reconcile(user_name=user_name, project_id=project_id, domain=domain)
        if not plan.changes:
            return None, plan
        current = await self._reader.get_snapshot(
            plan.current_revision_id, user_name=user_name, project_id=project_id
        ) if plan.current_revision_id else None
        previous = tuple(current.blocks) if current else ()
        removed_ids = {block.block_id for block in plan.removed}
        restored_ids = {block.block_id for block in plan.restored}
        materialization = ContextMaterialization(
            blocks=plan.blocks,
            content_hash=context_document_hash(plan.blocks, domain),
            new_block_ids=frozenset(),
            reinstated_block_ids=frozenset(restored_ids),
            impacted_block_ids=_impact_with_current_neighbors(
                plan.blocks,
                removed_ids | restored_ids,
                domain,
                absent_neighbors=_deleted_neighbors(previous, removed_ids, domain),
            ),
        )
        window = SemanticWindowRecord(
            window_id=uuid4(), user_name=user_name, project_id=project_id,
            origin=SemanticWindowOrigin.HUMAN_EDIT,
            stage=SemanticWindowStage.CONTEXT_COMMITTED,
            domain_version=domain.version,
            policy_snapshot={
                "kind": "context_restore",
                "restored_revision_id": str(plan.target.revision_id),
                "compiled_domain": domain.to_dict(),
                "ingestion_policy": ingestion_policy.semantic_window_snapshot(),
            },
            source_token_count=0,
            token_estimator="context-restore",
            token_estimator_version="1",
        )
        committed = await self._writer.commit_revision(
            user_name=user_name, project_id=project_id,
            expected_parent_revision_id=plan.current_revision_id,
            window_id=window.window_id,
            origin=ContextRevisionOrigin.HUMAN_EDIT,
            domain_version=domain.version,
            edit_summary=f"Restored revision {plan.target.revision_number}",
            materialization=materialization,
            new_human_edit_window=window,
        )
        await self.reconcile(user_name=user_name, project_id=project_id, domain=domain)
        return committed, plan

    async def remove_forgotten_blocks(
        self,
        *,
        user_name: str,
        project_id: str,
        ingestion_policy: IngestionPolicy,
        block_ids: frozenset[UUID],
    ) -> ContextSnapshot | None:
        """Commit current Context without blocks the user asked to forget.

        Every other block stays as it is. The summary names no forgotten
        words, since erasure only scrubs summaries that quote a value.
        Returns None when none of the blocks is still current.
        """
        domain = ingestion_policy.domain
        await self.reconcile(user_name=user_name, project_id=project_id, domain=domain)
        revision = await self._reader.get_current_revision(
            user_name=user_name, project_id=project_id
        )
        if revision is None:
            return None
        snapshot = await self._reader.get_snapshot(
            revision.revision_id, user_name=user_name, project_id=project_id
        )
        if snapshot is None:
            raise RuntimeError("current Context revision cannot be materialized")
        kept = [
            _ParsedBlock(
                block.section_key, normalize_block_markdown(block.markdown), block.block_id
            )
            for block in snapshot.blocks
            if block.block_id not in block_ids
        ]
        removed = len(snapshot.blocks) - len(kept)
        materialization = _materialize_human_edit(snapshot, kept, domain, project_id)
        if materialization is None:
            return None
        window = SemanticWindowRecord(
            window_id=uuid4(), user_name=user_name, project_id=project_id,
            origin=SemanticWindowOrigin.HUMAN_EDIT,
            stage=SemanticWindowStage.CONTEXT_COMMITTED,
            domain_version=domain.version,
            policy_snapshot={
                "kind": "context_forget",
                "compiled_domain": domain.to_dict(),
                "ingestion_policy": ingestion_policy.semantic_window_snapshot(),
            },
            source_token_count=0,
            token_estimator="context-forget",
            token_estimator_version="1",
        )
        committed = await self._writer.commit_revision(
            user_name=user_name, project_id=project_id,
            expected_parent_revision_id=revision.revision_id,
            window_id=window.window_id,
            origin=ContextRevisionOrigin.HUMAN_EDIT,
            domain_version=domain.version,
            edit_summary=f"Removed {removed} forgotten Context entries",
            materialization=materialization,
            new_human_edit_window=window,
        )
        await self.reconcile(user_name=user_name, project_id=project_id, domain=domain)
        return committed

    async def reconcile(
        self,
        *,
        user_name: str,
        project_id: str,
        domain: CompiledDomain,
    ) -> ContextProjectionResult:
        """Write a missing or known-stale generated projection without erasing edits."""

        state = await self._reader.get_projection_state(
            user_name=user_name,
            project_id=project_id,
        )
        if state is None or state.current_revision_id is None:
            return ContextProjectionResult(snapshot=None, changed=False)
        snapshot = await self._reader.get_snapshot(
            state.current_revision_id,
            user_name=user_name,
            project_id=project_id,
        )
        if snapshot is None:
            raise RuntimeError("current Context revision cannot be materialized")
        generated = render_context_markdown(snapshot, domain)
        generated_hash = _hash(generated.encode("utf-8"))
        current = self._read_file_or_none()
        current_hash = None if current is None else _hash(current)

        if current_hash == generated_hash:
            await self._record_projection_or_conflict(
                user_name=user_name,
                project_id=project_id,
                snapshot=snapshot,
                projection_hash=generated_hash,
            )
            return ContextProjectionResult(snapshot=snapshot, changed=False)
        if (
            current is not None
            and state.projection_revision_id == snapshot.revision_id
            and current_hash != state.projection_hash
        ):
            raise ContextProjectionConflictError(
                "CONTEXT.md has user edits and cannot be overwritten by reconciliation"
            )
        known_stale_hashes = {
            projection_hash
            for projection_hash in (
                state.projection_hash,
                state.projection_pending_hash,
            )
            if projection_hash is not None
        }
        if current is not None and current_hash not in known_stale_hashes:
            raise ContextProjectionConflictError(
                "CONTEXT.md is not a known stale projection and cannot be overwritten"
            )
        await self._write_file(generated.encode("utf-8"), expected_hash=current_hash)
        await self._record_projection_or_conflict(
            user_name=user_name,
            project_id=project_id,
            snapshot=snapshot,
            projection_hash=generated_hash,
        )
        return ContextProjectionResult(snapshot=snapshot, changed=True)

    async def synchronize(
        self,
        *,
        user_name: str,
        project_id: str,
        ingestion_policy: IngestionPolicy,
        allow_user_edit: bool,
    ) -> ContextProjectionResult:
        """Import one recognized local edit or repair the canonical projection.

        The caller serializes this operation with semantic admission.  A user
        edit is accepted only when it is based on the exact projection of the
        current revision; all other non-generated files remain conflicts.
        """

        if not isinstance(ingestion_policy, IngestionPolicy):
            raise TypeError("Context synchronization requires an IngestionPolicy")
        domain = ingestion_policy.domain
        state = None
        try:
            await self._writer.ensure_context(
                user_name=user_name,
                project_id=project_id,
            )
            state = await self._reader.get_projection_state(
                user_name=user_name,
                project_id=project_id,
            )
            if state is None or state.current_revision_id is None:
                if self._read_file_or_none() is None or not allow_user_edit:
                    return ContextProjectionResult(snapshot=None, changed=False)
                return await self._import_detected_user_edit(
                    user_name=user_name,
                    project_id=project_id,
                    ingestion_policy=ingestion_policy,
                )
            snapshot = await self._reader.get_snapshot(
                state.current_revision_id,
                user_name=user_name,
                project_id=project_id,
            )
            if snapshot is None:
                raise RuntimeError("current Context revision cannot be materialized")
            raw = self._read_file_or_none()
            generated_hash = _hash(render_context_markdown(snapshot, domain).encode("utf-8"))
            raw_hash = None if raw is None else _hash(raw)
            if (
                allow_user_edit
                and raw is not None
                and raw_hash != generated_hash
                and state.projection_revision_id == snapshot.revision_id
                and state.projection_hash == generated_hash
            ):
                return await self._import_detected_user_edit(
                    user_name=user_name,
                    project_id=project_id,
                    ingestion_policy=ingestion_policy,
                )
            known_stale_hashes = {
                value
                for value in (state.projection_hash, state.projection_pending_hash)
                if value is not None
            }
            if (
                allow_user_edit
                and raw_hash is not None
                and raw_hash != generated_hash
                and raw_hash not in known_stale_hashes
            ):
                raise ContextUserEditSynchronizationError(
                    "CONTEXT.md contains unresolved user edits based on stale Context"
                )
            return await self.reconcile(
                user_name=user_name,
                project_id=project_id,
                domain=domain,
            )
        except Exception as exc:
            current_state = state
            try:
                current_state = await self._reader.get_projection_state(
                    user_name=user_name,
                    project_id=project_id,
                )
            except Exception:
                pass
            await self._record_projection_failure(
                user_name=user_name,
                project_id=project_id,
                revision_id=(
                    None
                    if current_state is None
                    else current_state.current_revision_id
                ),
                exc=exc,
            )
            raise

    async def _import_detected_user_edit(
        self,
        *,
        user_name: str,
        project_id: str,
        ingestion_policy: IngestionPolicy,
    ) -> ContextProjectionResult:
        """Import a detected human edit while retaining its admission meaning."""

        try:
            return await self.import_user_edit(
                user_name=user_name,
                project_id=project_id,
                ingestion_policy=ingestion_policy,
            )
        except ContextUserEditSynchronizationError:
            raise
        except Exception as exc:
            raise ContextUserEditSynchronizationError(
                "CONTEXT.md user edits could not be safely imported"
            ) from exc

    async def import_user_edit(
        self,
        *,
        user_name: str,
        project_id: str,
        ingestion_policy: IngestionPolicy,
        edit_summary: str = "Imported user edits from CONTEXT.md",
    ) -> ContextProjectionResult:
        """Accept a structured local edit as a human-authored Context revision.

        The file must be based on the current generated projection.  A changed
        snapshot receives an empty-message human-edit semantic window, which is
        the durable downstream reconciliation trigger once that job is enabled.
        """

        if not isinstance(ingestion_policy, IngestionPolicy):
            raise TypeError("Context import requires an IngestionPolicy")
        domain = ingestion_policy.domain
        await self._writer.ensure_context(user_name=user_name, project_id=project_id)
        state = await self._reader.get_projection_state(
            user_name=user_name,
            project_id=project_id,
        )
        if state is None:
            raise RuntimeError("Context root was not created")
        raw = self._read_file_or_none()
        if raw is None:
            return ContextProjectionResult(snapshot=None, changed=False)
        raw_hash = _hash(raw)
        snapshot = None
        if state.current_revision_id is not None:
            snapshot = await self._reader.get_snapshot(
                state.current_revision_id,
                user_name=user_name,
                project_id=project_id,
            )
            if snapshot is None:
                raise RuntimeError("current Context revision cannot be materialized")
            generated_hash = _hash(render_context_markdown(snapshot, domain).encode("utf-8"))
            if (
                state.projection_revision_id != snapshot.revision_id
                or state.projection_hash != generated_hash
            ):
                raise ContextProjectionConflictError(
                    "CONTEXT.md is stale relative to the current Context revision"
                )
            if raw_hash == generated_hash:
                return ContextProjectionResult(snapshot=snapshot, changed=False)

        parsed = _parse_markdown(raw.decode("utf-8"), domain, snapshot)
        materialization = _materialize_human_edit(snapshot, parsed, domain, project_id)
        if materialization is None:
            if snapshot is None:
                return ContextProjectionResult(snapshot=None, changed=False)
            generated = render_context_markdown(snapshot, domain).encode("utf-8")
            await self._write_file(generated, expected_hash=raw_hash)
            await self._record_projection_or_conflict(
                user_name=user_name,
                project_id=project_id,
                snapshot=snapshot,
                projection_hash=_hash(generated),
            )
            return ContextProjectionResult(snapshot=snapshot, changed=True)

        policy_snapshot: dict[str, object] = {
            "kind": "context_file_import",
            "compiled_domain": domain.to_dict(),
        }
        policy_snapshot["ingestion_policy"] = ingestion_policy.semantic_window_snapshot()
        window = SemanticWindowRecord(
            window_id=uuid4(),
            user_name=user_name,
            project_id=project_id,
            origin=SemanticWindowOrigin.HUMAN_EDIT,
            # The importer has already committed the authoritative Context
            # revision in the same database transaction. It therefore skips
            # the conversation-only Episode/Context LLM stages.
            stage=SemanticWindowStage.CONTEXT_COMMITTED,
            domain_version=domain.version,
            policy_snapshot=policy_snapshot,
            source_token_count=0,
            token_estimator="context-file",
            token_estimator_version="1",
        )
        committed = await self._writer.commit_revision(
            user_name=user_name,
            project_id=project_id,
            expected_parent_revision_id=(None if snapshot is None else snapshot.revision_id),
            window_id=window.window_id,
            origin=ContextRevisionOrigin.HUMAN_EDIT,
            domain_version=domain.version,
            edit_summary=edit_summary,
            materialization=materialization,
            new_human_edit_window=window,
            accepted_projection_hash=raw_hash,
        )
        generated = render_context_markdown(committed, domain).encode("utf-8")
        # The DB commit is intentionally not rolled back if this guarded write
        # fails: the accepted source hash lets a later reconciliation repair it
        # without mistaking the already-imported edit for a new mutation.
        await self._write_file(generated, expected_hash=raw_hash)
        await self._record_projection_or_conflict(
            user_name=user_name,
            project_id=project_id,
            snapshot=committed,
            projection_hash=_hash(generated),
        )
        return ContextProjectionResult(
            snapshot=committed,
            changed=True,
            reconciliation_window_id=window.window_id,
        )

    def read_local_file(self) -> tuple[str, str] | None:
        """Return the raw CONTEXT.md text and hash a user reviews before discard."""

        current = self._read_file_or_none()
        if current is None:
            return None
        return current.decode("utf-8", errors="replace"), _hash(current)

    async def discard_local_edits(
        self,
        *,
        user_name: str,
        project_id: str,
        domain: CompiledDomain,
        expected_file_hash: str,
    ) -> str | None:
        """Replace CONTEXT.md with the committed Context, dropping local edits.

        This is the user's way out of an edit that cannot be imported. The
        hash names the exact file content the user chose to discard, so a
        newer unseen edit is never thrown away. The discarded text is returned
        so the caller can show or keep it.
        """

        current = self._read_file_or_none()
        if current is None:
            return None
        if _hash(current) != expected_file_hash:
            raise ContextProjectionConflictError(
                "CONTEXT.md changed since it was reviewed for discard"
            )
        discarded = current.decode("utf-8", errors="replace")
        state = await self._reader.get_projection_state(
            user_name=user_name, project_id=project_id
        )
        if state is None or state.current_revision_id is None:
            try:
                await asyncio.to_thread(
                    self._filesystem.delete_file,
                    CONTEXT_FILE_PATH,
                    expected_content_hash=expected_file_hash,
                )
            except (FileNotFoundError, ProjectFilesystemConflictError) as exc:
                raise ContextProjectionConflictError(
                    "CONTEXT.md changed while its local edits were being discarded"
                ) from exc
            return discarded
        snapshot = await self._reader.get_snapshot(
            state.current_revision_id, user_name=user_name, project_id=project_id
        )
        if snapshot is None:
            raise RuntimeError("current Context revision cannot be materialized")
        generated = render_context_markdown(snapshot, domain).encode("utf-8")
        await self._write_file(generated, expected_hash=expected_file_hash)
        await self._record_projection_or_conflict(
            user_name=user_name,
            project_id=project_id,
            snapshot=snapshot,
            projection_hash=_hash(generated),
        )
        return discarded

    def _read_file_or_none(self) -> bytes | None:
        try:
            return self._filesystem.read_bytes(CONTEXT_FILE_PATH)
        except FileNotFoundError:
            return None

    async def _write_file(self, content: bytes, *, expected_hash: str | None) -> None:
        # In a worker thread: the write waits on the project file lock, and a
        # document save holding that lock needs this event loop to release it.
        # Waiting on the loop froze the server until the lock wait timed out.
        try:
            await asyncio.to_thread(
                self._filesystem.write_bytes,
                CONTEXT_FILE_PATH,
                content,
                overwrite=expected_hash is not None,
                expected_content_hash=expected_hash,
            )
        except (FileExistsError, FileNotFoundError, ProjectFilesystemConflictError) as exc:
            raise ContextProjectionConflictError(
                "CONTEXT.md changed while its projection was being updated"
            ) from exc

    async def _record_projection_or_conflict(
        self,
        *,
        user_name: str,
        project_id: str,
        snapshot: ContextSnapshot,
        projection_hash: str,
    ) -> None:
        if not await self._writer.record_projection(
            user_name=user_name,
            project_id=project_id,
            revision_id=snapshot.revision_id,
            projection_hash=projection_hash,
        ):
            if not await self._writer.record_stale_projection(
                user_name=user_name,
                project_id=project_id,
                revision_id=snapshot.revision_id,
                projection_hash=projection_hash,
            ):
                raise ContextProjectionConflictError(
                    "Context changed while its file projection was being recorded"
                )

    async def _record_projection_failure(
        self,
        *,
        user_name: str,
        project_id: str,
        revision_id: UUID | None,
        exc: Exception,
    ) -> None:
        """Persist a bounded retry diagnostic while preserving the original error."""

        try:
            await self._writer.record_projection_failure(
                user_name=user_name,
                project_id=project_id,
                revision_id=revision_id,
                failure_code=type(exc).__name__,
                failure_summary=str(exc)[:2_000] or type(exc).__name__,
            )
        except Exception as record_exc:
            logger.warning("Context projection failure could not be recorded: {}", record_exc)


def _parse_markdown(
    text: str,
    domain: CompiledDomain,
    snapshot: ContextSnapshot | None,
) -> list[_ParsedBlock]:
    if not isinstance(text, str):
        raise TypeError("CONTEXT.md must be UTF-8 text")
    lines = text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    if not lines or lines[0] != "# Project Context":
        raise ContextProjectionConflictError("CONTEXT.md must start with '# Project Context'")
    section_lines: dict[str, list[str]] = {section.key: [] for section in domain.context_sections}
    section_index = -1
    for line in lines[1:]:
        if line.startswith("## "):
            section_index += 1
            if section_index >= len(domain.context_sections):
                raise ContextProjectionConflictError("CONTEXT.md contains an unknown section")
            expected = f"## {domain.context_sections[section_index].title}"
            if line != expected:
                raise ContextProjectionConflictError(
                    f"CONTEXT.md section must be exactly '{expected}'"
                )
            continue
        if section_index < 0:
            if line.strip():
                raise ContextProjectionConflictError("CONTEXT.md cannot contain content before its first section")
            continue
        section_lines[domain.context_sections[section_index].key].append(line)
    if section_index + 1 != len(domain.context_sections):
        raise ContextProjectionConflictError("CONTEXT.md must contain every configured section in order")

    prior = {} if snapshot is None else {block.block_id: block for block in snapshot.blocks}
    seen_markers: set[UUID] = set()
    parsed: list[_ParsedBlock] = []
    for section in domain.context_sections:
        marker: UUID | None = None
        buffer: list[str] = []
        for line in section_lines[section.key]:
            match = _MARKER.fullmatch(line)
            if match is None:
                buffer.append(line)
                continue
            parsed.extend(
                _parse_segment(section.key, "\n".join(buffer), marker, prior)
            )
            buffer = []
            marker = UUID(match.group(1))
            if marker in seen_markers or marker not in prior:
                raise ContextProjectionConflictError("CONTEXT.md has an unknown or repeated block marker")
            seen_markers.add(marker)
        parsed.extend(_parse_segment(section.key, "\n".join(buffer), marker, prior))
    return parsed


def _parse_segment(
    section_key: str,
    text: str,
    marker: UUID | None,
    prior: dict[UUID, ContextBlockRecord],
) -> list[_ParsedBlock]:
    raw = text.strip()
    if marker is None:
        if not raw:
            return []
        return [
            _ParsedBlock(section_key, normalize_block_markdown(part), None)
            for part in _PARAGRAPH_BOUNDARY.split(raw)
            if part.strip()
        ]
    if not raw:
        raise ContextProjectionConflictError("a Context block marker must precede non-empty Markdown")
    original = normalize_block_markdown(prior[marker].markdown)
    candidate = normalize_block_markdown(raw)
    if candidate == original:
        return [_ParsedBlock(section_key, candidate, marker)]
    prefix = original + "\n\n"
    if candidate.startswith(prefix):
        additions = [
            _ParsedBlock(section_key, normalize_block_markdown(part), None)
            for part in _PARAGRAPH_BOUNDARY.split(candidate[len(prefix) :])
            if part.strip()
        ]
        return [_ParsedBlock(section_key, original, marker), *additions]
    return [_ParsedBlock(section_key, candidate, marker)]


def _materialize_human_edit(
    snapshot: ContextSnapshot | None,
    parsed: list[_ParsedBlock],
    domain: CompiledDomain,
    project_id: str,
) -> ContextMaterialization | None:
    previous = () if snapshot is None else tuple(snapshot.blocks)
    prior = {block.block_id: block for block in previous}
    blocks: list[ContextBlockRecord] = []
    new_ids: set[UUID] = set()
    retained_markers: set[UUID] = set()
    impact: set[UUID] = set()

    for item in parsed:
        if item.marker_block_id is not None:
            original = prior[item.marker_block_id]
            retained_markers.add(original.block_id)
            if (
                original.section_key == item.section_key
                and normalize_block_markdown(original.markdown) == item.markdown
            ):
                blocks.append(original)
                continue
            replacement_id = uuid4()
            blocks.append(
                ContextBlockRecord(
                    block_id=replacement_id,
                    project_id=project_id,
                    section_key=item.section_key,
                    markdown=item.markdown,
                    content_hash=context_block_hash(item.markdown),
                    assertion_kind=AssertionKind.HUMAN_ASSERTED,
                    supersedes_block_id=original.block_id,
                )
            )
            new_ids.add(replacement_id)
            impact.update((original.block_id, replacement_id))
            continue
        block_id = uuid4()
        blocks.append(
            ContextBlockRecord(
                block_id=block_id,
                project_id=project_id,
                section_key=item.section_key,
                markdown=item.markdown,
                content_hash=context_block_hash(item.markdown),
                assertion_kind=AssertionKind.HUMAN_ASSERTED,
            )
        )
        new_ids.add(block_id)
        impact.add(block_id)

    deleted_ids = set(prior) - retained_markers
    impact.update(deleted_ids)
    if (
        tuple(block.block_id for block in blocks) == tuple(block.block_id for block in previous)
        and not new_ids
    ):
        return None
    deleted_neighbors = _deleted_neighbors(previous, deleted_ids, domain)
    return ContextMaterialization(
        blocks=tuple(blocks),
        content_hash=context_document_hash(blocks, domain),
        new_block_ids=frozenset(new_ids),
        impacted_block_ids=_impact_with_current_neighbors(
            blocks,
            impact,
            domain,
            absent_neighbors=deleted_neighbors,
        ),
    )


def _deleted_neighbors(
    previous: tuple[ContextBlockRecord, ...],
    deleted_ids: set[UUID],
    domain: CompiledDomain,
) -> list[tuple[UUID | None, UUID | None]]:
    """For each deleted block, its same-section neighbors before deletion."""

    ordered_previous = _ordered_blocks(previous, domain)
    prior_positions = {
        block.block_id: index for index, block in enumerate(ordered_previous)
    }
    deleted_neighbors: list[tuple[UUID | None, UUID | None]] = []
    for deleted_id in deleted_ids:
        index = prior_positions[deleted_id]
        original = ordered_previous[index]
        before_id = (
            ordered_previous[index - 1].block_id
            if index > 0
            and ordered_previous[index - 1].section_key == original.section_key
            else None
        )
        after_id = (
            ordered_previous[index + 1].block_id
            if index + 1 < len(ordered_previous)
            and ordered_previous[index + 1].section_key == original.section_key
            else None
        )
        deleted_neighbors.append((before_id, after_id))
    return deleted_neighbors


def _hash(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()
