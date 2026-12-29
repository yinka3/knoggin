"""LLM-backed, provenance-validated project Context reconciliation."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import tzinfo
from typing import Any, Protocol, TypeVar
from uuid import UUID

from loguru import logger

from common.conf.domain_config import CompiledDomain
from common.schema.context import (
    AssertionKind,
    ContextAdd,
    ContextBlockRecord,
    ContextDelete,
    ContextEditBase,
    ContextReplace,
    ContextSnapshot,
    ContextSupportKind,
    LLMContextUpdate,
)
from common.schema.episode.models import EpisodeCard
from common.utils.time_utils import local_time, user_zone, zone_name
from core.agent.prompt_budget import token_count
from core.knowledge.context.addition_check import ContextAdditionChecker
from core.knowledge.context.models import ContextBlockSupport, ContextMaterialization
from core.knowledge.context.prompts import get_context_update_prompt
from core.knowledge.context.render import (
    apply_context_edits,
    normalize_block_markdown,
    render_context_model_input,
)

ResponseT = TypeVar("ResponseT")


class StructuredGenerator(Protocol):
    """The one typed model operation needed by the Context updater."""

    async def generate_structured(
        self,
        *,
        response_model: type[ResponseT],
        system: str,
        user: str,
        temperature: float = 1.0,
        model: str | None = None,
    ) -> ResponseT: ...


@dataclass(frozen=True, slots=True)
class ForgetRequest:
    values: tuple[str, ...]
    message_ids: tuple[int, ...]
    block_ids: tuple[UUID, ...] = ()


@dataclass(frozen=True, slots=True)
class ContextUpdateResult:
    """One validated Context update before the caller persists it."""

    materialization: ContextMaterialization | None
    edit_summary: str
    operation_count: int
    # Reasons for model operations that failed validation and were dropped.
    rejected_operations: tuple[str, ...] = ()
    forget_requests: tuple[ForgetRequest, ...] = ()
    # Changes to the user's own notes, which wait for the user to accept.
    note_proposals: tuple["NoteProposal", ...] = ()


@dataclass(frozen=True, slots=True)
class NoteProposal:
    """A chat's change to one of the user's own Context notes, for the user
    to accept or decline. ``markdown`` is None when the chat removes it."""

    block_id: UUID
    section_key: str
    markdown: str | None
    current_markdown: str
    current_hash: str
    messages: tuple[tuple[int, str], ...]


@dataclass(frozen=True, slots=True)
class _MessageEvidence:
    message_id: int
    session_id: str
    role: str
    timestamp_ms: int | None
    exchange_outcome: str | None
    content: str = ""

    @property
    def is_clarification(self) -> bool:
        return self.role == "assistant" and self.exchange_outcome == "clarification"


def _normalized(text: str) -> str:
    return " ".join(text.split()).casefold()


def _require_user_quote(operation, evidence: "_ResolvedEvidence"):
    """Keep a claim marked as the user's only when it quotes words found in a
    cited user message. Citing a user message is not enough: an agent claim
    could otherwise pass as the user's by citing one beside it. A claim that
    fails is kept as agent_derived, which stays out of Knowledge extraction."""

    if getattr(operation, "assertion_kind", None) is not AssertionKind.USER_ASSERTED:
        return operation
    # Models join sentences from several messages, with or without a line
    # break or "...", so each sentence of the quote must be the user's words.
    pieces = [
        _normalized(piece.strip().strip("\"'“”‘’"))
        for piece in re.split(r"\n|\.\.\.|…|(?<=[.!?])\s+", operation.user_quote or "")
    ]
    pieces = [piece for piece in pieces if piece]
    user_texts = [
        _normalized(message.content) for message in evidence.messages if message.role == "user"
    ]
    if pieces and all(any(piece in text for text in user_texts) for piece in pieces):
        return operation
    logger.info("Context claim without a matching user quote kept as agent_derived")
    return operation.model_copy(update={"assertion_kind": AssertionKind.AGENT_DERIVED})


@dataclass(frozen=True, slots=True)
class _SourceEvidence:
    source_ref_id: UUID
    message: _MessageEvidence


@dataclass(frozen=True, slots=True)
class _ResolvedEvidence:
    messages: tuple[_MessageEvidence, ...] = ()
    sources: tuple[_SourceEvidence, ...] = ()


@dataclass(slots=True)
class ContextUpdateBuild:
    """One server-owned local-reference catalog and operation validator."""

    project_id: str
    domain: CompiledDomain
    snapshot: ContextSnapshot | None
    messages: list[dict[str, Any]]
    assistant_source_refs: list[dict[str, Any]]
    budget_tokens: int
    # Episodes from earlier windows, oldest first: background for judging
    # what is recent or repeated. They cannot be cited.
    earlier_episodes: list[EpisodeCard] = field(default_factory=list)
    count_tokens: Callable[[str], int] | None = None
    # The user's clock: sent times and Episode dates are shown on it.
    zone: tzinfo = field(default_factory=user_zone)
    _message_by_handle: dict[str, _MessageEvidence] = field(
        init=False, default_factory=dict
    )
    _source_by_handle: dict[str, _SourceEvidence] = field(
        init=False, default_factory=dict
    )
    _context_block_by_handle: dict[str, ContextBlockRecord] = field(
        init=False, default_factory=dict
    )

    def __post_init__(self) -> None:
        if not isinstance(self.project_id, str) or not self.project_id.strip():
            raise ValueError("Context update requires a project_id")
        if not isinstance(self.domain, CompiledDomain):
            raise TypeError("Context update requires a compiled domain")
        self.messages = [dict(message) for message in self.messages]
        self.assistant_source_refs = [dict(reference) for reference in self.assistant_source_refs]
        self._prepare_context_handles()
        self._prepare_catalog()

    def _prepare_context_handles(self) -> None:
        if self.snapshot is None:
            return
        section_order = {
            section.key: index for index, section in enumerate(self.domain.context_sections)
        }
        ordered = sorted(
            enumerate(self.snapshot.blocks),
            key=lambda item: (section_order.get(item[1].section_key, len(section_order)), item[0]),
        )
        self._context_block_by_handle = {
            f"C{index}": block for index, (_, block) in enumerate(ordered, start=1)
        }

    def _prepare_catalog(self) -> None:
        seen_messages: set[tuple[int, str]] = set()
        for index, raw in enumerate(self.messages, start=1):
            try:
                message = _MessageEvidence(
                    message_id=int(raw["message_id"]),
                    session_id=str(raw["session_id"]).strip(),
                    role=str(raw["role"]),
                    timestamp_ms=(
                        None if raw.get("timestamp_ms") is None else int(raw["timestamp_ms"])
                    ),
                    exchange_outcome=(
                        None
                        if raw.get("exchange_outcome") is None
                        else str(raw["exchange_outcome"])
                    ),
                    content=str(raw.get("content") or ""),
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError("Context window contains malformed message evidence") from exc
            if message.message_id <= 0 or not message.session_id or message.role not in {"user", "assistant"}:
                raise ValueError("Context window contains invalid message evidence")
            key = (message.message_id, message.session_id)
            if key in seen_messages:
                raise ValueError("Context window repeats message evidence")
            seen_messages.add(key)
            self._message_by_handle[f"M{index}"] = message

        message_handles = {
            (item.message_id, item.session_id): handle
            for handle, item in self._message_by_handle.items()
        }
        seen_sources: set[UUID] = set()
        for index, raw in enumerate(self.assistant_source_refs, start=1):
            try:
                source_id = UUID(str(raw["source_ref_id"]))
                key = (int(raw["message_id"]), str(raw["session_id"]).strip())
            except (KeyError, TypeError, ValueError, AttributeError) as exc:
                raise ValueError("Context window contains malformed assistant source evidence") from exc
            parent = self._message_by_handle.get(message_handles.get(key, ""))
            if parent is None or parent.role != "assistant" or source_id in seen_sources:
                raise ValueError("Context source evidence is outside its frozen assistant message")
            seen_sources.add(source_id)
            self._source_by_handle[f"S{index}"] = _SourceEvidence(source_id, parent)

    @property
    def context_blocks(self) -> dict[str, ContextBlockRecord]:
        """Current Context blocks by the C handles the model sees."""

        return dict(self._context_block_by_handle)

    def evidence_brief(self) -> str:
        """Render complete source catalogs without exposing durable identifiers."""

        lines = [
            "CONTEXT SECTIONS (return one of these section_key values):",
            *(f"- {section.key}: {section.title}" for section in self.domain.context_sections),
            "",
            f"CONTEXT SIZE: about {self._context_tokens()} of {self.budget_tokens} tokens",
            f"TIMEZONE: sent times and dates are the user's local time ({zone_name(self.zone)})",
            "",
            "CURRENT CONTEXT:",
            self._current_context_text(),
            "",
            "EARLIER EPISODES (background, oldest first; cannot be cited):",
            *(
                f"- {_episode_date(episode, self.zone)}{' '.join(episode.summary.split())}"
                for episode in self.earlier_episodes
            ),
            *(() if self.earlier_episodes else ("(none)",)),
            "",
            "FROZEN MESSAGES:",
        ]
        for handle, message in self._message_by_handle.items():
            raw = self.messages[int(handle[1:]) - 1]
            source_time = (
                "unknown"
                if message.timestamp_ms is None
                else local_time(message.timestamp_ms, self.zone).strftime(
                    "%Y-%m-%d %H:%M:%S"
                )
            )
            content = str(raw.get("content") or "").strip()
            kind = "clarification_question" if message.is_clarification else "message"
            lines.extend(
                (
                    f"[{handle}] role={message.role} kind={kind} session={message.session_id} sent={source_time}",
                    "<message>",
                    content,
                    "</message>",
                )
            )
        lines.extend(("", "ASSISTANT SOURCES:"))
        if not self._source_by_handle:
            lines.append("(none)")
        for handle, source in self._source_by_handle.items():
            raw = self.assistant_source_refs[int(handle[1:]) - 1]
            parent_handle = next(
                local for local, message in self._message_by_handle.items() if message == source.message
            )
            source_kind = str(raw.get("source_kind") or "source")
            location_hint = str(raw.get("locator") or "")
            excerpt = str(raw.get("excerpt") or "").strip()
            lines.extend(
                (
                    f"[{handle}] owner={parent_handle} kind={source_kind} "
                    f"location_hint={location_hint}",
                    "<source_excerpt>",
                    excerpt,
                    "</source_excerpt>",
                )
            )
        return "\n".join(lines)

    def apply(self, output: LLMContextUpdate) -> ContextUpdateResult:
        """Resolve local evidence, derive block times, and materialize safely."""

        if not isinstance(output, LLMContextUpdate):
            raise TypeError("Context updater requires LLMContextUpdate")
        resolved_operations: list[ContextEditBase] = []
        evidence_by_operation: list[_ResolvedEvidence] = []
        rejected: list[str] = []
        forget_requests = self._resolve_forget(output, rejected)
        forgotten_blocks = {
            block_id for request in forget_requests for block_id in request.block_ids
        }
        proposals: dict[UUID, NoteProposal] = {}
        for operation in output.operations:
            # One invalid model operation must not discard the valid ones or
            # fail the whole window. Trial-apply with the kept operations so
            # the edit rules stay owned by apply_context_edits.
            try:
                operation = self._replace_of_unknown_block_as_add(operation)
                evidence = self._resolve_evidence(operation)
                operation = _require_user_quote(operation, evidence)
                routed = self._route_note_change(
                    operation, evidence, forgotten_blocks, proposals
                )
                if routed is None:
                    continue
                operation = routed
                self._reject_stale_target(operation, evidence)
                resolved = self._with_derived_source_time(operation, evidence)
                apply_context_edits(
                    self.snapshot,
                    [*resolved_operations, resolved],
                    self.domain,
                    project_id=self.project_id,
                )
            except ValueError as exc:
                rejected.append(str(exc))
                continue
            resolved_operations.append(resolved)
            evidence_by_operation.append(evidence)
        note_proposals = tuple(proposals.values())

        materialization = apply_context_edits(
            self.snapshot,
            resolved_operations,
            self.domain,
            project_id=self.project_id,
        )
        if materialization is None:
            return ContextUpdateResult(
                materialization=None,
                edit_summary=output.edit_summary or "No Context changes",
                operation_count=len(output.operations),
                rejected_operations=tuple(rejected),
                forget_requests=forget_requests,
                note_proposals=note_proposals,
            )
        if len(materialization.operation_new_block_ids) != len(resolved_operations):
            raise RuntimeError("Context edit application did not retain operation mapping")
        supports: list[ContextBlockSupport] = []
        for operation, evidence, block_id in zip(
            resolved_operations,
            evidence_by_operation,
            materialization.operation_new_block_ids,
            strict=True,
        ):
            if block_id is None:
                continue
            supports.extend(self._supports_for_operation(block_id, operation, evidence))
        materialization = replace(materialization, supports=tuple(supports))
        return ContextUpdateResult(
            materialization=materialization,
            edit_summary=output.edit_summary or "Updated project Context",
            operation_count=len(output.operations),
            rejected_operations=tuple(rejected),
            forget_requests=forget_requests,
            note_proposals=note_proposals,
        )

    def _replace_of_unknown_block_as_add(self, operation: ContextEditBase) -> ContextEditBase:
        """A replace aimed at a block that does not exist, such as one this
        same update adds, keeps its text as a new block instead of losing it."""

        if (
            isinstance(operation, ContextReplace)
            and operation.target.handle not in self._context_block_by_handle
        ):
            logger.info(
                "Context replace of unknown block {} kept as an addition",
                operation.target.handle,
            )
            return ContextAdd.model_validate(
                operation.model_dump(exclude={"operation", "target"})
            )
        return operation

    def _route_note_change(
        self,
        operation: ContextEditBase,
        evidence: _ResolvedEvidence,
        forgotten_blocks: set[UUID],
        proposals: dict[UUID, NoteProposal],
    ) -> ContextEditBase | None:
        """The user's own notes change only when the user accepts it.

        A change backed by a chat newer than the note becomes a proposal for
        the user. A replace backed only by older chats cannot be updating the
        note, so its text is kept as a new block and the note stays. Returns
        the operation to apply now, or None when nothing is applied.
        """

        if not isinstance(operation, (ContextReplace, ContextDelete)):
            return operation
        note = self._context_block_by_handle.get(operation.target.handle)
        if note is None or note.assertion_kind is not AssertionKind.HUMAN_ASSERTED:
            return operation
        if isinstance(operation, ContextDelete) and note.block_id in forgotten_blocks:
            return None  # the forget request removes it
        evidence_time = self._evidence_source_time(evidence)
        newer = evidence_time is not None and (
            note.source_time_ms is None or evidence_time >= note.source_time_ms
        )
        if not newer:
            if isinstance(operation, ContextDelete):
                raise ValueError("older or untimed evidence cannot remove a user note")
            logger.info("Context replace of a newer user note kept as an addition")
            return ContextAdd.model_validate(
                operation.model_dump(exclude={"operation", "target"})
            )
        markdown = (
            normalize_block_markdown(operation.markdown)
            if isinstance(operation, ContextReplace) else None
        )
        if markdown == normalize_block_markdown(note.markdown) and (
            operation.section_key == note.section_key
        ):
            return None
        if note.block_id in proposals:
            raise ValueError("a user note can have one proposed change per update")
        proposals[note.block_id] = NoteProposal(
            block_id=note.block_id,
            section_key=operation.section_key,
            markdown=markdown,
            current_markdown=note.markdown,
            current_hash=note.content_hash,
            messages=tuple(
                (message.message_id, message.session_id) for message in evidence.messages
            ),
        )
        return None

    def _resolve_forget(
        self, output: LLMContextUpdate, rejected: list[str]
    ) -> tuple[ForgetRequest, ...]:
        """Keep a request only when a user message asked for it and each value
        is quoted from that request or a cited block: the model may say what
        to forget, but only in words the user or their Context already used."""

        requests: dict[tuple[int, ...], ForgetRequest] = {}
        for request in output.forget:
            requesters = [
                self._message_by_handle[reference.handle]
                for reference in request.evidence
                if reference.handle in self._message_by_handle
                and self._message_by_handle[reference.handle].role == "user"
            ]
            blocks = [
                self._context_block_by_handle.get(reference.handle)
                for reference in request.blocks
            ]
            if not requesters:
                rejected.append("only a user message can ask to forget")
                continue
            if any(block is None for block in blocks):
                rejected.append("forget references an unknown Context block")
                continue
            sources = " ".join(
                [message.content for message in requesters]
                + [block.markdown for block in blocks]
            )
            sources = " ".join(sources.split()).casefold()
            if any(value.casefold() not in sources for value in request.values):
                rejected.append("forget values must be quoted from the request or a cited block")
                continue
            message_ids = tuple(sorted({message.message_id for message in requesters}))
            previous = requests.get(message_ids, ForgetRequest((), message_ids))
            requests[message_ids] = ForgetRequest(
                values=tuple(dict.fromkeys((*previous.values, *request.values))),
                message_ids=message_ids,
                block_ids=tuple(dict.fromkeys((*previous.block_ids, *(block.block_id for block in blocks)))),
            )
        return tuple(requests.values())

    def _context_tokens(self) -> int:
        if self.snapshot is None:
            return 0
        return sum(
            token_count(block.markdown, self.count_tokens) for block in self.snapshot.blocks
        )

    def _current_context_text(self) -> str:
        if self.snapshot is None:
            return "(no prior Context revision)"
        return render_context_model_input(self.snapshot, self.domain).rstrip()

    def _resolve_evidence(self, operation: ContextEditBase) -> _ResolvedEvidence:
        messages: list[_MessageEvidence] = []
        sources: list[_SourceEvidence] = []
        for reference in operation.evidence:
            handle = reference.handle
            if handle in self._message_by_handle:
                messages.append(self._message_by_handle[handle])
            elif handle in self._source_by_handle:
                sources.append(self._source_by_handle[handle])
            else:
                raise ValueError(f"Context operation references unknown evidence {handle}")
        resolved = _ResolvedEvidence(
            messages=tuple(dict.fromkeys(messages)),
            sources=tuple(dict.fromkeys(sources)),
        )
        if not resolved.messages and not resolved.sources:
            raise ValueError("Context operation has no resolvable evidence")
        if (
            resolved.messages
            and not resolved.sources
            and all(message.is_clarification for message in resolved.messages)
        ):
            raise ValueError("Clarification questions alone cannot establish Context")
        if isinstance(operation, ContextDelete):
            if not any(message.role == "user" for message in resolved.messages):
                raise ValueError("only a user message can remove Context")
            return resolved
        if operation.assertion_kind is AssertionKind.HUMAN_ASSERTED:
            raise ValueError("the Context model cannot create human_asserted blocks")
        if operation.assertion_kind is AssertionKind.USER_ASSERTED:
            if not any(message.role == "user" for message in resolved.messages):
                raise ValueError("user_asserted Context requires a current user message")
        elif operation.assertion_kind is AssertionKind.SOURCE_GROUNDED:
            if not resolved.sources:
                raise ValueError("source_grounded Context requires an assistant source reference")
        elif operation.assertion_kind is not AssertionKind.AGENT_DERIVED:
            raise ValueError("Context assertion kind is unsupported")
        return resolved

    @staticmethod
    def _evidence_source_time(evidence: _ResolvedEvidence) -> int | None:
        source_times = [
            message.timestamp_ms
            for message in (
                *(message for message in evidence.messages if not message.is_clarification),
                *(source.message for source in evidence.sources),
            )
            if message.timestamp_ms is not None
        ]
        return max(source_times) if source_times else None

    def _reject_stale_target(
        self,
        operation: ContextEditBase,
        evidence: _ResolvedEvidence,
    ) -> None:
        if not isinstance(operation, (ContextReplace, ContextDelete)):
            return
        target = self._context_block_by_handle.get(operation.target.handle)
        if target is None or target.source_time_ms is None:
            return
        evidence_time = self._evidence_source_time(evidence)
        if evidence_time is None or evidence_time < target.source_time_ms:
            raise ValueError("older or untimed evidence cannot replace or delete newer Context")

    @staticmethod
    def _with_derived_source_time(
        operation: ContextEditBase,
        evidence: _ResolvedEvidence,
    ) -> ContextEditBase:
        if isinstance(operation, ContextDelete):
            return operation
        payload = operation.model_dump()
        payload["source_time_ms"] = ContextUpdateBuild._evidence_source_time(evidence)
        if isinstance(operation, ContextAdd):
            return ContextAdd.model_validate(payload)
        if isinstance(operation, ContextReplace):
            return ContextReplace.model_validate(payload)
        raise TypeError("Context operation type is unsupported")

    @staticmethod
    def _supports_for_operation(
        block_id: UUID,
        operation: ContextEditBase,
        evidence: _ResolvedEvidence,
    ) -> list[ContextBlockSupport]:
        selected: list[ContextBlockSupport] = []
        if operation.assertion_kind is AssertionKind.USER_ASSERTED:
            messages = [message for message in evidence.messages if message.role == "user"]
        elif operation.assertion_kind is AssertionKind.SOURCE_GROUNDED:
            messages = []
        else:
            messages = [
                message for message in evidence.messages if not message.is_clarification
            ]
        for message in messages:
            selected.append(
                ContextBlockSupport(
                    block_id=block_id,
                    message_id=message.message_id,
                    session_id=message.session_id,
                    support_kind=(
                        ContextSupportKind.USER_MESSAGE
                        if message.role == "user"
                        else ContextSupportKind.ASSISTANT_MESSAGE
                    ),
                )
            )
        if operation.assertion_kind in {
            AssertionKind.SOURCE_GROUNDED,
            AssertionKind.AGENT_DERIVED,
        }:
            for source in evidence.sources:
                selected.append(
                    ContextBlockSupport(
                        block_id=block_id,
                        message_id=source.message.message_id,
                        session_id=source.message.session_id,
                        support_kind=ContextSupportKind.ASSISTANT_SOURCE,
                        source_ref_id=source.source_ref_id,
                    )
                )
        return list(dict.fromkeys(selected))


def _episode_date(episode: EpisodeCard, zone: tzinfo) -> str:
    when = episode.last_message_at or episode.first_message_at
    return f"{when.astimezone(zone).date().isoformat()}: " if when else ""


class ContextUpdater:
    """Call the Context LLM once, then validate before any durable write."""

    def __init__(
        self,
        *,
        llm: StructuredGenerator | None,
        model: str | None = None,
        addition_checker: ContextAdditionChecker | None = None,
    ) -> None:
        self._llm = llm
        self._model = model
        self._addition_checker = addition_checker

    async def update(
        self,
        *,
        user_name: str,
        project_id: str,
        domain: CompiledDomain,
        snapshot: ContextSnapshot | None,
        messages: list[dict[str, Any]],
        assistant_source_refs: list[dict[str, Any]],
        earlier_episodes: list[EpisodeCard],
        budget_tokens: int,
    ) -> ContextUpdateResult:
        if self._llm is None:
            raise RuntimeError("ContextUpdater requires an LLM")
        build = ContextUpdateBuild(
            project_id=project_id,
            domain=domain,
            snapshot=snapshot,
            messages=messages,
            assistant_source_refs=assistant_source_refs,
            budget_tokens=budget_tokens,
            earlier_episodes=earlier_episodes,
            count_tokens=getattr(self._llm, "count_tokens", None),
        )
        output = await self._llm.generate_structured(
            response_model=LLMContextUpdate,
            system=get_context_update_prompt(user_name),
            user=build.evidence_brief(),
            temperature=0.0,
            model=self._model,
        )
        if self._addition_checker is not None:
            output, _replaced = await self._addition_checker.check(
                user_name=user_name, output=output, blocks=build.context_blocks
            )
        result = build.apply(output)
        for reason in result.rejected_operations:
            logger.warning("Dropped invalid Context operation: {}", reason)
        return result
