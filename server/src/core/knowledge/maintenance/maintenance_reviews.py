"""Typed, durable proposals for semantic knowledge maintenance.

Maintenance reviews are the only workflow envelope used by project and
user-global repair work.  The proposal itself is validated before it reaches
storage; callers never persist model-generated SQL or arbitrary JSON patches.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal, Union
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    field_validator,
    model_validator,
)

from common.schema.evidence import EvidenceBundle, EvidencePointer, EvidenceSnapshot
from core.knowledge.conflict.conflicts import ConflictResolutionKind
from core.knowledge.relationship_advisories import StoredAdvisoryAction

ReviewScope = Literal["project", "user-global"]
ReviewStatus = Literal["open", "applied", "dismissed", "stale"]
InterpretationSource = Literal["observed", "domain", "review"]


class RelationshipInterpretationChange(BaseModel):
    """One in-place observation interpretation change."""

    model_config = ConfigDict(extra="forbid")

    observation_id: int = Field(gt=0)
    expected_relationship_id: str | None = None
    target_relationship_type: str | None = Field(default=None, min_length=1)
    interpretation_source: InterpretationSource

    @field_validator("target_relationship_type")
    @classmethod
    def normalize_type(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = "_".join(value.strip().upper().split())
        if not value:
            raise ValueError("target_relationship_type must not be blank")
        return value


class RelationshipInterpretationPlan(BaseModel):
    """Typed changes to the current interpretation of observations."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["relationship_interpretation"] = "relationship_interpretation"
    changes: list[RelationshipInterpretationChange] = Field(
        min_length=1,
        max_length=512,
    )

    @field_validator("changes")
    @classmethod
    def validate_exclusions(cls, values):
        observation_ids: set[int] = set()
        for change in values:
            if change.observation_id in observation_ids:
                raise ValueError("relationship interpretation observation IDs must be unique")
            observation_ids.add(change.observation_id)
            if (
                change.target_relationship_type is None
                and change.interpretation_source != "review"
            ):
                raise ValueError(
                    "detaching an observation requires interpretation_source='review'"
                )
        return values


class RelationshipDomainChangePlan(BaseModel):
    """A reusable relationship-definition change, separate from evidence repair."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["relationship_domain_change"] = "relationship_domain_change"
    relationship_name: str = Field(min_length=1, max_length=40)
    add_labels: list[str] = Field(default_factory=list, max_length=64)
    source_types: list[str] = Field(default_factory=list, max_length=64)
    target_types: list[str] = Field(default_factory=list, max_length=64)
    symmetric: bool | None = None


class EntityContextChangePlan(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: Literal["entity_context_change"] = "entity_context_change"
    entity_id: int = Field(gt=0)
    project_id: str = Field(min_length=1)
    entity_type: str | None = Field(default=None, min_length=1)
    topic: str | None = Field(default=None, min_length=1)


class IdentityReassignmentPlan(BaseModel):
    """One decision-linked mention to attach to another identity."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["identity_reassignment"] = "identity_reassignment"
    window_id: UUID
    occurrence_key: str = Field(min_length=1, max_length=500)
    source_entity_id: int = Field(gt=0)
    target_entity_id: int | None = Field(default=None, gt=0)
    new_entity_name: str | None = Field(default=None, min_length=1, max_length=200)
    entity_type: str | None = Field(default=None, min_length=1, max_length=200)
    topic: str | None = Field(default=None, min_length=1, max_length=200)
    message_ids: tuple[int, ...] = Field(min_length=1, max_length=72)

    @model_validator(mode="after")
    def validate_target(self):
        if (self.target_entity_id is None) == (self.new_entity_name is None):
            raise ValueError("Choose one existing entity or a new identity")
        if self.target_entity_id == self.source_entity_id:
            raise ValueError("Identity correction must change the entity")
        if self.new_entity_name is not None and (self.entity_type is None or self.topic is None):
            raise ValueError("A new identity needs an entity type and topic")
        if self.target_entity_id is not None and (self.entity_type is not None or self.topic is not None):
            raise ValueError("An existing identity keeps its current project classification")
        if len(set(self.message_ids)) != len(self.message_ids) or any(
            message_id <= 0 for message_id in self.message_ids
        ):
            raise ValueError("Identity correction message IDs must be unique and positive")
        return self


class EntityMergePlan(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: Literal["entity_merge"] = "entity_merge"
    survivor_entity_id: int = Field(gt=0)
    retired_entity_id: int = Field(gt=0)
    context_choices: list["EntityContextMergeChoice"] = Field(default_factory=list)
    frontier_tokens: dict[str, str] = Field(default_factory=dict)
    definition_versions: dict[str, int] = Field(default_factory=dict)
    expected_state_hash: str | None = Field(default=None, min_length=1)

    @field_validator("retired_entity_id")
    @classmethod
    def distinct_entities(cls, value: int, info):
        survivor = info.data.get("survivor_entity_id")
        if survivor is not None and value == survivor:
            raise ValueError("merge entities must be distinct")
        return value


class EntityContextMergeChoice(BaseModel):
    """Explicit replacement for one conflicting project context."""

    model_config = ConfigDict(extra="forbid")

    project_id: str = Field(min_length=1, max_length=200)
    entity_type: str = Field(min_length=1, max_length=200)
    topic: str = Field(min_length=1, max_length=200)


class EntityMergeRollbackPlan(BaseModel):
    """Change-oriented inverse plan for a completed global merge."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["entity_merge_rollback"] = "entity_merge_rollback"
    merge_id: str = Field(min_length=1, max_length=200)
    safe_mutation_ids: list[int] = Field(default_factory=list)
    conflicting_mutation_ids: list[int] = Field(default_factory=list)
    required_decisions: list[str] = Field(default_factory=list)


class ConflictResolutionPlan(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: Literal["conflict_resolution"] = "conflict_resolution"
    conflict_kind: str = Field(min_length=1, max_length=80)
    origin: Literal[
        "background_discovery", "agent_discovery", "user_created"
    ] = "user_created"
    confidence: float | None = Field(default=None, ge=0.0, le=1.0)
    discovery_packet_tokens: int | None = Field(default=None, ge=0)
    supersedes_review_id: str | None = Field(default=None, min_length=1, max_length=200)


class ConflictResolutionInput(BaseModel):
    """The typed user classification accepted when closing a conflict."""

    model_config = ConfigDict(extra="forbid")

    resolution_kind: ConflictResolutionKind
    resolution_note: str | None = Field(default=None, max_length=2_000)
    resolved_by: str = Field(min_length=1, max_length=200)


class ConflictResolutionRecord(ConflictResolutionInput):
    """A durable user classification kept separate from the original proposal."""

    resolved_at: datetime


class RelationshipAdvisoryPlan(BaseModel):
    """Typed decision metadata for an evidence-backed relationship advisory."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["relationship_advisory"] = "relationship_advisory"
    pattern_key: str = Field(min_length=1, max_length=500)
    observed_label: str | None = None
    proposed_relationship_type: str | None = None
    action: StoredAdvisoryAction | None = None
    note: str | None = None


class HypothesisEvaluationPlan(BaseModel):
    """A user-confirmed, evidence-backed ruled-out claim."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["hypothesis_evaluation"] = "hypothesis_evaluation"
    board_id: UUID
    question_id: UUID
    claim_id: UUID
    question: str = Field(min_length=1, max_length=1000)
    claim: str = Field(min_length=1, max_length=2000)
    outcome: Literal["ruled_out"] = "ruled_out"
    scope_description: str = Field(min_length=1, max_length=2000)
    reconsider_if: str = Field(min_length=1, max_length=2000)


class ContextNoteChangePlan(BaseModel):
    """A chat's proposed change to one of the user's own Context notes.

    Accepting it applies the change as the user's own edit; ``markdown`` is
    None when the chat removes the note."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["context_note_change"] = "context_note_change"
    block_id: UUID
    section_key: str = Field(min_length=1, max_length=200)
    markdown: str | None = Field(default=None, min_length=1, max_length=50_000)


CONTEXT_NOTE_CHANGE_KIND = "context_note_change"


MaintenancePlan = Annotated[
    Union[
        ContextNoteChangePlan,
        RelationshipInterpretationPlan,
        RelationshipDomainChangePlan,
        EntityContextChangePlan,
        IdentityReassignmentPlan,
        EntityMergePlan,
        EntityMergeRollbackPlan,
        ConflictResolutionPlan,
        RelationshipAdvisoryPlan,
        HypothesisEvaluationPlan,
    ],
    Field(discriminator="kind"),
]

_PLAN_ADAPTER = TypeAdapter(MaintenancePlan)


def validate_plan(value: MaintenancePlan | dict[str, Any]) -> MaintenancePlan:
    """Validate one of the server-owned maintenance mutation vocabularies."""

    return _PLAN_ADAPTER.validate_python(value)


class MaintenanceReview(BaseModel):
    """A stable proposal/snapshot that can be explicitly applied or dismissed."""

    model_config = ConfigDict(extra="forbid")

    review_id: str = Field(min_length=1, max_length=200)
    user_name: str = Field(min_length=1, max_length=200)
    scope: ReviewScope
    project_id: str | None = None
    kind: str = Field(min_length=1, max_length=80)
    dedupe_key: str | None = Field(default=None, max_length=500)
    evidence_refs: list[EvidencePointer] = Field(default_factory=list, max_length=512)
    evidence_snapshot: EvidenceSnapshot = Field(default_factory=EvidenceSnapshot)
    reasoning: str = Field(min_length=1, max_length=8_000)
    proposed_plan: MaintenancePlan
    expected_state: dict[str, Any] = Field(default_factory=dict)
    status: ReviewStatus = "open"
    created_at: Any | None = None
    resolved_at: Any | None = None

    @field_validator("project_id")
    @classmethod
    def project_required_for_project_scope(cls, value: str | None, info):
        if info.data.get("scope") == "project" and not value:
            raise ValueError("project_id is required for project-scoped reviews")
        return value

    @field_validator("evidence_refs", mode="before")
    @classmethod
    def normalize_evidence_refs(cls, value: Any) -> list[EvidencePointer]:
        return [
            EvidencePointer.for_observation(item)
            if isinstance(item, int) and not isinstance(item, bool)
            else EvidencePointer.model_validate(item)
            for item in (value or [])
        ]

    @field_validator("evidence_snapshot", mode="before")
    @classmethod
    def normalize_evidence_snapshot(cls, value: Any) -> EvidenceSnapshot:
        return EvidenceSnapshot.model_validate(value)

    @field_validator("proposed_plan", mode="before")
    @classmethod
    def normalize_plan(cls, value: Any) -> MaintenancePlan:
        return validate_plan(value)

    def evidence_ids(self, kind: str | None = None) -> tuple[int, ...]:
        refs = self.evidence_refs
        if kind is not None:
            refs = [ref for ref in refs if ref.kind == kind]
        values: list[int] = []
        for ref in refs:
            try:
                value = int(ref.identifier)
            except (TypeError, ValueError):
                continue
            if value > 0:
                values.append(value)
        return tuple(dict.fromkeys(values))


class MaintenanceReviewDetail(BaseModel):
    """Stored review state separated from its current live evidence."""

    model_config = ConfigDict(extra="forbid")

    review: MaintenanceReview
    stored_snapshot: EvidenceSnapshot
    current_evidence: tuple[EvidenceBundle, ...] = ()
    unavailable_pointers: tuple[EvidencePointer, ...] = ()
    evidence_state: Literal["current", "changed", "partially_unavailable"]

def review_from_row(row: dict[str, Any]) -> MaintenanceReview:
    """Hydrate a database row, accepting JSON strings from lightweight fakes."""

    import json

    payload = dict(row)
    for field in ("evidence_refs", "evidence_snapshot", "proposed_plan", "expected_state"):
        value = payload.get(field)
        if isinstance(value, str):
            payload[field] = json.loads(value)
    return MaintenanceReview.model_validate(payload)
