from types import SimpleNamespace

import pytest

from common.exceptions import ToolExecutionError
from common.schema.agent.tool_contracts import (
    REVERSIBLE_WRITE_CAPABILITY,
    TOOL_SCHEMAS_BY_NAME,
    get_schema_capability,
    validate_tool_arguments,
)
from common.schema.evidence import (
    EvidenceBundle,
    EvidenceNode,
    EvidencePointer,
    EvidenceSubject,
)
from core.agent.tools.maintenance import MaintenanceTools


async def test_merge_proposal_without_evidence_is_rejected_by_the_service():
    # The tool schema cannot express "one of two lists" (OpenAI rejects
    # top-level anyOf), so the merge service owns this rule.
    from core.knowledge.entity.maintenance_service import EntityMaintenanceService

    service = EntityMaintenanceService(object(), "ada")

    async def ready_preview(**_kwargs):
        return {"state_hash": "a" * 64, "ready": True, "snapshot": {"message_refs": []}}

    service.preview_merge = ready_preview
    with pytest.raises(ValueError, match="at least one merge evidence reference"):
        await service.propose(
            survivor_entity_id=1, retired_entity_id=2, reasoning="same identity",
        )
    schema = TOOL_SCHEMAS_BY_NAME["propose_entity_merge"]
    assert validate_tool_arguments(
        schema, {"primary_id": 1, "duplicate_id": 2, "reasoning": "same identity"}
    ) == []


def test_merge_advisor_schema_requires_two_entity_ids():
    schema = TOOL_SCHEMAS_BY_NAME["advise_entity_merge"]

    assert validate_tool_arguments(schema, {"primary_id": 2})
    assert validate_tool_arguments(
        schema, {"primary_id": 2, "duplicate_id": 3}
    ) == []


class RecordingKnowledgeStore:
    def __init__(self) -> None:
        self.calls = []

    async def get_relationship_observations_evidence(self, observation_ids, **kwargs):
        self.calls.append((tuple(observation_ids), kwargs))
        return tuple(
            EvidenceBundle(
                subject=EvidenceSubject(
                    kind="relationship_observation", identifier=str(observation_id)
                ),
                nodes=(
                    EvidenceNode(
                        pointer=EvidencePointer.for_observation(observation_id),
                        status="active",
                    ),
                ),
                edges=(),
                total_nodes=1,
                total_edges=0,
                state_token=("a" if observation_id == 101 else "b") * 64,
            )
            for observation_id in observation_ids
        )


class MaintenanceHarness(MaintenanceTools):
    def __init__(
        self,
        entity_maintenance_service=None,
        project_maintenance_service=None,
    ) -> None:
        self.user_name = "ada"
        self.project_id = "project-1"
        self.knowledge_store = RecordingKnowledgeStore()
        self.postgres = object()
        self.entity_maintenance_service = entity_maintenance_service
        self.project_maintenance_service = project_maintenance_service


@pytest.mark.no_network
async def test_agent_merge_advice_uses_application_service_without_opening_review():
    class EntityMaintenance:
        def __init__(self):
            self.calls = []

        async def advise_merge(self, **kwargs):
            self.calls.append(kwargs)
            return {"verdict": "uncertain", "model_called": True}

    service = EntityMaintenance()
    result = await MaintenanceHarness(service).advise_entity_merge(2, 3)

    assert result == {"verdict": "uncertain", "model_called": True}
    assert service.calls == [
        {"user_name": "ada", "survivor_entity_id": 2, "retired_entity_id": 3}
    ]


@pytest.mark.no_network
async def test_agent_merge_proposal_uses_injected_application_service():
    class Plan:
        @staticmethod
        def model_dump(*, mode):
            assert mode == "json"
            return {"kind": "entity_merge"}

    class EntityMaintenance:
        def __init__(self):
            self.calls = []

        async def propose(self, **kwargs):
            self.calls.append(kwargs)
            return SimpleNamespace(
                review_id="review-1",
                proposed_plan=Plan(),
                expected_state={"hash": "expected"},
            )

    service = EntityMaintenance()
    tools = MaintenanceHarness(service)

    result = await tools.propose_entity_merge(
        primary_id=2,
        duplicate_id=3,
        reasoning="The cited evidence identifies one entity.",
        evidence_message_ids=[7],
        expected_state_hash="a" * 64,
    )

    assert result["review_id"] == "review-1"
    assert result["policy_result"] == "confirmation_required"
    assert service.calls[0]["survivor_entity_id"] == 2
    assert service.calls[0]["retired_entity_id"] == 3
    assert service.calls[0]["expected_state_hash"] == "a" * 64


@pytest.mark.no_network
async def test_agent_merge_proposal_requires_application_owned_service():
    with pytest.raises(ToolExecutionError, match="Entity maintenance is unavailable"):
        await MaintenanceHarness().propose_entity_merge(
            primary_id=2,
            duplicate_id=3,
            reasoning="The cited evidence identifies one entity.",
        )


@pytest.mark.no_network
async def test_agent_conflict_report_keeps_evidence_immutable_and_opens_review_workflow(
):
    class ProjectMaintenance:
        def __init__(self):
            self.calls = []

        async def record_conflict_detection(self, project_id, **kwargs):
            self.calls.append((project_id, kwargs))
            return SimpleNamespace(
                group=SimpleNamespace(conflict_id="conflict-1", status="open"),
                created=True,
                evidence_added=2,
            )

    service = ProjectMaintenance()
    tools = MaintenanceHarness(project_maintenance_service=service)

    result = await tools.report_relationship_conflict(
        evidence_observation_ids=[101, 104],
        kind="possible_contradiction",
        reasoning="The employment observations conflict for the same period.",
        confidence=0.8,
    )

    assert result["review_id"] == "conflict-1"
    assert result["created"] is True
    assert service.calls == [
        (
            "project-1",
            {
            "origin": "agent_discovery",
            "kind": "possible_contradiction",
            "rationale": "The employment observations conflict for the same period.",
            "confidence": 0.8,
            "evidence_ids": [101, 104],
            "metadata": {"reported_by": "agent"},
            },
        )
    ]
    assert tools.knowledge_store.calls == []


def test_agent_conflict_report_is_a_reversible_write_with_grounded_evidence_contract():
    schema = TOOL_SCHEMAS_BY_NAME["report_relationship_conflict"]

    assert get_schema_capability(schema) == REVERSIBLE_WRITE_CAPABILITY
    assert schema["function"]["parameters"]["required"] == [
        "evidence_observation_ids",
        "kind",
        "reasoning",
        "confidence",
    ]
