from types import SimpleNamespace

import pytest

from common.schema.agent.community_tools import AAC_SPECIFIC_SCHEMAS
from common.schema.agent.identity import AgentConfig
from common.schema.agent.research import resolve_research_profile
from core.agent.executor import AgentExecutor
from core.agent.run import (
    AAC_DIAGNOSTIC_PROJECT_ID,
    AgentIdentity,
    AgentRun,
    AgentRunLimits,
)
from core.agent.sources.pasted_text import build_pasted_text_candidates


def make_agent_config() -> AgentConfig:
    return AgentConfig(
        id="agent-1",
        name="Researcher",
        persona={
            "attention_bias": "evidence",
            "reasoning_style": "methodical",
            "social_temperament": "calm",
            "communication_signature": "clear",
            "productive_flaw": "overexplains",
        },
    )


def make_run(**overrides) -> AgentRun:
    values = {
        "user_name": "ada",
        "project_id": "project-1",
        "session_id": "session-1",
        "user_query": "What changed?",
        "agent": AgentIdentity(
            config=make_agent_config(),
            name="Researcher",
            persona="Careful and evidence-led",
        ),
        "limits": AgentRunLimits(max_calls=2, max_attempts=2),
        "run_id": "run-1",
    }
    values.update(overrides)
    return AgentRun.open(**values)


@pytest.mark.no_network
def test_agent_run_owns_scope_limits_identity_and_effective_policy():
    run = make_run(
        model="run-model",
        temperature=0.2,
        brain="Use evidence.",
        enabled_tools=["search_knowledge_messages"],
        additional_tool_schemas=[
            next(
                schema
                for schema in AAC_SPECIFIC_SCHEMAS
                if schema["function"]["name"] == "search_community_insights"
            )
        ],
    )

    assert run.user_name == "ada"
    assert run.project_id == "project-1"
    assert run.session_id == "session-1"
    assert run.limits.max_calls == 2
    assert run.agent.config.id == "agent-1"
    assert run.model == "run-model"
    assert run.temperature == 0.2
    assert run.brain == "Use evidence."
    assert run.enabled_tools == ("search_knowledge_messages",)
    assert run.additional_tool_schemas[0]["function"]["name"] == "search_community_insights"
    assert run.tool_runtime.permissions.allowed_tools >= {
        "search_knowledge_messages",
        "request_clarification",
        "submit_answer",
        "search_community_insights",
    }
    with pytest.raises(AttributeError):
        run.limits.max_calls = 4


@pytest.mark.no_network
@pytest.mark.parametrize(
    "user_query",
    [
        "Hey",
        "nice",
        "Nice, go to the next one",
        "go to the next one",
    ],
)
def test_adaptive_briefing_uses_a_narrow_conversational_fast_path(user_query):
    run = make_run(user_query=user_query)

    assert run.project_briefing.mode == "adaptive"
    assert run.project_briefing.initial_reason is None
    assert run.project_briefing.needs_load is False


@pytest.mark.no_network
@pytest.mark.parametrize(
    ("overrides", "expected_reason"),
    [
        (
            {"user_query": "What did we decide about the ingestion project?"},
            "explicit_project_memory_intent",
        ),
        (
            {"user_query": "Explain this architecture."},
            "conservative_default",
        ),
        (
            {"research_profile": resolve_research_profile("research")},
            "research_mode",
        ),
        (
            {"document_selection_context": {"excerpt": "selected passage"}},
            "document_selection",
        ),
        (
            {"limits": AgentRunLimits(project_briefing_mode="always")},
            "always",
        ),
    ],
)
def test_agent_run_freezes_observable_briefing_signals(
    overrides,
    expected_reason,
):
    run = make_run(**overrides)

    assert run.project_briefing.initial_reason == expected_reason
    assert run.project_briefing.requested_reason == expected_reason
    assert run.project_briefing.needs_load is True


@pytest.mark.no_network
def test_adaptive_briefing_allows_one_deferred_transition_and_caches_content():
    run = make_run(user_query="hey")

    assert run.request_project_briefing_transition() is True
    assert run.request_project_briefing_transition() is False
    assert run.project_briefing.transition_count == 1
    assert run.project_briefing.requested_reason == "tool_followup"

    run.record_project_briefing_loaded(
        brief="Project Brief",
        context="Project Context",
        documents_context="- project-notes.md (2KB, 3 chunks)",
        content_token_count=9,
    )
    run.record_project_briefing_loaded(
        brief="later brief",
        context="later context",
        content_token_count=8,
    )

    assert run.project_briefing.loaded is True
    assert run.project_briefing.load_count == 1
    assert run.project_briefing.brief == "Project Brief"
    assert run.project_briefing.context == "Project Context"
    assert run.project_briefing.documents_context == "- project-notes.md (2KB, 3 chunks)"
    assert run.project_briefing.content_token_count == 9

    run.release()

    assert run.project_briefing.brief == ""
    assert run.project_briefing.context == ""
    assert run.project_briefing.documents_context == ""


@pytest.mark.no_network
def test_agent_run_rejects_unregistered_additional_tool_schema():
    with pytest.raises(ValueError, match="no registered implementation"):
        make_run(
            additional_tool_schemas=[
                {
                    "type": "function",
                    "function": {
                        "name": "client_tool",
                        "capability": "read",
                        "parameters": {"type": "object"},
                    },
                }
            ]
        )


@pytest.mark.no_network
def test_research_profile_scales_existing_run_budget_without_new_executor():
    profile = resolve_research_profile("deep_research")
    limits = AgentRunLimits(
        max_calls=4,
        max_attempts=5,
        max_accumulated_web_discoveries=6,
        max_accumulated_web_reads=5,
        tool_limits=(("search_knowledge_messages", 2),),
    )
    scaled = limits.for_research_profile(profile)
    run = make_run(
        limits=scaled,
        research_profile=profile,
    )

    assert run.research_profile.mode == "deep_research"
    assert run.limits.max_calls == 12
    assert run.limits.max_attempts == 15
    assert run.limits.max_accumulated_web_discoveries == 18
    assert run.limits.max_accumulated_web_reads == 15
    assert run.limits.get_tool_limit("search_knowledge_messages") == 6


@pytest.mark.no_network
def test_agent_run_enforces_attempt_and_tool_call_invariants():
    run = make_run()

    assert run.begin_attempt() is True
    assert run.begin_attempt() is True
    assert run.begin_attempt() is False
    assert run.can_call_tool("search_knowledge_messages", {"query": "Ada"})

    run.record_tool_call("search_knowledge_messages", {"query": "Ada"})

    assert run.call_count == 1
    assert not run.can_call_tool("search_knowledge_messages", {"query": "Ada"})
    with pytest.raises(ValueError, match="not permitted"):
        run.record_tool_call("search_knowledge_messages", {"query": "Ada"})


@pytest.mark.no_network
def test_agent_run_distinguishes_grounded_evidence_from_actions_and_validates_input():
    run = make_run()

    run.notebook.apply("edit_agent_brain", {"data": {"success": True}})

    assert run.has_any() is True
    assert run.has_grounded_investigation_evidence() is False

    run.notebook.apply(
        "search_knowledge_messages",
        {"data": [{"id": "message-1", "message": "Grounded evidence."}]},
    )

    assert run.has_grounded_investigation_evidence() is True

    pasted_candidates = build_pasted_text_candidates(
        project_id="project-1",
        session_id="session-1",
        source_message_id=1,
        message_content="Use this:\n```text\nSource-backed detail.\n```",
        agent_run_id="run-2",
    )
    sourced_run = make_run(
        run_id="run-2",
        initial_source_candidates=pasted_candidates,
    )

    assert sourced_run.has_grounded_investigation_evidence() is True
    with pytest.raises(TypeError, match="validated source references"):
        make_run(initial_source_candidates=[object()])


@pytest.mark.no_network
def test_agent_run_deduplicates_identical_source_candidates():
    candidate = build_pasted_text_candidates(
        project_id="project-1",
        session_id="session-1",
        source_message_id=1,
        message_content="Use this:\n```text\nSource-backed detail.\n```",
        agent_run_id="run-2",
    )[0]
    run = make_run(run_id="run-2", initial_source_candidates=[candidate])

    run.record_source(candidate)
    run.record_sources([candidate])

    assert run.source_candidates == [candidate]


@pytest.mark.no_network
def test_agent_run_requires_read_content_after_document_or_web_discovery():
    run = make_run()

    run.notebook.apply(
        "list_project_documents",
        {
            "data": [
                {
                    "document_id": "document-1",
                    "document_name": "brief.md",
                }
            ]
        },
    )
    run.notebook.apply(
        "search_web",
        {
            "data": [
                {
                    "title": "Release notes",
                    "url": "https://example.test/release-notes",
                    "snippet": "A promising discovery snippet.",
                }
            ]
        },
    )

    assert run.has_any() is True
    assert run.has_grounded_investigation_evidence() is False

    run.notebook.apply(
        "read_project_document",
        {
            "data": [
                {
                    "document_id": "document-1",
                    "document_name": "brief.md",
                    "content": "The read passage supports the answer.",
                }
            ]
        },
    )

    assert run.has_grounded_investigation_evidence() is True


@pytest.mark.no_network
def test_research_coverage_requires_each_material_part_to_have_evidence_or_a_gap():
    run = make_run(research_profile=resolve_research_profile("research"))
    assert run.set_research_plan(["What changed?", "Why did it change?"]) is None
    applied = run.accumulate_tool_result(
        "search_knowledge_messages",
        {"data": [{"id": "message-1", "message": "Grounded evidence."}]},
    )
    reference = applied.references[0]

    assert run.validate_research_coverage(
        [
            {
                "subquestion": "What changed?",
                "supporting_references": [reference],
            },
            {
                "subquestion": "Why did it change?",
                "supporting_references": [],
                "unresolved_gap": "The available evidence does not explain why.",
            },
        ]
    ) is None
    assert "needs evidence or an unresolved gap" in run.validate_research_coverage(
        [
            {
                "subquestion": "Why did it change?",
                "supporting_references": [],
            }
        ]
    )

    assert "missing planned subquestions" in run.validate_research_coverage(
        [
            {
                "subquestion": "What changed?",
                "supporting_references": [reference],
            }
        ]
    )


@pytest.mark.no_network
def test_research_coverage_rejects_discovery_only_and_unknown_references():
    run = make_run(research_profile=resolve_research_profile("research"))
    assert run.set_research_plan(["What changed?"]) is None
    discovery = run.accumulate_tool_result(
        "search_web",
        {"data": [{"title": "Result", "url": "https://example.test", "snippet": "Lead"}]},
    ).references[0]

    for reference in (discovery, "message:missing"):
        error = run.validate_research_coverage(
            [
                {
                    "subquestion": "What changed?",
                    "supporting_references": [reference],
                }
            ]
        )
        assert "unknown or discovery-only" in error


@pytest.mark.no_network
def test_research_plan_rejects_invalid_lifecycle_and_question_sets():
    normal = make_run()
    assert "only valid" in normal.set_research_plan(["What changed?"])

    research = make_run(research_profile=resolve_research_profile("research"))
    for invalid in (None, [], [""], ["question"] * 13):
        assert "requires 1-12" in research.set_research_plan(invalid)
    assert "unique" in research.set_research_plan(["Question?", " question? "])
    assert research.set_research_plan(["  What   changed?  "]) is None
    assert research.research_subquestions == ("What changed?",)
    assert "already been set" in research.set_research_plan(["Another question?"])


@pytest.mark.no_network
@pytest.mark.parametrize(
    ("coverage", "expected_error"),
    [
        (None, "requires a plan"),
        ([], "requires 1-12"),
        (["not-an-object"], "must be an object"),
        (
            [{"subquestion": "", "supporting_references": []}],
            "requires a subquestion",
        ),
        (
            [
                {
                    "subquestion": "What changed?",
                    "supporting_references": [],
                    "unresolved_gap": "unknown",
                },
                {
                    "subquestion": " what changed? ",
                    "supporting_references": [],
                    "unresolved_gap": "unknown",
                },
            ],
            "must be unique",
        ),
        (
            [{"subquestion": "What changed?", "supporting_references": "bad"}],
            "must be notebook references",
        ),
    ],
)
def test_research_coverage_rejects_malformed_contracts(coverage, expected_error):
    run = make_run(research_profile=resolve_research_profile("research"))
    if coverage is not None:
        assert run.set_research_plan(["What changed?"]) is None

    assert expected_error in run.validate_research_coverage(coverage)


@pytest.mark.no_network
def test_research_coverage_rejects_questions_outside_frozen_plan():
    run = make_run(research_profile=resolve_research_profile("research"))
    assert run.set_research_plan(["What changed?"]) is None

    error = run.validate_research_coverage(
        [
            {
                "subquestion": question,
                "supporting_references": [],
                "unresolved_gap": "Evidence is unavailable.",
            }
            for question in ("What changed?", "Who approved it?")
        ]
    )

    assert "outside the frozen plan" in error


@pytest.mark.no_network
def test_cosmetically_repeated_empty_query_forces_early_replan():
    run = make_run(
        limits=AgentRunLimits(empty_result_replan_threshold=3),
    )

    assert run.record_empty_result([("search_knowledge_messages", {"query": "Project Alpha?"})]) is False
    assert run.record_empty_result([("search_knowledge_messages", {"query": " project   alpha "})]) is True


@pytest.mark.no_network
def test_deep_research_gap_review_is_due_once_after_grounded_evidence():
    run = make_run(research_profile=resolve_research_profile("deep_research"))

    assert run.needs_deep_research_gap_review() is False
    run.notebook.apply(
        "search_knowledge_messages",
        {"data": [{"id": "message-1", "message": "Grounded evidence."}]},
    )

    assert run.needs_deep_research_gap_review() is True
    assert run.begin_deep_research_gap_review() is True
    assert run.has_completed_deep_research_gap_review() is True
    assert run.deep_research_gap_review_count == 1
    assert run.needs_deep_research_gap_review() is False
    assert run.begin_deep_research_gap_review() is False


@pytest.mark.no_network
def test_agent_run_snapshots_tool_runtime_once_at_construction():
    run = make_run(enabled_tools=["search_knowledge_messages"])
    runtime = run.tool_runtime

    run.enabled_tools = ("search_knowledge_entities",)
    run.additional_tool_schemas = ()

    assert run.tool_runtime is runtime
    assert runtime.permissions.allowed_tools >= {
        "search_knowledge_messages",
        "request_clarification",
        "submit_answer",
    }
    assert "search_knowledge_entities" not in runtime.permissions.allowed_tools


@pytest.mark.no_network
def test_agent_run_opens_aac_scope_without_a_durable_project_audit_owner():
    run = AgentRun.open_aac(
        user_name="ada",
        session_id="aac:discussion-1",
        user_query="Explore a disagreement.",
        agent=AgentIdentity(
            config=make_agent_config(),
            name="Researcher",
            persona="Careful and evidence-led",
        ),
        limits=AgentRunLimits(),
    )

    assert run.project_id == AAC_DIAGNOSTIC_PROJECT_ID
    assert run.tool_runtime.permissions.project_id == AAC_DIAGNOSTIC_PROJECT_ID
    assert run.tool_runtime.permissions.audit_project_id is None


@pytest.mark.no_network
def test_agent_run_records_runtime_diagnostics_and_releases_handles():
    run = make_run()

    run.record_error("temporary failure")
    run.record_usage({"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5})
    run.short_uuid_references["e1"] = "entity-1"

    assert run.consecutive_errors == 1
    assert run.usage["total_tokens"] == 5

    run.release()

    assert run.released is True
    assert run.short_uuid_references == {}
    with pytest.raises(RuntimeError, match="released"):
        run.record_error("should fail")


@pytest.mark.no_network
def test_agent_run_finalization_seals_direct_state_and_rejects_more_work():
    run = make_run()
    run.record_tool_success()

    run.finalize("A concise answer.")

    assert run.final_content == "A concise answer."
    assert run.sealed is True
    with pytest.raises(RuntimeError, match="finalized"):
        run.record_error("too late")


class CompletingLLM:
    agent_model = "architect"
    extraction_model = "librarian"
    small_model = "clerk"

    async def stream_with_tools(self, **_kwargs):
        yield {
            "event": "tool_calls",
            "data": {
                "content": "I have the answer.",
                "calls": [
                    {
                        "name": "submit_answer",
                        "arguments": (
                            '{"content": "Done", "research_coverage": ['
                            '{"subquestion": "What changed?", '
                            '"supporting_references": [], '
                            '"unresolved_gap": "No notebook evidence was needed."}]}'
                        ),
                        "id": "submit-1",
                    }
                ],
            },
        }
        yield {
            "event": "step_completed",
            "data": {
                "usage": {
                    "prompt_tokens": 3,
                    "completion_tokens": 2,
                    "total_tokens": 5,
                    "approximate": False,
                }
            },
        }


class ArtifactCompletingLLM(CompletingLLM):
    async def stream_with_tools(self, **_kwargs):
        yield {
            "event": "tool_calls",
            "data": {
                "content": "I have the answer.",
                "calls": [
                    {
                        "name": "submit_answer",
                        "arguments": (
                            '{"content": "Done", "artifact": '
                            '{"kind": "general", "title": "Saved", '
                            '"blocks": [{"kind": "markdown", "content": "Saved"}]}}'
                        ),
                        "id": "submit-1",
                    }
                ],
            },
        }
        yield {
            "event": "step_completed",
            "data": {
                "usage": {
                    "prompt_tokens": 3,
                    "completion_tokens": 2,
                    "total_tokens": 5,
                    "approximate": False,
                }
            },
        }


@pytest.mark.no_network
async def test_executor_finalizes_an_agent_run():
    run = make_run()
    executor = AgentExecutor(
        run,
        CompletingLLM(),
        SimpleNamespace(document_service=None),
    )

    events = [event async for event in executor.execute()]

    assert events[0]["event"] == "response"
    assert events[0]["data"]["content"] == "Done"
    assert run.final_content == "Done"
    assert run.sealed is True
    assert run.released is True
    # A direct answer with no newly gathered evidence finalizes immediately.
    assert run.usage["total_tokens"] == 5


@pytest.mark.no_network
async def test_research_profile_supplies_default_report_artifact_at_synthesis():
    profile = resolve_research_profile("deep_research")
    run = make_run(
        limits=AgentRunLimits(max_calls=6, max_attempts=6),
        research_profile=profile,
        initial_source_candidates=build_pasted_text_candidates(
            project_id="project-1",
            session_id="session-1",
            source_message_id=1,
            message_content="Use this:\n```text\nGrounded evidence.\n```",
            agent_run_id="run-1",
        ),
    )
    assert run.set_research_plan(["What changed?"]) is None
    executor = AgentExecutor(
        run,
        CompletingLLM(),
        SimpleNamespace(document_service=None),
    )

    events = [event async for event in executor.execute()]

    response = next(event for event in events if event["event"] == "response")
    assert response["data"]["research_mode"] == "deep_research"
    assert response["data"]["artifact"]["kind"] == "research_report"
    assert response["data"]["artifact"]["title"] == "Research report"
    assert run.deep_research_gap_review_count == 1


@pytest.mark.no_network
async def test_model_supplied_artifact_is_preserved_through_final_synthesis():
    run = make_run()
    executor = AgentExecutor(
        run,
        ArtifactCompletingLLM(),
        SimpleNamespace(document_service=None),
    )

    events = [event async for event in executor.execute()]

    response = next(event for event in events if event["event"] == "response")
    assert response["data"]["artifact"]["title"] == "Saved"


@pytest.mark.no_network
async def test_executor_records_only_successful_turn_completion():
    run = make_run()
    completed_agents = []

    async def record_completion(agent_id):
        completed_agents.append(agent_id)

    executor = AgentExecutor(
        run,
        CompletingLLM(),
        SimpleNamespace(document_service=None),
        on_successful_completion=record_completion,
    )

    _ = [event async for event in executor.execute()]

    assert completed_agents == ["agent-1"]


@pytest.mark.no_network
def test_agent_run_can_finish_without_a_final_response():
    run = make_run()

    run.finish_without_response()

    assert run.sealed is True
    assert run.final_content is None
    with pytest.raises(RuntimeError, match="finalized"):
        run.record_error("too late")


@pytest.mark.no_network
def test_a_list_of_links_adds_one_read_and_one_call_per_link():
    limits = AgentRunLimits(
        max_calls=24,
        max_attempts=30,
        max_accumulated_web_reads=24,
        tool_limits=(("read_web_page", 12), ("search_web", 8)),
    )

    grown = limits.with_extra_web_reads(20)

    assert grown.max_calls == 44
    assert grown.max_attempts == 50
    assert grown.max_accumulated_web_reads == 44
    assert grown.get_tool_limit("read_web_page") == 32
    assert grown.get_tool_limit("search_web") == 8
    assert limits.with_extra_web_reads(0) is limits


@pytest.mark.no_network
def test_research_runs_cannot_start_background_jobs():
    def tool_names(run):
        return {schema["function"]["name"] for schema in run.tool_runtime.schemas}

    normal = make_run()
    research = make_run(research_profile=resolve_research_profile("research"))
    chosen = make_run(
        research_profile=resolve_research_profile("deep_research"),
        enabled_tools=["read_web_page", "start_background_task"],
    )

    assert {"start_background_task", "edit_agent_brain", "delete_project_file"} <= tool_names(normal)
    assert not tool_names(research) & {
        "start_background_task", "list_background_tasks", "edit_agent_brain",
        "restore_agent_brain_section", "propose_entity_merge",
        "report_relationship_conflict", "update_project_file",
        "move_project_file", "delete_project_file",
    }
    # Research still reads, and can save its findings.
    assert {"search_web", "read_agent_brain", "create_project_file",
            "append_project_file", "create_project_folder"} <= tool_names(research)
    assert "read_web_page" in tool_names(chosen)
    assert "start_background_task" not in tool_names(chosen)


@pytest.mark.no_network
def test_tools_that_start_or_stop_background_work_are_audited_as_writes():
    # As "read" tools they ran without an audit row.
    from common.schema.agent.tool_contracts import (
        READ_CAPABILITY,
        REVERSIBLE_WRITE_CAPABILITY,
        TOOL_SCHEMAS_BY_NAME,
        get_schema_capability,
    )

    assert {
        name: get_schema_capability(TOOL_SCHEMAS_BY_NAME[name])
        for name in ("start_background_task", "cancel_background_task", "list_background_tasks")
    } == {
        "start_background_task": REVERSIBLE_WRITE_CAPABILITY,
        "cancel_background_task": REVERSIBLE_WRITE_CAPABILITY,
        "list_background_tasks": READ_CAPABILITY,
    }


@pytest.mark.no_network
def test_research_coverage_accepts_the_handles_the_notebook_shows():
    run = make_run(research_profile=resolve_research_profile("research"))
    assert run.set_research_plan(["When is SQLite better?"]) is None
    run.accumulate_tool_result("search_web", {"data": [
        {"title": "Search hit", "url": "https://example.test/hit", "snippet": "A snippet."},
    ]})
    run.accumulate_tool_result("read_web_page", {"data": [{
        "title": "Appropriate Uses For SQLite", "url": "https://www.sqlite.org/whentouse.html",
        "content": "SQLite works well for local storage.", "start_line": 1, "end_line": 1,
        "total_lines": 1, "content_hash": "a" * 64, "source_kind": "web_page",
    }]})
    rendered = run.notebook.render()
    assert "WR1 Appropriate Uses For SQLite" in rendered
    assert "W1 Search hit" in rendered

    def cover(*references):
        return run.validate_research_coverage([
            {"subquestion": "When is SQLite better?", "supporting_references": list(references)},
        ])

    assert cover("WR1") is None
    # Models often echo the handle with its title.
    assert cover("WR1: Appropriate Uses For SQLite") is None
    # A discovery snippet is still not evidence, by handle or otherwise.
    assert "discovery-only" in cover("W1")
    assert "unknown" in cover("WR9")


@pytest.mark.no_network
def test_tool_groups_cover_every_tool_once():
    from common.schema.agent.tool_contracts import TOOL_SCHEMAS
    from common.schema.agent.tool_names import tool_groups

    groups = tool_groups()
    every = {schema["function"]["name"] for schema in TOOL_SCHEMAS}
    assert set().union(*groups.values()) == every
    assert sum(len(names) for names in groups.values()) == len(every)
    assert "search_web" in groups["web"]
    assert "get_ingestion_health" in groups["maintenance"]
    assert "create_project_file" in groups["core"]


@pytest.mark.no_network
def test_core_group_has_no_web_or_maintenance_until_research_adds_web():
    normal = make_run(enabled_tools=["core"])
    research = make_run(
        enabled_tools=["core"], research_profile=resolve_research_profile("research")
    )

    assert "search_knowledge_messages" in normal.enabled_tools
    assert not {"search_web", "read_web_page", "get_engine_health"} & set(normal.enabled_tools)
    assert {"search_web", "search_news", "read_web_page"} <= set(research.enabled_tools)
    assert "start_background_task" not in research.enabled_tools
    assert "get_engine_health" not in research.enabled_tools


@pytest.mark.no_network
def test_groups_and_single_tools_mix():
    run = make_run(enabled_tools=["maintenance", "search_web"])

    assert "get_ingestion_health" in run.enabled_tools
    assert "search_web" in run.enabled_tools
    assert "read_web_page" not in run.enabled_tools


@pytest.mark.no_network
def test_chat_summary_comes_before_recent_turns_in_the_prompt():
    from core.agent.prompt_context import build_user_message

    run = make_run(
        history_summary="- Ada chose SQLite.",
        history=[{"role": "user", "content": "And now?"}],
    )
    message = build_user_message(run)

    assert message.index("- Ada chose SQLite.") < message.index("And now?")
    assert "Earlier in this chat" not in build_user_message(make_run())


@pytest.mark.unit
@pytest.mark.no_network
def test_a_web_tool_or_an_approved_network_command_counts_as_reading_the_web():
    run = make_run()
    assert run.read_web is False

    run.ran_network_command = True
    assert run.read_web is True

    other = make_run()
    other.tool_call_counts["read_web_page"] = 1
    assert other.read_web is True


def _document_candidate(call_id, position, document_id):
    from common.schema.source.references import SourceReferenceCandidate

    return SourceReferenceCandidate.model_validate({
        "project_id": "project-1", "session_id": "session-1",
        "source_kind": "text_document", "document_id": document_id,
        "source_project_id": "project-1", "content_hash": "a" * 64,
        "locator": {"kind": "text_lines", "start_line": 1, "end_line": 1},
        "excerpt": f"text of {document_id}",
        "metadata": {"document_name": f"{document_id}.md"},
        "encounter_kind": "document_search", "agent_run_id": "run-1",
        "tool_call_id": call_id, "result_position": position,
    })


@pytest.mark.unit
@pytest.mark.no_network
def test_an_answer_cites_exactly_the_sources_behind_its_handles():
    run = make_run()
    result = {"data": [
        {"document_id": "doc-a", "content": "Alpha passage.", "document_name": "a.md"},
        {"document_id": "doc-b", "content": "Beta passage.", "document_name": "b.md"},
    ]}
    admission = run.accumulate_tool_result("search_project_documents", result)
    assert [position for position, _ in admission.positions] == [0, 1]
    run.note_admitted_call("search_project_documents", "call-1", {"query": "x"}, admission)
    run.record_sources([
        _document_candidate("call-1", 0, "doc-a"),
        _document_candidate("call-1", 1, "doc-b"),
        _document_candidate("call-unknown", 0, "doc-c"),
    ])
    cited_reference = dict(admission.positions)[1]

    run.note_answer_citations([cited_reference, "Z99"], None, "project_files")

    assert run.cited_references == (cited_reference,)  # unknown handles are dropped
    assert run.question_type == "project_files"
    assert run.cited_call_ids() == {"call-1"}
    assert [source.cited for source in run.sources_with_citations()] == [False, True, False]


@pytest.mark.unit
@pytest.mark.no_network
def test_research_coverage_counts_as_cited_and_a_bad_question_type_is_other():
    run = make_run()
    admission = run.accumulate_tool_result(
        "search_project_documents",
        {"data": [{"document_id": "doc-a", "content": "Alpha.", "document_name": "a.md"}]},
    )
    reference = admission.references[0]

    run.note_answer_citations(
        "not a list",
        [{"subquestion": "q", "supporting_references": [reference]}, "junk"],
        "astrology",
    )

    assert run.cited_references == (reference,)
    assert run.question_type == "other"


@pytest.mark.unit
@pytest.mark.no_network
def test_working_memory_labels_name_the_brain_items_the_answer_followed():
    from core.agent.brain_outcomes import derive_outcome

    run = make_run()
    admission = run.accumulate_tool_result(
        "search_project_documents",
        {"data": [{"document_id": "doc-a", "content": "Alpha.", "document_name": "a.md"}]},
    )
    run.note_admitted_call("search_project_documents", "call-1", {}, admission)
    run.brain_items_shown = ["item-1", "item-2", "item-3"]
    run.brain_handles = {"BR1": "item-1", "BR2": "item-2", "BR3": "item-3"}

    run.note_answer_citations(
        [admission.references[0], " br3 ", "BR1", "BR1", "BR9"],
        [{"subquestion": "q", "supporting_references": ["BR3"]}],
        "project_files",
    )

    assert run.brain_items_used == ("item-3", "item-1")
    # Brain labels are not notebook evidence.
    assert run.cited_references == (admission.references[0],)
    outcome = derive_outcome(run)
    assert outcome.shown_item_ids == ["item-1", "item-2", "item-3"]
    assert outcome.used_item_ids == ["item-3", "item-1"]


@pytest.mark.unit
@pytest.mark.no_network
def test_a_call_without_item_positions_is_cited_as_a_whole():
    from core.agent.notebook import NotebookApplyResult

    run = make_run()
    run.note_admitted_call(
        "grep_project_files", "call-1", {}, NotebookApplyResult(True, ("action:1",))
    )
    run.record_sources([_document_candidate("call-1", 0, "doc-a")])
    run.cited_references = ("action:1",)

    assert [source.cited for source in run.sources_with_citations()] == [True]


def _admit_like_the_executor(run, tool, call_id, result):
    """Admit a tool result and capture its sources, as the executor does."""

    from core.agent.sources.tool_results import capture_tool_source_candidates

    admission = run.accumulate_tool_result(tool, result)
    run.note_admitted_call(tool, call_id, {}, admission)
    run.record_sources(capture_tool_source_candidates(
        run, SimpleNamespace(name=tool, call_id=call_id), result
    ))
    return admission


def _catalogued(path):
    return {"document_id": f"doc-{path}", "project_id": "project-1", "relative_path": path}


@pytest.mark.unit
@pytest.mark.no_network
def test_a_grep_match_file_passage_or_command_output_can_be_cited_by_its_handle():
    from core.agent.notebook_renderer import rendered_handles
    from core.agent.tools.commands import _with_output_source
    from core.agent.tools.workspace import _file_source_context

    run = make_run()

    def match(path, line, text):
        return {"path": path, "line": line, "text": text, "source_context":
                _file_source_context(_catalogued(path), excerpt=text,
                                     content_hash="b" * 64, start_line=line, end_line=line)}

    grep = {"data": {"matches": [
        match("app/a.py", 3, "def alpha():"),
        {"path": "build/out.js", "line": 9, "text": "alpha()"},  # not catalogued
        match("app/b.py", 7, "alpha()  # the call"),
    ]}}
    read = {"data": {
        "relative_path": "app/c.py", "content": "x = 1\ny = 2\n",
        "content_hash": "c" * 64, "start_line": 4, "end_line": 5, "total_lines": 5,
        "source_context": _file_source_context(
            _catalogued("app/c.py"), excerpt="x = 1\ny = 2\n", content_hash="c" * 64,
            start_line=4, end_line=5),
    }}
    command = {"data": _with_output_source(
        {"exit_code": 1, "stdout": "", "stderr": "1 failed"},
        command="pytest -q", network=False, workspace="app",
    )}

    grep_admission = _admit_like_the_executor(run, "grep_project_files", "call-1", grep)
    _admit_like_the_executor(run, "read_project_file", "call-2", read)
    _admit_like_the_executor(run, "run_workspace_command", "call-3", command)

    # Matches sit after the result itself; the uncatalogued one is no source.
    assert [position for position, _ in grep_admission.positions] == [1, 3]
    handles = rendered_handles(run.notebook)
    assert {"FL1", "FL2", "FL3", "CMD1"} <= set(handles)
    rendered = run.notebook.render()
    assert "FL2 app/b.py [lines 7-7]: alpha()  # the call" in rendered
    assert "CMD1 `pytest -q` in app:" in rendered and "1 failed" in rendered
    assert "build/out.js" not in rendered

    run.note_answer_citations(["FL2", "CMD1"], None, "project_files")

    cited = {
        (source.tool_call_id, source.result_position)
        for source in run.sources_with_citations() if source.cited
    }
    assert cited == {("call-1", 3), ("call-3", 0)}
    assert run.cited_call_ids() == {"call-1", "call-3"}


@pytest.mark.unit
@pytest.mark.no_network
def test_a_file_read_held_in_the_notebook_is_not_shown_twice_in_the_prompt():
    from core.agent.prompt_context import build_user_message
    from core.agent.tools.workspace import _file_source_context

    run = make_run()
    content = "SECRET_LINE = 42\n"
    passage = {
        "relative_path": "app/c.py", "content": content, "content_hash": "c" * 64,
        "start_line": 1, "end_line": 1, "total_lines": 80, "truncated": True,
    }
    held = {"data": {**passage, "source_context": _file_source_context(
        _catalogued("app/c.py"), excerpt=content, content_hash="c" * 64,
        start_line=1, end_line=1)}}
    run.accumulate_tool_result("read_project_file", held)

    message = build_user_message(
        run, [{"tool": "read_project_file", "result": {"data": passage}}]
    )

    assert message.count("SECRET_LINE") == 1  # only in the notebook
    assert "Read app/c.py lines 1-1 of 80. More follows" in message

    # A file the catalog leaves out has no notebook entry, so it is shown.
    other = make_run()
    other.accumulate_tool_result("read_project_file", {"data": passage})
    message = build_user_message(
        other, [{"tool": "read_project_file", "result": {"data": passage}}]
    )
    assert message.count("SECRET_LINE") == 1 and not other.notebook.has_any()


@pytest.mark.unit
@pytest.mark.no_network
def test_a_search_s_learned_rewording_is_tied_to_its_call_when_admitted():
    from core.agent.notebook import NotebookApplyResult

    run = make_run()
    run.pending_vocabulary = [
        ("search_episodes", "the DB", "db -> postgres"),
        ("search_episodes", "other query", "x -> y"),
    ]

    run.note_admitted_call(
        "search_episodes", "call-1", {"query": "the DB"}, NotebookApplyResult(False)
    )

    assert run.vocabulary_applied == [("call-1", "db -> postgres")]
    assert run.pending_vocabulary == [("search_episodes", "other query", "x -> y")]
