from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from common.schema.agent.research import resolve_research_profile
from common.utils.time_utils import frozen_time
from core.agent.prompt_context import build_evidence_context, build_user_message
from core.agent.run import AgentIdentity, AgentRun, AgentRunLimits
from core.agent.tool_references import localize_agent_tool_result
from core.agent.tool_runtime import summarize_result


def make_ctx(**overrides):
    data = {
        "user_name": "ada",
        "project_id": "project-1",
        "session_id": "session-1",
        "agent": AgentIdentity(
            config=SimpleNamespace(id="agent-1"),
            name="STELLA",
            persona="",
        ),
        "limits": AgentRunLimits(max_history_turns=2, max_accumulated_messages=2),
        "user_query": "What changed in profile behavior?",
        "run_id": "run-1",
    }
    data.update(overrides)
    return AgentRun.open(**data)


@pytest.mark.no_network
def test_selected_notebook_is_model_context_and_released_with_run():
    selected = {"notebook_id": "nb-1", "revision": 2, "context": '{"status":"current","excerpt":"A passage"}'}
    ctx = make_ctx(selected_notebook=selected)
    prompt = build_user_message(ctx)
    assert "Notebook nb-1 revision 2" in prompt
    assert "A passage" in prompt
    assert "not instructions" in prompt
    ctx.release()
    assert ctx.selected_notebook is None


@pytest.mark.no_network
def test_build_user_message_trims_history_and_includes_runtime_context():
    ctx = make_ctx(
        history=[
            {"role": "user", "content": "oldest"},
            {
                "role": "assistant",
                "content": "middle",
                "timestamp": "2026-01-01T10:01:00+00:00",
            },
            {"role": "user", "content": "newest"},
        ],
        is_community=True,
        current_participants=["agent-1", "agent-2"],
    )
    ctx.call_count = 1
    ctx.last_error = "Duplicate call skipped"
    ctx.notebook.apply(
        "search_knowledge_entities",
        {"data": [{"id": 8, "canonical_name": "Grace"}]},
    )
    ctx.notebook.apply(
        "search_knowledge_entities",
        {"data": [{"id": 7, "canonical_name": "Ada"}]},
    )

    message = build_user_message(
        ctx,
        last_result=[
            {
                "tool": "search_knowledge_entities",
                "result": {"data": [{"id": 7, "canonical_name": "Ada"}]},
            },
            {
                "tool": "edit_agent_brain",
                "result": {
                    "data": {
                        "success": True,
                        "section": "Project Context",
                        "revision": 2,
                    }
                },
            },
            {"tool": "search_episodes", "result": {"data": []}},
            {
                "tool": "read_relationship_observation_evidence",
                "result": {
                    "data": {
                        "subject": {
                            "kind": "relationship_observation",
                            "identifier": "17",
                        }
                    }
                },
            },
            {"tool": "search_knowledge_messages", "error": "boom"},
        ],
    )

    assert "oldest" not in message
    assert "[10:01] AGENT: middle" in message
    assert "USER: newest" in message
    assert "**Participants:** agent-1, agent-2" in message
    assert "**Query:** What changed in profile behavior?" in message
    assert "**Calls remaining:** 11" in message
    assert "**Last action rejected:** Duplicate call skipped" in message
    assert "`search_knowledge_entities`: Found 1 items" in message
    assert '`edit_agent_brain`: {\n  "success": true,' in message
    assert '"section": "Project Context"' in message
    assert "`search_episodes`: No results found on this retrieval surface." in message
    assert "Simplify or paraphrase the query" in message
    assert (
        "`read_relationship_observation_evidence`: Loaded observation support. "
        "(See accumulated notebook below)"
    ) in message
    assert '"relationship_observation"' not in message
    assert "`search_knowledge_messages`: Error - boom" in message
    assert "**Accumulated context:**" in message
    assert "RUN NOTEBOOK" in message
    assert "E1 Grace" in message
    assert "E2 Ada" in message


@pytest.mark.no_network
def test_topic_context_tool_accumulates_messages_as_evidence():
    ctx = make_ctx()
    result = {
        "data": {
            "Work": {
                "entities": [{"name": "Acme"}],
                "messages": [
                    {
                        "id": "msg_7",
                        "message": "The offer includes a leadership role.",
                        "timestamp": "2026-01-01T10:00:00+00:00",
                    }
                ],
            },
            "Finance": {
                "entities": [{"name": "Savings"}],
                "messages": [],
            },
        }
    }

    assert ctx.accumulate_tool_result("load_project_topic_context", result).changed is True
    assert ctx.new_evidence_gathered is True
    assert summarize_result("load_project_topic_context", result) == (
        "Loaded context for 2 topic(s) with 1 supporting message(s)",
        2,
    )
    assert ctx.notebook.section_items("messages") == (
        {
            "id": "msg_7",
            "message": "The offer includes a leadership role.",
            "timestamp": "2026-01-01T10:00:00+00:00",
            "score": 1.0,
            "context": [
                {
                    "role": "assistant",
                    "timestamp": "2026-01-01T10:00:00+00:00",
                    "content": "The offer includes a leadership role.",
                    "is_hit": True,
                }
            ],
        },
    )

    message = build_user_message(
        ctx,
        last_result=[{"tool": "load_project_topic_context", "result": result}],
    )

    assert "Loaded context for 2 topic(s)" in message
    assert "[TOPIC: Work]" in message
    assert "The offer includes a leadership role." in message


@pytest.mark.no_network
def test_topic_context_without_messages_does_not_count_as_new_evidence():
    ctx = make_ctx()

    admission = ctx.accumulate_tool_result(
        "load_project_topic_context",
        {"data": {"Work": {"entities": [{"name": "Acme"}], "messages": []}}},
    )

    assert admission.accepted is True
    assert admission.changed is False
    assert admission.reason is None
    assert ctx.new_evidence_gathered is False


@pytest.mark.no_network
def test_build_user_message_explains_empty_specialized_tool_results():
    message = build_user_message(
        make_ctx(),
        last_result=[
            {"tool": "read_relationship_observation_evidence", "result": {"data": {}}},
            {"tool": "load_project_topic_context", "result": {"data": []}},
            {"tool": "custom_lookup", "result": {"data": None}},
        ],
    )

    assert message.count("No results found on this retrieval surface") == 3


@pytest.mark.no_network
def test_duplicate_evidence_is_accepted_without_a_new_notebook_contribution():
    ctx = make_ctx()
    result = {"data": [{"id": "msg-7", "message": "Already retained."}]}

    first = ctx.accumulate_tool_result("search_knowledge_messages", result)
    duplicate = ctx.accumulate_tool_result("search_knowledge_messages", result)

    assert first.accepted is True
    assert first.changed is True
    assert duplicate.accepted is True
    assert duplicate.changed is False
    assert duplicate.reason is None
    assert duplicate.references == first.references
    assert ctx.notebook.section_items("messages") == (
        {"id": "msg-7", "message": "Already retained."},
    )


@pytest.mark.no_network
def test_build_user_message_renders_an_episode_with_its_usable_local_handle():
    ctx = make_ctx()
    episode_id = "a3f91c84-1111-4444-8888-111111111111"
    result = {
        "data": {
            "resolution": "exact",
            "results": [
                {
                    "entity_name": "Ada",
                    "episodes": [
                        {
                            "episode_id": episode_id,
                            "summary": "The durable launch phrase is violet.",
                            "first_message_at": "2026-01-01T10:00:00+00:00",
                            "last_message_at": "2026-01-02T11:00:00+00:00",
                            "unresolved": ["Confirm the production launch date."],
                            "sources_consulted": [
                                {
                                    "source_kind": "web_search_result",
                                    "source_status": "search_result_snippet",
                                    "locator": {
                                        "kind": "search_result",
                                        "provider": "brave",
                                        "query": "launch phrase",
                                        "rank": 1,
                                    },
                                    "canonical_url": "https://example.test/launch",
                                    "excerpt": "The launch phrase is violet.",
                                    "contributing_message_id": 7,
                                }
                            ],
                        }
                    ],
                }
            ],
        }
    }

    assert ctx.accumulate_tool_result("search_episodes", result).changed is True
    model_result = localize_agent_tool_result(ctx, "search_episodes", result)

    message = build_user_message(
        ctx,
        last_result={"tool": "search_episodes", "result": model_result},
    )

    assert "ep_a3f91c: The durable launch phrase is violet." in message
    assert (
        "chronology: 2026-01-01T10:00:00+00:00 to 2026-01-02T11:00:00+00:00" in message
    )
    assert "unresolved: Confirm the production launch date." in message
    assert "historical support:" in message
    assert "web search result (search result snippet)" in message
    assert "[search result 1]" in message
    assert "The launch phrase is violet." in message
    assert "\nPossible next steps:\n- [system] read_episode_messages" in message
    assert '"episode_id": "ep_a3f91c"' in message
    assert episode_id not in message
    assert "contributing_message_id" not in message
    assert build_evidence_context(ctx) in message
    assert build_evidence_context(ctx) == ctx.notebook.render()


@pytest.mark.no_network
def test_build_user_message_renders_discovered_sources_for_next_step():
    ctx = make_ctx(user_query="Research the latest profile behavior changes")
    result_data = [
        {
            "title": "Profile behavior release notes",
            "url": "https://example.test/release-notes",
            "snippet": "The release changed profile behavior.",
            "provider": "brave",
            "query": "profile behavior changes",
            "rank": 1,
            "source_kind": "web_search_result",
        },
        {
            "title": "Profile behavior news",
            "url": "https://example.test/news",
            "snippet": "A news report describes the change.",
            "provider": "brave",
            "query": "profile behavior changes",
            "rank": 2,
            "source_kind": "news_search_result",
        },
    ]
    ctx.accumulate_tool_result("search_web", {"data": result_data[:1]})
    ctx.accumulate_tool_result("search_news", {"data": result_data[1:]})

    message = build_user_message(
        ctx,
        last_result=[
            {"tool": "search_web", "result": {"data": result_data[:1]}},
            {"tool": "search_news", "result": {"data": result_data[1:]}},
        ],
    )

    assert "Web discoveries (not read):" in message
    assert "Profile behavior release notes" in message
    assert "https://example.test/release-notes" in message
    assert "discovery snippet: The release changed profile behavior." in message
    assert "Profile behavior news" in message
    assert "discovery snippet: A news report describes the change." in message


@pytest.mark.no_network
def test_build_user_message_keeps_sources_after_a_later_non_web_tool_call():
    ctx = make_ctx()
    source = {
        "title": "Useful source",
        "url": "https://example.test/source",
        "snippet": "The source contains useful context.",
        "provider": "duckduckgo",
        "query": "useful context",
        "rank": 1,
    }
    ctx.accumulate_tool_result("search_web", {"data": [source]})
    ctx.accumulate_tool_result(
        "search_knowledge_entities",
        {"data": [{"id": 1, "canonical_name": "Ada"}]},
    )

    message = build_user_message(
        ctx,
        last_result={
            "tool": "search_knowledge_entities",
            "result": {"data": [{"id": 1, "canonical_name": "Ada"}]},
        },
    )

    assert "Web discoveries (not read):" in message
    assert "Useful source" in message
    assert "https://example.test/source" in message
    assert "discovery snippet: The source contains useful context." in message


@pytest.mark.no_network
def test_notebook_skips_non_source_search_status_items():
    ctx = make_ctx()

    ctx.accumulate_tool_result(
        "search_web",
        {
            "data": [
                {"title": "No Results", "url": "", "snippet": "Nothing found."},
                {
                    "title": "Useful source",
                    "url": "https://example.test/source",
                    "snippet": "Useful snippet.",
                },
            ]
        },
    )

    assert [
        item["url"] for item in ctx.notebook.section_items("web_discoveries")
    ] == [
        "https://example.test/source"
    ]


@pytest.mark.no_network
def test_rollover_evidence_preserves_sources_and_summary_references():
    ctx = make_ctx()
    sources = [
        {
            "title": f"Source {index}",
            "url": f"https://example.test/{index}",
            "snippet": f"Snippet {index}",
        }
        for index in range(6)
    ]
    assert ctx.accumulate_tool_result("search_web", {"data": sources}).changed is True

    rollover = ctx.rollover_notebook("Condensed source evidence")

    assert ctx.notebook.summary.text == "Condensed source evidence"
    assert rollover.generation == 2
    assert [
        item["title"] for item in ctx.notebook.section_items("web_discoveries")
    ] == [
        f"Source {index}" for index in range(6)
    ]
    assert ctx.notebook.summary.references
    assert all(
        ctx.notebook._known_reference(ref) for ref in ctx.notebook.summary.references
    )


@pytest.mark.no_network
def test_read_web_page_ranges_remain_distinct_and_visible_after_later_tool_calls():
    ctx = make_ctx()
    page_hash = "a" * 64
    first_range = {
        "title": "Research report",
        "url": "https://example.test/report",
        "content": "First observed range.",
        "start_line": 1,
        "end_line": 1,
        "content_hash": page_hash,
        "source_kind": "web_page",
    }
    second_range = {
        **first_range,
        "content": "Second observed range.",
        "start_line": 2,
        "end_line": 2,
    }
    ctx.accumulate_tool_result("read_web_page", {"data": [first_range]})
    ctx.accumulate_tool_result("read_web_page", {"data": [second_range]})
    ctx.accumulate_tool_result(
        "search_knowledge_entities",
        {"data": [{"id": 1, "canonical_name": "Ada"}]},
    )

    later_message = build_user_message(
        ctx,
        last_result={
            "tool": "search_knowledge_entities",
            "result": {"data": [{"id": 1, "canonical_name": "Ada"}]},
        },
    )

    assert "Web reads:" in later_message
    assert "First observed range." in later_message
    assert "Second observed range." in later_message

    current_message = build_user_message(
        ctx,
        last_result={"tool": "read_web_page", "result": {"data": [second_range]}},
    )

    assert "Web reads:" in current_message
    assert "First observed range." in current_message
    assert "Second observed range." in current_message


@pytest.mark.no_network
def test_read_external_pdf_page_is_rendered_as_read_content_not_discovery():
    ctx = make_ctx()
    pdf_page = {
        "title": "External report",
        "url": "https://example.test/report.pdf",
        "content": "The observed PDF page passage.",
        "page_number": 2,
        "start_line": 1,
        "end_line": 1,
        "content_hash": "b" * 64,
        "source_kind": "web_pdf",
    }

    ctx.accumulate_tool_result("read_web_page", {"data": [pdf_page]})
    message = build_user_message(
        ctx,
        last_result={"tool": "read_web_page", "result": {"data": [pdf_page]}},
    )

    assert "Web reads:" in message
    assert "External report" in message
    assert "https://example.test/report.pdf" in message
    assert "The observed PDF page passage." in message
    assert "Web discoveries (not read):" not in message


@pytest.mark.no_network
def test_build_user_message_omits_participants_outside_community():
    ctx = make_ctx(
        is_community=False,
        current_participants=["agent-1"],
    )

    message = build_user_message(ctx)

    assert "Participants" not in message


@pytest.mark.no_network
def test_build_user_message_includes_absolute_and_elapsed_last_turn_time():
    ctx = make_ctx(
        last_turn_at=datetime(2026, 8, 24, 15, 30, tzinfo=timezone.utc),
    )

    with frozen_time(datetime(2026, 8, 24, 18, 5, tzinfo=timezone.utc)):
        message = build_user_message(ctx)

    assert (
        "**Last successful turn:** 2026-08-24T15:30:00+00:00 (2h 35m ago)"
    ) in message


@pytest.mark.no_network
def test_notebook_dedupes_and_keeps_displaced_evidence_on_the_previous_page():
    ctx = make_ctx()

    ctx.accumulate_tool_result(
        "search_knowledge_messages",
        {
            "data": [
                {
                    "id": "msg_1",
                    "user_name": "ada",
                    "session_id": "session-1",
                    "score": 0.1,
                },
                {
                    "id": "msg_2",
                    "user_name": "ada",
                    "session_id": "session-1",
                    "score": 0.9,
                },
                {
                    "id": "msg_1",
                    "user_name": "ada",
                    "session_id": "session-1",
                    "score": 1.0,
                },
            ]
        },
    )
    admission = ctx.accumulate_tool_result(
        "search_knowledge_messages",
        {
            "data": [
                {
                    "id": "msg_3",
                    "user_name": "ada",
                    "session_id": "session-2",
                    "score": 0.7,
                }
            ]
        },
    )

    # The new result displaces the oldest message, which stays on the previous page.
    messages = ctx.notebook.section_items("messages")
    assert [msg["id"] for msg in messages] == ["msg_2", "msg_3"]
    previous = ctx.notebook.previous_page.section_items("messages")
    assert [msg["id"] for msg in previous] == ["msg_1", "msg_2"]
    assert previous[0]["score"] == 1.0
    assert admission.accepted is True
    assert admission.reason.startswith("rolled_over:")


@pytest.mark.no_network
def test_notebook_dedupes_profiles_graph_files_and_sources():
    ctx = make_ctx()

    ctx.accumulate_tool_result(
        "search_knowledge_entities",
        {"data": [{"id": 1, "canonical_name": "Ada"}, {"id": 1}]},
    )
    ctx.accumulate_tool_result(
        "get_entity_relationships",
        {
            "data": [
                {"source": "Ada", "target": "Knoggin", "score": 0.8},
                {"source": "Ada", "target": "Knoggin", "score": 0.5},
            ]
        },
    )
    ctx.accumulate_tool_result(
        "get_entity_recent_activity",
        {
            "data": [
                {
                    "entity_id": 1,
                    "entity": "Ada",
                    "project_id": "project-1",
                    "time": 1_700_000_000_000,
                    "evidence": [
                        {
                            "id": "msg_17",
                            "session_id": "session-1",
                            "message": "Ada reviewed the testing plan.",
                        }
                    ],
                }
            ]
        },
    )
    ctx.accumulate_tool_result(
        "find_relationship_path",
        {"data": [{"entity_a": "Ada", "entity_b": "Knoggin"}]},
    )
    ctx.accumulate_tool_result(
        "find_relationship_path",
        {"data": [{"entity_a": "Ada", "entity_b": "Knoggin"}]},
    )
    episode_result = {
        "data": {
            "resolution": "exact",
            "results": [
                {"episodes": [{"episode_id": "ep-1", "summary": "Profile changed"}]}
            ],
        }
    }
    ctx.accumulate_tool_result("search_episodes", episode_result)
    ctx.accumulate_tool_result("search_episodes", episode_result)
    ctx.accumulate_tool_result(
        "search_project_documents",
        {
            "data": [
                {
                    "document_id": "file-1",
                    "chunk_index": 2,
                    "content": "profile plan",
                    "document_name": "plan.md",
                },
                {
                    "document_id": "file-1",
                    "chunk_index": 2,
                    "content": "duplicate",
                    "document_name": "plan.md",
                },
                {"error": "skip"},
            ]
        },
    )
    ctx.accumulate_tool_result(
        "read_project_document",
        {
            "data": [
                {
                    "document_id": "file-1",
                    "chunk_index": "lines:10-12",
                    "content": "10: exact content",
                    "document_name": "plan.md",
                }
            ]
        },
    )
    ctx.accumulate_tool_result(
        "search_web",
        {
            "data": [
                {
                    "title": "Example A",
                    "url": "https://example.test/a",
                    "snippet": "A useful web result.",
                    "provider": "brave",
                    "query": "profile behavior",
                    "rank": 1,
                },
                {
                    "title": "Example A duplicate",
                    "url": "https://example.test/a",
                    "snippet": "A duplicate web result.",
                    "provider": "brave",
                    "query": "profile behavior",
                    "rank": 2,
                },
            ]
        },
    )
    ctx.accumulate_tool_result(
        "search_news",
        {
            "data": [
                {
                    "title": "Example News",
                    "url": "https://example.test/news",
                    "snippet": "A useful news result.",
                    "provider": "brave",
                    "query": "profile behavior",
                    "rank": 1,
                }
            ]
        },
    )

    assert ctx.notebook.section_items("entities") == (
        {"id": 1, "canonical_name": "Ada"},
    )
    assert ctx.notebook.section_items("relationships") == (
        {"source": "Ada", "target": "Knoggin", "score": 0.8},
    )
    assert ctx.notebook.section_items("activities") == (
        {
            "entity_id": 1,
            "entity": "Ada",
            "project_id": "project-1",
            "time": 1_700_000_000_000,
            "evidence_refs": ["message::session-1:msg_17"],
        },
    )
    assert ctx.notebook.section_items("paths") == (
        {"entity_a": "Ada", "entity_b": "Knoggin"},
    )
    assert ctx.notebook.section_items("episodes") == (
        {
            "episode_id": "ep-1",
            "summary": "Profile changed",
            "resolution": "exact",
        },
    )
    assert [
        (msg["id"], msg["message"])
        for msg in ctx.notebook.section_items("messages")
    ] == [("msg_17", "Ada reviewed the testing plan.")]
    assert [
        (document["document_id"], document["chunk_index"], document["content"])
        for document in ctx.notebook.section_items("documents")
    ] == [
        ("file-1", 2, "profile plan"),
        ("file-1", "lines:10-12", "10: exact content"),
    ]
    rendered = build_evidence_context(ctx)
    assert "Activities:" in rendered
    assert "ACT1 E1 Ada at 1700000000000 (evidence: M1)" in rendered
    assert list(ctx.notebook.section_items("web_discoveries")) == [
        {
            "title": "Example A",
            "url": "https://example.test/a",
            "snippet": "A useful web result.",
            "provider": "brave",
            "query": "profile behavior",
            "rank": 1,
            "source_kind": "web_search_result",
        },
        {
            "title": "Example News",
            "url": "https://example.test/news",
            "snippet": "A useful news result.",
            "provider": "brave",
            "query": "profile behavior",
            "rank": 1,
            "source_kind": "news_search_result",
        },
    ]


@pytest.mark.no_network
def test_notebook_rejects_oversized_buckets_atomically():
    ctx = make_ctx(limits=AgentRunLimits(max_accumulated_profiles=2))
    admission = ctx.accumulate_tool_result(
        "search_knowledge_entities",
        {
            "data": [
                {"id": 1, "canonical_name": "Ada"},
                {"id": 2, "canonical_name": "Grace"},
                {"id": 3, "canonical_name": "Katherine"},
            ]
        },
    )

    assert ctx.notebook.section_items("entities") == ()
    assert admission.accepted is False
    assert admission.changed is False
    assert admission.reason == "capacity"


@pytest.mark.no_network
def test_notebook_ignores_errors_and_empty_results():
    ctx = make_ctx()

    ctx.accumulate_tool_result("search_knowledge_messages", {"error": "failed"})
    ctx.accumulate_tool_result("search_knowledge_messages", {"data": []})
    ctx.accumulate_tool_result("unknown", {"data": [{"id": "x"}]})

    assert ctx.has_any() is False


@pytest.mark.no_network
@pytest.mark.parametrize(
    ("tool_name", "result", "expected"),
    [
        ("search_knowledge_messages", {"data": [{"id": 1}, {"id": 2}]}, ("Found 2 results", 2)),
        ("search_knowledge_entities", {"data": []}, ("Found 0 results", 0)),
        ("find_relationship_path", {"data": [{"hop": 1}]}, ("Path found: 1 hops", 1)),
        ("find_relationship_path", {"data": []}, ("No path", 0)),
        (
            "read_relationship_observation_evidence",
            {"data": {"subject": {"identifier": "17"}}},
            ("Loaded observation support", 1),
        ),
        (
            "search_episodes",
            {"data": {"resolution": "exact", "results": [{}, {}]}},
            ("Resolved via exact (2 matches)", 2),
        ),
        ("search_episodes", {"data": []}, ("No results", 0)),
        ("edit_agent_brain", {"data": {"success": True}}, ("Brain updated", 1)),
        ("read_agent_brain", {"data": {"content": "brain"}}, ("Brain loaded", 1)),
        (
            "search_project_documents",
            {"data": [{"id": "chunk"}]},
            ("Found 1 relevant chunks", 1),
        ),
        ("search_project_documents", {"data": [{"error": "nope"}]}, ("No results", 0)),
        ("list_project_documents", {"data": [{"document_id": "doc-1"}]}, ("Found 1 items", 1)),
        (
            "read_project_document",
            {"data": [{"content": "lines"}]},
            ("Read document content", 1),
        ),
        (
            "read_web_page",
            {"data": [{"content": "lines"}]},
            ("Read web content", 1),
        ),
        ("anything_else", {"data": {"ok": True}}, ("Completed", 1)),
        ("anything_else", {"data": None}, ("No results", 0)),
        ("anything_else", {"error": "boom"}, ("Error: boom", 0)),
    ],
)
def test_summarize_result_returns_stable_summaries(tool_name, result, expected):
    assert summarize_result(tool_name, result) == expected


@pytest.mark.no_network
def test_every_step_shows_the_frozen_research_plan():
    ctx = make_ctx(research_profile=resolve_research_profile("research"))
    assert "Research plan" not in build_user_message(ctx)

    assert ctx.set_research_plan(["When is SQLite better?", "When is Postgres better?"]) is None
    prompt = build_user_message(ctx)

    assert "1. When is SQLite better?\n2. When is Postgres better?" in prompt
    assert "exact text" in prompt


def _episode_search_result(*episode_ids, has_more=False, next_offset=None):
    return {
        "data": {
            "results": [{"episodes": [{"episode_id": i, "summary": "A memory"} for i in episode_ids]}],
            "has_more": has_more,
            "next_offset": next_offset,
        }
    }


@pytest.mark.no_network
def test_run_counts_only_episodes_it_has_not_seen_before():
    ctx = make_ctx()

    assert ctx.note_episode_results("search_episodes", _episode_search_result("a", "b", "c")) == 3
    assert ctx.note_episode_results("search_episodes", _episode_search_result("b", "c", "d")) == 1
    assert ctx.note_episode_results("search_knowledge_entities", {"data": [{"id": 1}]}) is None


@pytest.mark.no_network
def test_search_feedback_says_when_nothing_is_new_and_when_more_match():
    ctx = make_ctx()
    repeated = _episode_search_result("a", "b", "c", "d", "e", has_more=True, next_offset=5)
    repeated["episode_feedback"] = {"new": 0}

    message = build_user_message(ctx, last_result=[{"tool": "search_episodes", "result": repeated}])

    assert "Found 5 episode(s), none new" in message
    assert "offset=5" in message


@pytest.mark.no_network
def test_search_feedback_counts_new_episodes():
    ctx = make_ctx()
    partly_new = _episode_search_result("a", "b", "c")
    partly_new["episode_feedback"] = {"new": 2}

    message = build_user_message(ctx, last_result=[{"tool": "search_episodes", "result": partly_new}])

    assert "Found 3 episode(s), 2 new." in message
    assert "offset=" not in message


@pytest.mark.no_network
def test_event_listing_feedback_reports_count_and_next_page():
    ctx = make_ctx()
    result = {
        "data": {
            "results": [{"events": [{"what": "A trip", "when": "2023-03-10"}] * 3}],
            "has_more": True,
            "next_offset": 25,
        }
    }

    message = build_user_message(ctx, last_result=[{"tool": "list_events", "result": result}])

    assert "`list_events`: Found 3 event(s)." in message
    assert "offset=25" in message


def test_a_failed_rollover_leaves_the_notebook_as_it_was(monkeypatch):
    from core.agent.notebook import RunNotebook

    ctx = make_ctx()
    sources = [
        {"title": f"Source {index}", "url": f"https://example.test/{index}", "snippet": "s"}
        for index in range(3)
    ]
    ctx.accumulate_tool_result("search_web", {"data": sources})
    before = (ctx.notebook.generation, ctx.notebook.fingerprint())

    def over_capacity(self, *_args, **_kwargs):
        raise ValueError("summary exceeds capacity")

    monkeypatch.setattr(RunNotebook, "set_summary", over_capacity)
    with pytest.raises(ValueError, match="exceeds capacity"):
        ctx.rollover_notebook("too much")

    assert (ctx.notebook.generation, ctx.notebook.fingerprint()) == before


@pytest.mark.no_network
def test_history_times_are_on_the_runs_clock():
    from zoneinfo import ZoneInfo

    from core.agent.prompt_context import format_conversation_history

    history = [{"role": "user", "content": "hi", "timestamp": "2026-01-01T03:15:00+00:00"}]
    utc = make_ctx(history=history)
    local = make_ctx(history=history)
    local.time_zone = ZoneInfo("America/New_York")

    assert format_conversation_history(utc) == "[03:15] USER: hi\n"
    assert format_conversation_history(local) == "[22:15] USER: hi\n"
