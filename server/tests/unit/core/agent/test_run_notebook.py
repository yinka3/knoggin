from copy import deepcopy

import pytest
from jinja2 import StrictUndefined, UndefinedError

from core.agent.notebook import NotebookCapacity, RunNotebook
from core.agent.notebook_renderer import (
    _passage_text,
    _result_locator,
    _source_continuation,
    notebook_environment,
    render_notebook,
)
from core.agent.prompt_context import _empty_retrieval_guidance


def test_empty_notebook_renders_a_stable_minimal_view():
    assert render_notebook(RunNotebook()) == "RUN NOTEBOOK"


def test_previous_notebook_page_is_hidden_until_requested():
    notebook = RunNotebook()
    notebook.apply(
        "search_knowledge_messages",
        {"data": [{"id": "m1", "message": "older evidence"}]},
    )
    notebook.rollover()
    notebook.apply(
        "search_knowledge_messages",
        {"data": [{"id": "m2", "message": "current evidence"}]},
    )

    hidden = render_notebook(notebook)
    notebook.set_previous_page_visibility(True)
    visible = render_notebook(notebook)
    notebook.set_previous_page_visibility(False)

    assert "PREVIOUS NOTEBOOK PAGE" not in hidden
    assert "CURRENT NOTEBOOK PAGE" not in hidden
    assert "PREVIOUS NOTEBOOK PAGE" in visible
    assert "CURRENT NOTEBOOK PAGE" in visible
    assert "older evidence" in visible
    assert "current evidence" in visible
    assert "PREVIOUS NOTEBOOK PAGE" not in render_notebook(notebook)


def test_notebook_renderer_is_strict_localized_and_read_only():
    notebook = RunNotebook()
    notebook.apply(
        "search_knowledge_entities",
        {
            "data": [
                {"id": 24, "canonical_name": "Sarah Johnson", "project_id": "project-a"}
            ]
        },
    )
    notebook.apply(
        "search_episodes",
        {
            "data": {
                "resolution": "semantic",
                "results": [
                    {"episodes": [{"episode_id": "ep-secret", "summary": "Changed"}]}
                ],
            }
        },
    )
    before = deepcopy(notebook.as_dict())

    rendered = render_notebook(notebook)

    assert "E1 Sarah Johnson" in rendered
    assert "ep_epsecr: Changed" in rendered
    assert '"episode_id": "ep_epsecr"' in rendered
    assert "ep-secret" not in rendered
    assert "project-a" not in rendered
    assert notebook.as_dict() == before

    environment = notebook_environment()
    assert environment.undefined is StrictUndefined
    with pytest.raises(UndefinedError):
        environment.from_string("{{ missing_value }}").render()


def test_notebook_renderer_preserves_cross_project_records_without_duplicate_ids():
    notebook = RunNotebook()
    notebook.apply(
        "search_knowledge_messages",
        {
            "data": [
                {"id": "msg-1", "project_id": "project-a", "message": "A"},
                {"id": "msg-1", "project_id": "project-b", "message": "B"},
            ]
        },
    )

    rendered = render_notebook(notebook)

    assert len(notebook.section_items("messages")) == 2
    assert "M1: A" in rendered
    assert "M2: B" in rendered
    assert "project-a" not in rendered
    assert "project-b" not in rendered


def test_path_observation_handles_are_retained_and_expand_only_on_demand():
    notebook = RunNotebook()
    bundle = {
        "subject": {"kind": "relationship_observation", "identifier": "17"},
        "nodes": [
            {
                "pointer": {
                    "kind": "relationship_observation",
                    "identifier": "17",
                },
                "label": "works at",
                "status": "active",
            },
            {
                "pointer": {
                    "kind": "context_block",
                    "identifier": "00000000-0000-0000-0000-000000000017",
                },
                "excerpt": "Ada joined Acme.",
            },
            {
                "pointer": {
                    "kind": "source_reference",
                    "identifier": "00000000-0000-0000-0000-000000000018",
                },
                "source_kind": "text_document",
                "locator": {"kind": "text_lines", "start_line": 4, "end_line": 6},
                "excerpt": "Ada joined Acme.",
            },
        ],
        "edges": [],
        "total_nodes": 3,
        "total_edges": 0,
        "nodes_truncated": False,
        "edges_truncated": False,
        "state_token": "a" * 64,
    }

    notebook.apply(
        "find_relationship_path",
        {
            "data": [
                {
                    "entity_a": "Ada",
                    "entity_b": "Acme",
                    "evidence": [
                        {
                            "kind": "relationship_observation",
                            "observation_id": 17,
                            "project_id": "project-1",
                        }
                    ],
                }
            ]
        },
    )

    initial = render_notebook(notebook)

    assert "Paths:" in initial
    assert "(support: O1)" in initial
    assert "read_relationship_observation_evidence" in initial
    assert "Observation support (expanded on demand):" not in initial
    assert "Ada joined Acme." not in initial

    notebook.apply("read_relationship_observation_evidence", {"data": bundle})
    expanded = render_notebook(notebook)

    assert "Observation support (expanded on demand):" in expanded
    assert "O1 observation 17 (active)" in expanded
    assert "context blocks: Ada joined Acme." in expanded
    assert "text document [lines 4-6]: Ada joined Acme." in expanded


def test_notebook_renderer_keeps_long_text_evidence_and_source_continuations():
    """Useful evidence after the old 320-character display cap stays visible."""

    notebook = RunNotebook()
    leading_context = "introductory context " * 24
    notebook.apply(
        "search_knowledge_messages",
        {
            "data": [
                {
                    "id": "message-1",
                    "message": f"{leading_context}MESSAGE_DECISION_IS_CANCELLED",
                }
            ]
        },
    )
    notebook.apply(
        "read_project_document",
        {
            "data": [
                {
                    "document_id": "abc12345-6789-4abc-8def-0123456789ab",
                    "document_name": "decision.md",
                    "content": f"{leading_context}DOCUMENT_DECISION_IS_CANCELLED",
                    "locator": {
                        "kind": "text_lines",
                        "start_line": 20,
                        "end_line": 40,
                    },
                    "end_line": 40,
                    "total_lines": 80,
                    "truncated": True,
                }
            ]
        },
    )
    notebook.apply(
        "read_web_page",
        {
            "data": [
                {
                    "title": "Decision record",
                    "url": "https://example.test/decision",
                    "content": f"{leading_context}WEB_DECISION_IS_CANCELLED",
                    "start_line": 50,
                    "end_line": 90,
                    "total_lines": 140,
                    "has_more": True,
                    "next_start_line": 91,
                }
            ]
        },
    )

    lookup = {}
    rendered = render_notebook(notebook, local_uuid_references=lookup)

    assert "MESSAGE_DECISION_IS_CANCELLED" in rendered
    assert "DOCUMENT_DECISION_IS_CANCELLED" in rendered
    assert "WEB_DECISION_IS_CANCELLED" in rendered
    assert "decision.md:" in rendered
    # The notebook keeps the UUID; the agent sees a handle it can pass back.
    assert "[document: doc_abc123]" in rendered and "abc12345-6789-4abc-8def-0123456789ab" not in rendered
    assert lookup == {"doc_abc123": "abc12345-6789-4abc-8def-0123456789ab"}
    assert "[lines 20-40]" in rendered
    assert (
        "continuation: more source text is available from line 41; reread a "
        "narrower range or use a targeted query."
    ) in rendered
    assert (
        "continuation: more source text is available from line 91; reread a "
        "narrower range or use a targeted query."
    ) in rendered


def test_notebook_renderer_marks_a_clipped_read_passage_for_follow_up():
    notebook = RunNotebook()
    notebook.apply(
        "read_project_document",
        {
            "data": [
                {
                    "document_id": "abc12345-6789-4abc-8def-0123456789ab",
                    "document_name": "long-decision.md",
                    "content": ("leading evidence " * 900) + "TAIL_IS_NOT_RENDERED",
                    "locator": {
                        "kind": "text_lines",
                        "start_line": 1,
                        "end_line": 1,
                    },
                    "end_line": 1,
                    "total_lines": 1,
                    "truncated": False,
                }
            ]
        },
    )

    rendered = render_notebook(notebook)

    assert "long-decision.md:" in rendered
    assert "[lines 1-1]" in rendered
    assert "TAIL_IS_NOT_RENDERED" not in rendered
    assert (
        "continuation: the displayed passage is clipped; reread a narrower "
        "range or use a targeted query."
    ) in rendered


def test_notebook_renderer_handles_missing_passages_and_available_continuations():
    notebook = RunNotebook()
    notebook.apply(
        "read_project_document",
        {
            "data": [
                {
                    "document_id": "doc_empty",
                    "document_name": "empty.md",
                    "content": None,
                    "locator": {"kind": "csv_rows", "start_row": 2, "end_row": 4},
                    "has_more": True,
                },
                {
                    "document_id": "doc_pdf",
                    "document_name": "report.pdf",
                    "content": "A bounded PDF passage.",
                    "locator": {"kind": "layout_region", "page": 3},
                },
            ]
        },
    )

    rendered = render_notebook(notebook)

    assert "None" not in rendered
    assert "[rows 2-4]" in rendered
    assert "[page 3]" in rendered
    assert (
        "continuation: more source text is available; reread a narrower range "
        "or use a targeted query."
    ) in rendered


def test_notebook_renderer_defensively_formats_optional_source_metadata():
    assert _passage_text(None) == ("", False)
    assert _result_locator({"page_number": 7}) == "page 7"
    assert _result_locator({"locator": {"kind": "search_result", "rank": 2}}) == (
        "search result 2"
    )
    assert _source_continuation({}, display_clipped=False) == ""


def _web_read(content, *, start_line, end_line, total_lines):
    notebook = RunNotebook()
    notebook.apply(
        "read_web_page",
        {
            "data": [
                {
                    "title": "Guide",
                    "url": "https://example.com/guide",
                    "content": content,
                    "start_line": start_line,
                    "end_line": end_line,
                    "total_lines": total_lines,
                    "has_more": end_line < total_lines,
                    "next_start_line": end_line + 1 if end_line < total_lines else None,
                    "content_hash": "a" * 64,
                    "source_kind": "web_page",
                }
            ]
        },
    )
    return notebook


def test_a_full_150_line_page_read_is_shown_whole():
    lines = "\n".join(f"line {number} " + "word " * 10 for number in range(1, 151))
    rendered = render_notebook(_web_read(lines, start_line=1, end_line=150, total_lines=300))

    assert "line 150 " in rendered
    assert "more source text is available from line 151" in rendered


def test_a_clipped_read_names_the_line_to_continue_from_not_the_next_range():
    lines = "\n".join(f"line {number} " + "word " * 60 for number in range(1, 151))
    notebook = RunNotebook(capacity=NotebookCapacity(max_passage_chars=3000))
    notebook.apply("read_web_page", {"data": [{
        "title": "Guide", "url": "https://example.com/guide", "content": lines,
        "start_line": 1, "end_line": 150, "total_lines": 300, "has_more": True,
        "next_start_line": 151, "content_hash": "a" * 64, "source_kind": "web_page",
    }]})

    rendered = render_notebook(notebook)

    # About 3000 characters is under 10 of these lines; the rest of the range
    # comes before line 151, so the hint must not skip to it.
    assert "continue reading with start_line 10." in rendered
    assert "from line 151" not in rendered


def test_the_last_passage_of_a_page_says_the_source_ended():
    rendered = render_notebook(
        _web_read("closing words", start_line=90, end_line=96, total_lines=96)
    )

    assert "end of source: this passage reaches its last line (96)." in rendered


def test_rollover_with_recorded_actions_keeps_them_bounded():
    notebook = RunNotebook()
    for index in range(3):
        notebook.apply(
            "create_project_file",
            {"data": {"status": "created", "relative_path": f"notes/{index}.md"}},
        )
    notebook.apply("read_web_page", {"data": [{
        "title": "Guide", "url": "https://example.com/guide", "content": "Text.",
        "start_line": 1, "end_line": 1, "total_lines": 1,
        "content_hash": "a" * 64, "source_kind": "web_page",
    }]})

    notebook.rollover()

    assert len(notebook.actions) <= notebook.capacity.max_actions


def test_a_recalled_episode_shows_its_whole_narrative_and_named_metadata():
    notebook = RunNotebook()
    tail = "the detail at the very end"
    notebook.apply(
        "search_episodes",
        {"data": {
            "resolution": "semantic",
            "results": [{
                "query": "launch",
                "episodes": [{
                    "episode_id": "episode-1",
                    "summary": "x" * 1400 + tail,
                    "new_developments": [f"development {n}" for n in range(5)],
                    "updates": [],
                    "unresolved": [],
                    "entities": [{"entity_id": 7, "name": "Dr. Lee"}],
                    "relationships": [{
                        "relationship_id": "r",
                        "source": "Dr. Lee",
                        "relationship_type": "treats",
                        "target": "Ada",
                    }],
                }],
            }],
        }},
    )

    rendered = render_notebook(notebook)

    assert tail in rendered
    assert "development 4" in rendered
    assert "entities: Dr. Lee" in rendered
    assert "relationships: Dr. Lee treats Ada" in rendered


def test_empty_search_only_suggests_tools_the_run_has():
    enabled = frozenset({"search_episodes", "search_knowledge_entities", "search_project_documents"})

    guidance = _empty_retrieval_guidance("search_episodes", enabled)

    assert "entities or documents" in guidance
    assert "messages" not in guidance.split("If the question")[0]
    assert "messages, entities or documents" in _empty_retrieval_guidance("search_episodes")


def test_previous_page_handles_cannot_collide_with_current_page_handles():
    notebook = RunNotebook()
    notebook.apply(
        "search_knowledge_messages",
        {"data": [{"id": "m1", "message": "older evidence"}]},
    )
    notebook.rollover()
    notebook.apply(
        "search_knowledge_messages",
        {"data": [{"id": "m2", "message": "current evidence"}]},
    )
    notebook.set_previous_page_visibility(True)

    previous, current = render_notebook(notebook).split("CURRENT NOTEBOOK PAGE")

    assert "old_M1" in previous
    assert "old_M1" not in current
    assert "M1" in current


def test_a_result_no_section_takes_stays_in_the_notebook_as_an_action():
    # A live run listed services, loaded another tool, and a step later could
    # no longer see the list; the duplicate guard then turned the list away.
    notebook = RunNotebook()
    jobs = {"jobs": [
        {"job_id": "job-8", "state": "running", "question": "Compare Lisbon neighbourhoods"},
        {"job_id": "job-5", "state": "completed", "question": "Collect moving quotes"},
    ]}

    applied = notebook.apply("list_background_tasks", {"data": jobs})

    assert applied.references
    rendered = render_notebook(notebook)
    assert "list_background_tasks" in rendered
    assert "job-8" in rendered and "Collect moving quotes" in rendered


def test_an_entity_line_shows_the_numeric_id_entity_tools_take():
    # Measured: shown only "E1 Ada", models called get_entity_recent_activity
    # with entity_id 1 and read nothing, or another entity's records.
    notebook = RunNotebook()
    notebook.apply("search_knowledge_entities", {"data": [
        {"id": 101, "canonical_name": "Ada", "type": "person"},
    ]})

    assert "- E1 Ada (entity_id 101) — " in render_notebook(notebook)


def test_an_empty_result_or_a_notebook_control_is_not_kept():
    notebook = RunNotebook()

    notebook.apply("search_episodes", {"data": {"results": [], "resolution": None}})
    notebook.apply("load_tools", {"data": {"loaded": ["list_services"], "unavailable": []}})
    notebook.apply("show_notebook_records", {"data": {"shown": ["M1"], "unknown": []}})

    assert notebook.actions == []


def test_a_long_action_result_shows_more_than_a_short_line():
    notebook = RunNotebook()
    services = {"services": [
        {"name": f"service-{index}", "state": "running", "port": 8000 + index}
        for index in range(12)
    ]}

    notebook.apply("list_services", {"data": services})

    rendered = render_notebook(notebook)
    assert "service-9" in rendered
