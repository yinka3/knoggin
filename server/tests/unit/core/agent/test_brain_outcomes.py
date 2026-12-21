from types import SimpleNamespace

import pytest

from core.agent.brain_outcomes import (
    Rewording,
    ToolUse,
    VocabularyResult,
    content_words,
    derive_outcome,
    rewording,
    tool_key,
    vocabulary_key,
)
from core.agent.run import AdmittedCall
from core.agent.tools.brain_vocabulary import choose_expansions


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("missed", "cited", "expected"),
    [
        ("DB schema decision", "Postgres schema decision", Rewording("db", "postgres")),
        ("the DB", "Postgres", Rewording("db", "postgres")),
        ("what did we decide about the doc", "decision about CONTEXT.md",
         None),  # decide/decision: too many words changed at once
        ("kitchen budget", "kitchen budget", None),  # nothing changed
        ("Sarah feedback chapter", "Okafor feedback chapter", Rewording("sarah", "okafor")),
        ("plan for the launch party", "wedding guest list", None),  # a new topic
    ],
)
def test_only_small_clean_rewordings_teach_vocabulary(missed, cited, expected):
    assert rewording(missed, cited) == expected


@pytest.mark.unit
@pytest.mark.no_network
def test_content_words_drop_stopwords_and_repeats():
    assert content_words("What did we decide about the DB and the DB?") == ["decide", "db"]


def _call(call_id, tool, query=None):
    return AdmittedCall(
        tool_name=tool, call_id=call_id,
        args={"query": query} if query else {}, references=(f"ref:{call_id}",),
    )


def _run(calls, cited, *, question_type="past_conversations", applied=()):
    return SimpleNamespace(
        admitted_calls=calls,
        cited_call_ids=lambda: set(cited),
        question_type=question_type,
        vocabulary_applied=list(applied),
    )


@pytest.mark.unit
@pytest.mark.no_network
def test_a_run_yields_tool_counts_rewordings_and_vocabulary_results():
    calls = [
        _call("c1", "search_knowledge_messages", "the DB migration"),
        _call("c2", "search_knowledge_messages", "Postgres migration"),
        _call("c3", "create_project_file"),  # a write: not counted
        _call("c4", "search_episodes", "launch"),
    ]
    run = _run(calls, cited={"c2"}, applied=[("c4", "x -> y"), ("gone", "z -> w")])

    outcome = derive_outcome(run)

    assert outcome.tool_uses == [
        ToolUse("past_conversations", "search_episodes", 1, 0),
        ToolUse("past_conversations", "search_knowledge_messages", 2, 1),
    ]
    assert outcome.rewordings == [Rewording("db", "postgres")]
    # Only applications to admitted calls count.
    assert outcome.vocabulary_results == [VocabularyResult("x -> y", False)]
    assert not outcome.is_empty()


@pytest.mark.unit
@pytest.mark.no_network
def test_a_file_or_command_call_counts_only_when_it_gave_something_to_cite():
    uncatalogued = AdmittedCall(
        tool_name="read_project_file", call_id="c2", args={}, references=(),
    )
    calls = [
        _call("c1", "grep_project_files"),
        uncatalogued,
        _call("c3", "read_project_file"),
        _call("c4", "run_workspace_command"),
    ]

    outcome = derive_outcome(_run(calls, cited={"c1", "c4"}, question_type="project_files"))

    assert outcome.tool_uses == [
        ToolUse("project_files", "grep_project_files", 1, 1),
        ToolUse("project_files", "read_project_file", 1, 0),
        ToolUse("project_files", "run_workspace_command", 1, 1),
    ]


@pytest.mark.unit
@pytest.mark.no_network
def test_a_rewording_needs_a_miss_then_a_cited_search_of_the_same_tool():
    calls = [
        _call("c1", "search_knowledge_messages", "the DB"),
        _call("c2", "search_episodes", "Postgres"),  # another tool
        _call("c3", "search_knowledge_messages", "Postgres"),
    ]

    assert derive_outcome(_run(calls, cited={"c3"})).rewordings == [Rewording("db", "postgres")]
    assert derive_outcome(_run(calls, cited={"c1", "c3"})).rewordings == []
    assert derive_outcome(_run(calls, cited=set())).rewordings == []
    assert derive_outcome(_run(calls, cited={"c3"}, question_type=None)).tool_uses[0] == (
        ToolUse("other", "search_episodes", 1, 0)
    )


@pytest.mark.unit
@pytest.mark.no_network
def test_keys_name_one_meaning_and_one_tool_per_question_type():
    assert vocabulary_key("the doc", "context.md") == "the doc -> context.md"
    assert tool_key("web", "search_web") == "tools:web:search_web"


def _item(term, meaning, projects, strength):
    return {
        "item_key": vocabulary_key(term, meaning), "user_term": term,
        "canonical_term": meaning, "learned_in": projects, "strength": strength,
    }


@pytest.mark.unit
@pytest.mark.no_network
def test_a_meaning_learned_here_wins_and_others_need_strength():
    vocabulary = [
        _item("doc", "context.md", ["knoggin"], 0.5),
        _item("doc", "thesis draft", ["thesis"], 0.9),
        _item("db", "postgres", ["knoggin"], 0.7),
        _item("sarah", "okafor", ["thesis"], 0.4),
    ]

    chosen = choose_expansions(vocabulary, "where is the doc for the DB", "knoggin")
    assert [item["canonical_term"] for item in chosen] == ["postgres", "context.md"]

    # In another project, only strong meanings learned elsewhere apply.
    chosen = choose_expansions(vocabulary, "ask Sarah about the doc", "home")
    assert [item["canonical_term"] for item in chosen] == ["thesis draft"]

    # A query that already says the meaning needs no help; words match whole.
    assert choose_expansions(vocabulary, "the DB is postgres", "knoggin") == []
    assert choose_expansions(vocabulary, "doctor visit", "knoggin") == []
