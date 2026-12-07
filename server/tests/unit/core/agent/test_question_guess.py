from types import SimpleNamespace

import pytest

from core.agent.brain_outcomes import (
    QuestionExample,
    derive_outcome,
    vote_question_type,
)
from core.agent.working_memory import select_working_memory


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("neighbours", "expected"),
    [
        ([("web", 0.9), ("web", 0.85), ("advice", 0.8), ("web", 0.78)], "web"),
        # Too few close neighbours: no guess.
        ([("web", 0.9), ("web", 0.85), ("web", 0.5)], None),
        # Close, but split evenly: no guess.
        ([("web", 0.9), ("advice", 0.9), ("web", 0.8), ("advice", 0.8)], None),
        # A plurality under 60% is not agreement.
        ([("web", 0.9), ("web", 0.9), ("advice", 0.9), ("other", 0.9), ("project_files", 0.9)],
         None),
        ([], None),
    ],
)
def test_a_guess_needs_close_neighbours_that_mostly_agree(neighbours, expected):
    assert vote_question_type(neighbours) == expected


def _tool(item_id, question_type, tool, strength):
    return {
        "item_id": item_id, "layer": "track_record", "item_key": item_id,
        "payload": {"question_type": question_type, "tool": tool},
        "learned_in": ["p1"], "strength": strength, "uses": 10, "successes": 8,
        "failures": 0,
    }


TOOLS = [
    _tool("a", "past_conversations", "search_episodes", 0.8),
    _tool("b", "web", "search_web", 0.9),
    _tool("c", "project_files", "grep_project_files", 0.7),
]


@pytest.mark.unit
@pytest.mark.no_network
def test_a_guessed_type_shows_only_its_best_tool():
    guessed = select_working_memory(
        TOOLS, query="what did we decide", project_id="p1", projects={},
        question_type="past_conversations",
    )
    assert guessed.shown_item_ids == ["a"]

    # No guess, or no statistics for the guessed type: the best across kinds.
    for question_type in (None, "advice"):
        unguessed = select_working_memory(
            TOOLS, query="hi", project_id="p1", projects={}, question_type=question_type,
        )
        assert unguessed.shown_item_ids == ["b", "a", "c"]


def _run(*, guess, label, embedding=(0.1, 0.2), fingerprint="fp"):
    return SimpleNamespace(
        admitted_calls=[], cited_call_ids=lambda: set(), vocabulary_applied=[],
        brain_items_shown=[], question_type=label, question_type_guess=guess,
        question_embedding=list(embedding) if embedding else None,
        embedding_fingerprint=fingerprint,
    )


@pytest.mark.unit
@pytest.mark.no_network
def test_the_run_becomes_an_example_and_scores_its_guess():
    outcome = derive_outcome(_run(guess="web", label="advice"))
    assert outcome.question_example == QuestionExample((0.1, 0.2), "fp", "advice")
    assert outcome.guess_matched is False
    assert derive_outcome(_run(guess="web", label="web")).guess_matched is True

    # No answer label, no guess, or no vector: nothing to keep or score.
    unanswered = derive_outcome(_run(guess="web", label=None))
    assert unanswered.question_example is None and unanswered.guess_matched is None
    assert derive_outcome(_run(guess=None, label="web")).guess_matched is None
    assert derive_outcome(_run(guess=None, label="web", embedding=None)).is_empty()


@pytest.mark.unit
@pytest.mark.no_network
async def test_the_executor_embeds_the_question_once_and_never_fails_on_the_guess():
    from core.agent.executor import AgentExecutor

    class Embedder:
        configuration_fingerprint = "fp-1"

        def __init__(self, fail=False):
            self.fail = fail

        async def encode_query(self, query):
            if self.fail:
                raise RuntimeError("model not loaded")
            return [0.5, 0.5]

    class Store:
        def __init__(self, fail=False):
            self.fail = fail

        async def guess_question_type(self, embedding, *, fingerprint):
            if self.fail:
                raise RuntimeError("database down")
            return "web"

    def executor(embedder):
        instance = AgentExecutor.__new__(AgentExecutor)
        instance.tools = SimpleNamespace(
            knowledge_retrieval=SimpleNamespace(embedding_service=embedder)
        )
        instance.ctx = SimpleNamespace(
            user_query="latest news", question_embedding=None,
            embedding_fingerprint=None, question_type_guess=None,
        )
        return instance

    guessed = executor(Embedder())
    await guessed._guess_question_type(Store())
    assert (guessed.ctx.question_embedding, guessed.ctx.embedding_fingerprint,
            guessed.ctx.question_type_guess) == ([0.5, 0.5], "fp-1", "web")

    # The vector is still kept for the example when only the guess fails.
    failed_guess = executor(Embedder())
    await failed_guess._guess_question_type(Store(fail=True))
    assert failed_guess.ctx.question_embedding == [0.5, 0.5]
    assert failed_guess.ctx.question_type_guess is None

    for quiet in (executor(Embedder(fail=True)), executor(None)):
        await quiet._guess_question_type(Store())
        assert quiet.ctx.question_embedding is None and quiet.ctx.question_type_guess is None
