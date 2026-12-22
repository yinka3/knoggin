"""What one finished run teaches the agent's Brain, computed without a model.

Two lessons come from a run:

- Tool track record: for the kind of question answered, how often each
  tool's results were cited in the answer.
- Vocabulary: a search whose results went unused, followed by a reworded
  search of the same tool whose results were cited, suggests the user's word
  for something differs from how it is stored. Only small, clean rewordings
  count; one observation is a weak candidate, and use decides the rest.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Iterable

if TYPE_CHECKING:
    from core.agent.run import AdmittedCall, AgentRun

# Tools whose results enter the run notebook, so the answer can cite them.
# Writes and other actions are not measured.
CITABLE_TOOLS = frozenset({
    "search_knowledge_messages",
    "search_knowledge_entities",
    "get_entity_relationships",
    "get_entity_recent_activity",
    "find_relationship_path",
    "read_relationship_observation_evidence",
    "search_episodes",
    "read_recent_episodes",
    "list_events",
    "read_episode_messages",
    "list_project_documents",
    "get_project_document_info",
    "search_project_documents",
    "read_project_document",
    "search_web",
    "search_news",
    "read_web_page",
    "load_project_topic_context",
    "read_project_file",
    "grep_project_files",
    "run_workspace_command",
    "run_approved_command",
})

# Tools whose result is citable only sometimes: a file the catalog leaves
# out, or a command that was denied or moved to the background, gives the
# answer nothing to cite. Such a call is not counted against the tool.
SOMETIMES_CITABLE_TOOLS = frozenset({
    "read_project_file",
    "grep_project_files",
    "run_workspace_command",
    "run_approved_command",
})

# Searches over the user's own material, where their words matter. Web
# queries are the agent's, so they teach nothing about the user's vocabulary.
VOCABULARY_SEARCH_TOOLS = frozenset({
    "search_knowledge_messages",
    "search_knowledge_entities",
    "search_episodes",
    "search_project_documents",
})

_WORD = re.compile(r"[a-z0-9][a-z0-9'_-]*")
_STOPWORDS = frozenset("""
a about after again all also an and any are as at be been before but by can
could did do does doing for from had has have how i if in into is it its just
me more most my no not of on or our out over said say says should so some
than that the their them then there these they this those to up us was we
were what when where which while who why will with would you your
""".split())


@dataclass(frozen=True)
class ToolUse:
    question_type: str
    tool: str
    calls: int
    cited: int


@dataclass(frozen=True)
class Rewording:
    user_term: str
    canonical_term: str


@dataclass(frozen=True)
class VocabularyResult:
    """One search that used a learned rewording, and whether it was cited."""

    item_key: str
    cited: bool


@dataclass(frozen=True)
class QuestionExample:
    """This run's question, embedded, with the type the agent gave it."""

    embedding: tuple[float, ...]
    fingerprint: str
    question_type: str


# A guess needs this many close past questions, mostly of one type.
GUESS_MIN_NEIGHBOURS = 3
GUESS_MIN_SIMILARITY = 0.75
GUESS_MIN_SHARE = 0.6
GUESS_KEY = "tools:question-guess"


def vote_question_type(neighbours: Iterable[tuple[str, float]]) -> str | None:
    """The type most close past questions agree on, or None when unclear.

    ``neighbours`` are (question type, similarity) pairs, nearest first.
    """

    close = [kind for kind, similarity in neighbours if similarity >= GUESS_MIN_SIMILARITY]
    if len(close) < GUESS_MIN_NEIGHBOURS:
        return None
    counts: dict[str, int] = {}
    for kind in close:
        counts[kind] = counts.get(kind, 0) + 1
    kind, votes = max(counts.items(), key=lambda pair: pair[1])
    tied = sum(1 for count in counts.values() if count == votes) > 1
    return None if tied or votes / len(close) < GUESS_MIN_SHARE else kind


@dataclass
class BrainOutcome:
    tool_uses: list[ToolUse] = field(default_factory=list)
    rewordings: list[Rewording] = field(default_factory=list)
    vocabulary_results: list[VocabularyResult] = field(default_factory=list)
    # Items shown in working memory, and those the answer said it followed;
    # the brain stage judges only the used ones later.
    shown_item_ids: list[str] = field(default_factory=list)
    used_item_ids: list[str] = field(default_factory=list)
    # The question with the agent's label, to guess later questions' types,
    # and whether this run's guess matched that label (None: no guess).
    question_example: QuestionExample | None = None
    guess_matched: bool | None = None

    def is_empty(self) -> bool:
        return not (
            self.tool_uses or self.rewordings or self.vocabulary_results
            or self.shown_item_ids or self.question_example
            or self.guess_matched is not None
        )


def content_words(text: str) -> list[str]:
    """Lowercased words of a query, without stopwords, in order, unique."""

    words = [word for word in _WORD.findall(text.casefold()) if len(word) > 1]
    return list(dict.fromkeys(word for word in words if word not in _STOPWORDS))


def rewording(missed_query: str, cited_query: str) -> Rewording | None:
    """The term swapped between a missed query and the reworded one, if clean.

    Clean means the queries share context and only a word or two changed
    ("DB schema decision" to "Postgres schema decision"), or the missed query
    was a single word swapped for a short phrase ("the DB" to "Postgres").
    Without shared words, anything longer is more likely a new question.
    """

    missed, found = content_words(missed_query), content_words(cited_query)
    removed = [word for word in missed if word not in found]
    added = [word for word in found if word not in missed]
    shared = len(missed) - len(removed)
    if not (1 <= len(removed) <= 2 and 1 <= len(added) <= 3):
        return None
    whole_swap = shared == 0 and len(missed) == 1 and len(found) <= 2
    if shared == 0 and not whole_swap:
        return None
    return Rewording(" ".join(removed), " ".join(added))


def vocabulary_key(user_term: str, canonical_term: str) -> str:
    """One item per meaning: a term can mean different things in two projects."""

    return f"{user_term} -> {canonical_term}"


def tool_key(question_type: str, tool: str) -> str:
    return f"tools:{question_type}:{tool}"


def _query(call: "AdmittedCall") -> str | None:
    query = call.args.get("query")
    return query if isinstance(query, str) and query.strip() else None


def _rewordings(calls: Iterable["AdmittedCall"], cited_calls: set[str]) -> list[Rewording]:
    found: list[Rewording] = []
    previous: dict[str, "AdmittedCall"] = {}
    for call in calls:
        if call.tool_name not in VOCABULARY_SEARCH_TOOLS or _query(call) is None:
            continue
        before = previous.get(call.tool_name)
        previous[call.tool_name] = call
        if (
            before is not None
            and before.call_id not in cited_calls
            and call.call_id in cited_calls
        ):
            pair = rewording(_query(before), _query(call))
            if pair is not None and pair not in found:
                found.append(pair)
    return found


def derive_outcome(run: "AgentRun") -> BrainOutcome:
    """What this run teaches; empty when it was not answered."""

    cited_calls = run.cited_call_ids()
    question_type = run.question_type or "other"
    counts: dict[str, list[int]] = {}
    for call in run.admitted_calls:
        if call.tool_name in CITABLE_TOOLS and (
            call.references or call.tool_name not in SOMETIMES_CITABLE_TOOLS
        ):
            tally = counts.setdefault(call.tool_name, [0, 0])
            tally[0] += 1
            tally[1] += call.call_id in cited_calls
    calls_by_id = {call.call_id: call for call in run.admitted_calls}
    applied = [
        VocabularyResult(item_key=key, cited=call_id in cited_calls)
        for call_id, key in run.vocabulary_applied
        if call_id in calls_by_id
    ]
    embedding = getattr(run, "question_embedding", None)
    fingerprint = getattr(run, "embedding_fingerprint", None)
    labelled = run.question_type
    example = (
        QuestionExample(tuple(embedding), fingerprint, labelled)
        if embedding and fingerprint and labelled else None
    )
    guess = getattr(run, "question_type_guess", None)
    return BrainOutcome(
        question_example=example,
        guess_matched=(guess == labelled) if guess and labelled else None,
        tool_uses=[
            ToolUse(question_type, tool, calls, cited)
            for tool, (calls, cited) in sorted(counts.items())
        ],
        rewordings=_rewordings(run.admitted_calls, cited_calls),
        vocabulary_results=applied,
        shown_item_ids=list(getattr(run, "brain_items_shown", ()) or ()),
        used_item_ids=list(getattr(run, "brain_items_used", ()) or ()),
    )
