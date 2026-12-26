"""Choose and render the Brain items an agent sees at the start of a run.

Only items relevant to the question go in, each as a tendency with its
record, never as a fact: the project's Context and sources win.

Item payloads by layer (the brain stage writes the last three):

- vocabulary: {"user_term", "canonical_term"}
- track_record, tools: {"question_type", "tool"}
- track_record, domain: {"kind": "domain", "topic", "lesson", "keywords"}
- procedure: {"when", "steps", "pitfall", "keywords"}
- user_model: {"statement"}
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Sequence

from core.agent.brain_outcomes import content_words
from core.agent.tools.brain_vocabulary import choose_expansions

_MAX_PROCEDURES = 2
_MAX_DOMAINS = 2
_MAX_TOOL_LINES = 3
_MAX_USER_MODEL = 3
# Tool statistics are shown only once they say something.
_TOOL_MIN_CALLS = 5
_TOOL_MIN_STRENGTH = 0.6
_QUESTION_LABELS = {
    "past_conversations": "past conversations",
    "project_files": "project files",
    "people_and_things": "people and things",
    "web": "web questions",
    "advice": "advice",
    "other": "other questions",
}


@dataclass
class WorkingMemory:
    lines: List[str] = field(default_factory=list)
    # Items shown; the answer names the ones it followed by label (BR1).
    shown_item_ids: List[str] = field(default_factory=list)
    handles: Dict[str, str] = field(default_factory=dict)
    # The domain lessons among them, by label, and each one's text.
    lesson_handles: List[str] = field(default_factory=list)
    lessons: Dict[str, str] = field(default_factory=dict)

    def text(self) -> str:
        return "\n".join(self.lines)


def _record(item: Dict[str, Any]) -> str:
    if item["uses"] <= 0:
        return ""
    return f" (held up {item['successes']} of {item['uses']})"


def _label(
    item: Dict[str, Any], project_id: str | None, projects: Dict[str, Dict[str, str]]
) -> str:
    """Where an item was learned, when that was not this project."""
    learned_in = item.get("learned_in") or []
    if not learned_in or project_id in learned_in:
        return ""
    project = projects.get(learned_in[0])
    if project is None:
        return ""
    description = (project.get("description") or "").strip()
    name = project["name"]
    return f" [learned in {name} ({description})]" if description else f" [learned in {name}]"


def _keyword_overlap(item: Dict[str, Any], words: set[str]) -> int:
    keywords = item["payload"].get("keywords") or []
    return len(words & {word for keyword in keywords for word in content_words(str(keyword))})


def select_working_memory(
    items: Sequence[Dict[str, Any]],
    *,
    query: str,
    project_id: str | None,
    projects: Dict[str, Dict[str, str]],
    question_type: str | None = None,
) -> WorkingMemory:
    """The relevant active items, rendered one per line.

    With a guessed ``question_type``, only the best tool for that kind of
    question is shown; without one, the best tools across kinds.
    """

    words = set(content_words(query))
    memory = WorkingMemory()

    def add(item: Dict[str, Any], line: str) -> None:
        # Not B1: the brain stage labels its own list that way.
        handle = f"BR{len(memory.lines) + 1}"
        memory.lines.append(f"- [{handle}] {line}{_label(item, project_id, projects)}")
        memory.shown_item_ids.append(str(item["item_id"]))
        memory.handles[handle] = str(item["item_id"])

    by_layer: Dict[str, List[Dict[str, Any]]] = {}
    for item in items:
        by_layer.setdefault(item["layer"], []).append(item)

    procedures = sorted(
        (item for item in by_layer.get("procedure", []) if _keyword_overlap(item, words)),
        key=lambda item: (-_keyword_overlap(item, words), -item["strength"]),
    )[:_MAX_PROCEDURES]
    for item in procedures:
        payload = item["payload"]
        steps = "; ".join(str(step) for step in payload.get("steps") or [])
        line = f"Approach that has worked{_record(item)} for {payload['when']}: {steps}."
        if payload.get("pitfall"):
            line += f" Pitfall: {payload['pitfall']}"
        add(item, line)

    vocabulary = [
        {**item, "user_term": item["payload"]["user_term"],
         "canonical_term": item["payload"]["canonical_term"]}
        for item in by_layer.get("vocabulary", [])
    ]
    for item in choose_expansions(vocabulary, query, project_id):
        add(item, f'"{item["user_term"]}" here usually means {item["canonical_term"]}.')

    track = by_layer.get("track_record", [])
    domains = sorted(
        (
            item for item in track
            if item["payload"].get("kind") == "domain" and _keyword_overlap(item, words)
        ),
        key=lambda item: (-_keyword_overlap(item, words), -item["strength"]),
    )[:_MAX_DOMAINS]
    for item in domains:
        lesson = f"{item['payload']['topic']}: {item['payload']['lesson']}"
        add(item, lesson)
        memory.lesson_handles.append(f"BR{len(memory.lines)}")
        memory.lessons[f"BR{len(memory.lines)}"] = lesson

    best_tools: Dict[str, Dict[str, Any]] = {}
    for item in track:
        payload = item["payload"]
        if (
            "tool" in payload
            and item["uses"] >= _TOOL_MIN_CALLS
            and item["strength"] >= _TOOL_MIN_STRENGTH
        ):
            question = payload["question_type"]
            if question not in best_tools or item["strength"] > best_tools[question]["strength"]:
                best_tools[question] = item
    tool_lines = (
        [best_tools[question_type]]
        if question_type in best_tools
        else sorted(best_tools.values(), key=lambda item: -item["strength"])[:_MAX_TOOL_LINES]
    )
    for item in tool_lines:
        payload = item["payload"]
        question = _QUESTION_LABELS.get(payload["question_type"], payload["question_type"])
        add(
            item,
            f"For {question}, {payload['tool']} results were used "
            f"{item['successes']} of {item['uses']} times.",
        )

    user_model = sorted(by_layer.get("user_model", []), key=lambda item: -item["strength"])
    for item in user_model[:_MAX_USER_MODEL]:
        add(item, f"The user tends to: {item['payload']['statement']}{_record(item)}")

    return memory
