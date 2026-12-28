"""Canonical, run-local working memory for one agent execution.

The notebook is deliberately an Agent-layer concern.  Knowledge and document
services return their normal backend contracts; this module normalizes those
contracts into one reference-preserving state before anything is localized for
the model.  It is not persisted and it does not own execution policy.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterator
from copy import deepcopy
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit

from common.schema.agent.tool_names import get_configurable_tool_names

_KNOWLEDGE_SECTIONS = (
    "entities",
    "relationships",
    "activities",
    "episodes",
    "events",
    "paths",
)
_EVIDENCE_SECTIONS = (
    "messages",
    "documents",
    "observation_supports",
    "web_discoveries",
    "web_reads",
    "file_passages",
    "command_outputs",
)
# A grep can return 100 matches; only this many become citable entries, so
# one search cannot crowd everything else out of the notebook.
_MAX_GREP_MATCHES_ADMITTED = 20
_ALL_SECTIONS = _KNOWLEDGE_SECTIONS + _EVIDENCE_SECTIONS
# What was said or written, as opposed to Knoggin's own summaries of it
# (Episodes, entities, relationships) and search snippets.
_PRIMARY_SECTIONS = frozenset(
    {"messages", "documents", "observation_supports", "web_reads",
     "file_passages", "command_outputs"}
)
_GROUNDED_KNOWLEDGE_SECTIONS = ("relationships", "episodes", "paths")
# Tools that only change what the notebook or the run shows; their results
# are not records.
_NOTEBOOK_CONTROL_TOOLS = frozenset(
    {"show_previous_notebook_page", "show_notebook_records", "load_tools"}
)
def _has_content(data: Any) -> bool:
    """Whether a result holds anything: an empty search is not a record."""

    if isinstance(data, dict):
        return any(value not in (None, "", [], {}) for value in data.values())
    return data not in (None, "", [], {})


_ACTION_TOOLS = frozenset(
    {
        "edit_agent_brain",
        "restore_agent_brain_section",
        "create_project_file",
        "update_project_file",
        "append_project_file",
        "move_project_file",
        "delete_project_file",
        "report_relationship_conflict",
        "propose_entity_merge",
    }
)


@dataclass(frozen=True, slots=True)
class NotebookApplyResult:
    """Summary of one canonical tool result admitted to the notebook."""

    changed: bool
    references: tuple[str, ...] = ()
    accepted: bool = True
    reason: str | None = None
    # For tools whose result items are sources: the reference each item
    # (by its position in the result) became. Lets a citation of a reference
    # be traced back to the exact source.
    positions: tuple[tuple[int, str], ...] = ()


@dataclass(frozen=True, slots=True)
class NotebookCapacity:
    """Independent semantic and rendered-size limits for one run notebook."""

    max_entities: int = 20
    max_relationships: int = 40
    max_activities: int = 30
    max_episodes: int = 16
    max_events: int = 60
    max_paths: int = 8
    max_messages: int = 30
    max_documents: int = 30
    max_observation_supports: int = 8
    max_web_discoveries: int = 12
    max_web_reads: int = 12
    max_file_passages: int = 40
    max_command_outputs: int = 12
    max_actions: int = 12
    max_next_steps: int = 12
    max_summary_chars: int = 4000
    max_passage_chars: int = 12_000
    max_render_tokens: int = 10000

    @classmethod
    def from_limits(cls, limits: Any | None) -> "NotebookCapacity":
        if limits is None:
            return cls()
        return cls(
            max_entities=_positive_limit(limits, "max_accumulated_profiles", 20),
            max_relationships=_positive_limit(limits, "max_accumulated_graph", 40),
            max_activities=_positive_limit(limits, "max_accumulated_messages", 30),
            max_episodes=_positive_limit(limits, "max_accumulated_episodes", 16),
            max_events=_positive_limit(limits, "max_accumulated_events", 60),
            max_paths=_positive_limit(limits, "max_accumulated_paths", 8),
            max_messages=_positive_limit(limits, "max_accumulated_messages", 30),
            max_documents=_positive_limit(limits, "max_accumulated_documents", 30),
            max_observation_supports=_positive_limit(
                limits, "max_accumulated_paths", 8
            ),
            max_web_discoveries=_positive_limit(
                limits, "max_accumulated_web_discoveries", 12
            ),
            max_web_reads=_positive_limit(limits, "max_accumulated_web_reads", 12),
            max_file_passages=_positive_limit(
                limits, "max_accumulated_file_passages", 40
            ),
            max_command_outputs=_positive_limit(
                limits, "max_accumulated_command_outputs", 12
            ),
            max_actions=_positive_limit(limits, "max_accumulated_actions", 12),
            max_next_steps=_positive_limit(limits, "max_accumulated_next_steps", 12),
            max_summary_chars=_positive_limit(
                limits, "max_accumulated_summary_chars", 4000
            ),
            max_passage_chars=_positive_limit(limits, "max_passage_chars", 12_000),
            max_render_tokens=_positive_limit(
                limits, "max_notebook_render_tokens", 48_000
            ),
        )


@dataclass(frozen=True, slots=True)
class NotebookRolloverResult:
    """Summary of a generation rollover."""

    generation: int
    retained_references: tuple[str, ...]
    summary_references: tuple[str, ...]


def _positive_limit(owner: Any, name: str, default: int) -> int:
    value = getattr(owner, name, default)
    return value if isinstance(value, int) and value > 0 else default


@dataclass(slots=True)
class NotebookSummary:
    """One replacement summary plus references that remain addressable."""

    text: str | None = None
    references: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "text": self.text,
            "references": list(self.references),
        }


class RunNotebook:
    """Normalized working memory for a single AgentRun.

    Scope, budgets, permissions, lifecycle, and tool authorization remain on
    ``AgentRun``.  This object owns only accumulated knowledge/evidence and
    model-facing guidance.  The initial generation intentionally has no
    rollover policy; semantic generations are Batch 12 work.
    """

    def __init__(
        self,
        *,
        limits: Any | None = None,
        capacity: NotebookCapacity | None = None,
        generation: int = 1,
        token_counter: Callable[[str], int] | None = None,
    ) -> None:
        if not isinstance(generation, int) or generation < 1:
            raise ValueError("notebook generation must be a positive integer")
        self.generation = generation
        self.capacity = capacity or NotebookCapacity.from_limits(limits)
        self._token_counter = token_counter
        self._records: dict[str, dict[str, dict[str, Any]]] = {
            section: {} for section in _ALL_SECTIONS
        }
        self._orders: dict[str, list[str]] = {section: [] for section in _ALL_SECTIONS}
        self._entity_pages: dict[str, dict[str, Any]] = {}
        self._actions: dict[str, dict[str, Any]] = {}
        self.possible_next_steps: list[dict[str, Any]] = []
        self.summary = NotebookSummary()
        self._previous_page: RunNotebook | None = None
        self.show_previous_page = False
        self._last_applied_references: tuple[str, ...] = ()
        self._contribution_history: list[tuple[str, tuple[str, ...]]] = []

    def __deepcopy__(self, memo: dict[int, Any]) -> "RunNotebook":
        """Copy state without cloning the live model tokenizer or service."""

        clone = self._copy_page(memo)
        clone._previous_page = deepcopy(self._previous_page, memo)
        return clone

    def _copy_page(
        self, memo: dict[int, Any] | None = None, *, share_records: bool = False
    ) -> "RunNotebook":
        """Copy this page's own state; the previous page is left out.

        With ``share_records`` the copy has its own section maps but shares
        the record dicts in them. That is safe because a stored record is
        never changed in place: an update builds a new dict and stores it
        under the same reference (``_upsert``). It saves copying every
        message and passage on each applied result.
        """

        memo = {} if memo is None else memo
        clone = type(self)(
            capacity=self.capacity,
            generation=self.generation,
            token_counter=self._token_counter,
        )
        memo[id(self)] = clone
        clone._records = (
            {section: dict(records) for section, records in self._records.items()}
            if share_records
            else deepcopy(self._records, memo)
        )
        clone._orders = deepcopy(self._orders, memo)
        clone._entity_pages = deepcopy(self._entity_pages, memo)
        clone._actions = deepcopy(self._actions, memo)
        clone.possible_next_steps = deepcopy(self.possible_next_steps, memo)
        clone.summary = deepcopy(self.summary, memo)
        clone.show_previous_page = self.show_previous_page
        clone._last_applied_references = self._last_applied_references
        clone._contribution_history = deepcopy(self._contribution_history, memo)
        return clone

    def _working_copy(self) -> "RunNotebook":
        """A copy to apply a result to before adopting it. It shares the
        previous page: nothing changes a kept page, only rollover replaces
        it, so copying it on every apply was wasted work."""

        clone = self._copy_page(share_records=True)
        clone._previous_page = self._previous_page
        return clone

    def section_items(self, section: str) -> tuple[dict[str, Any], ...]:
        """Return a detached, read-only snapshot of one canonical section."""

        if section not in _ALL_SECTIONS:
            raise ValueError(f"unknown notebook section: {section}")
        return tuple(deepcopy(self._section_values(section)))

    def section_records(self, section: str) -> tuple[tuple[str, dict[str, Any]], ...]:
        """Detached (reference, record) pairs of one section, in notebook order."""

        if section not in _ALL_SECTIONS:
            raise ValueError(f"unknown notebook section: {section}")
        return tuple(
            (reference, deepcopy(self._records[section][reference]))
            for reference in self._orders[section]
        )

    @property
    def entity_pages(self) -> dict[str, dict[str, Any]]:
        return deepcopy(self._entity_pages)

    @property
    def actions(self) -> list[dict[str, Any]]:
        return deepcopy(list(self._actions.values()))

    @property
    def previous_page(self) -> RunNotebook | None:
        """Return a detached copy of the one retained prior generation."""

        return deepcopy(self._previous_page)

    def set_previous_page_visibility(self, show: bool = False) -> bool:
        """Choose whether model-facing rendering includes the retained page."""

        if not isinstance(show, bool):
            raise TypeError("show must be a boolean")
        self.show_previous_page = bool(show and self._previous_page is not None)
        return self.show_previous_page

    def set_token_counter(self, token_counter: Callable[[str], int] | None) -> None:
        """Install the active model tokenizer without making it notebook state."""

        if token_counter is not None and not callable(token_counter):
            raise TypeError("token_counter must be callable")
        self._token_counter = token_counter

    def _counts(self) -> dict[str, int]:
        return {section: len(self._orders[section]) for section in _ALL_SECTIONS} | {
            "actions": len(self._actions),
            "possible_next_steps": len(self.possible_next_steps),
        }

    def _capacity_limits(self) -> dict[str, int]:
        """Expose the explicit policy mapping for every bounded collection."""

        return {
            "entities": self.capacity.max_entities,
            "relationships": self.capacity.max_relationships,
            "activities": self.capacity.max_activities,
            "episodes": self.capacity.max_episodes,
            "events": self.capacity.max_events,
            "paths": self.capacity.max_paths,
            "messages": self.capacity.max_messages,
            "documents": self.capacity.max_documents,
            "observation_supports": self.capacity.max_observation_supports,
            "web_discoveries": self.capacity.max_web_discoveries,
            "web_reads": self.capacity.max_web_reads,
            "file_passages": self.capacity.max_file_passages,
            "command_outputs": self.capacity.max_command_outputs,
            "actions": self.capacity.max_actions,
            "possible_next_steps": self.capacity.max_next_steps,
        }

    def _render_token_count(self) -> int:
        rendered = self.render(show_previous=False)
        if self._token_counter is not None:
            return max(0, int(self._token_counter(rendered)))
        return len(rendered.split())

    def _fits_capacity(self) -> bool:
        counts = self._counts()
        return (
            all(counts[key] <= limit for key, limit in self._capacity_limits().items())
            and len(self.summary.text or "") <= self.capacity.max_summary_chars
            and self._render_token_count() <= self.capacity.max_render_tokens
        )

    def capacity_report(self) -> dict[str, Any]:
        counts = self._counts()
        limits = self._capacity_limits() | {
            "summary_chars": self.capacity.max_summary_chars,
            "render_tokens": self.capacity.max_render_tokens,
        }
        token_count = self._render_token_count()
        pressured = (
            any(
                counts[key] >= max(1, int(limit * 0.8))
                for key, limit in limits.items()
                if key in counts
            )
            or len(self.summary.text or "")
            >= int(self.capacity.max_summary_chars * 0.8)
            or token_count >= int(self.capacity.max_render_tokens * 0.8)
        )
        status = (
            "FULL"
            if not self._fits_capacity()
            else "PRESSURED"
            if pressured
            else "OPEN"
        )
        return {
            "status": status,
            "generation": self.generation,
            "counts": counts,
            "limits": limits,
            "render_tokens": token_count,
        }

    def _section_values(self, section: str) -> list[dict[str, Any]]:
        return [self._records[section][key] for key in self._orders[section]]

    def _reference_for_section(self, section: str, item: dict[str, Any]) -> str:
        if section == "entities":
            identifier = item.get("entity_id", item.get("id"))
            return (
                f"entity:{identifier}"
                if identifier is not None
                else self._hash_ref(section, item)
            )
        if section == "relationships":
            identifier = item.get("relationship_id")
            if identifier is not None:
                return f"relationship:{identifier}"
            return self._hash_ref(
                section,
                {
                    key: item.get(key)
                    for key in (
                        "project_id",
                        "source_entity_id",
                        "target_entity_id",
                        "source",
                        "target",
                        "relationship_type",
                        "observed_relationship_label",
                    )
                },
            )
        if section == "activities":
            return self._hash_ref(
                "activity",
                {
                    key: item.get(key)
                    for key in (
                        "project_id",
                        "entity_id",
                        "time",
                        "evidence_refs",
                        "observation_refs",
                    )
                },
            )
        if section == "events":
            return self._hash_ref(
                "event",
                {key: item.get(key) for key in ("episode_id", "what", "when")},
            )
        if section == "episodes":
            identifier = item.get("episode_id", item.get("id"))
            return (
                f"episode:{identifier}"
                if identifier is not None
                else self._hash_ref(section, item)
            )
        if section == "paths":
            identifier = item.get("path_id")
            if identifier is not None:
                return f"path:{identifier}"
            return self._hash_ref(
                section,
                {
                    key: item.get(key)
                    for key in (
                        "project_id",
                        "entity_a_id",
                        "entity_b_id",
                        "entity_a",
                        "entity_b",
                        "relationship_id",
                        "step",
                    )
                },
            )
        if section == "messages":
            identifier = item.get("id", item.get("message_id"))
            scope = (item.get("project_id"), item.get("session_id"))
            if identifier is not None:
                return f"message:{scope[0] or ''}:{scope[1] or ''}:{identifier}"
            return self._hash_ref(section, item)
        if section == "documents":
            document_id = item.get("document_id", item.get("id", "document"))
            chunk = item.get("chunk_index", 0)
            return f"document:{document_id}:{chunk}"
        if section == "observation_supports":
            subject = item.get("subject")
            if isinstance(subject, dict):
                identifier = subject.get("identifier")
                if (
                    subject.get("kind") == "relationship_observation"
                    and isinstance(identifier, str)
                    and identifier.isdecimal()
                    and int(identifier) > 0
                ):
                    return f"observation_support:{identifier}"
        if section in {"web_discoveries", "web_reads"}:
            return self._hash_ref(section, self._source_identity(item))
        if section == "file_passages":
            return self._hash_ref(
                section,
                {
                    key: item.get(key)
                    for key in ("relative_path", "content_hash", "start_line", "end_line")
                },
            )
        if section == "command_outputs":
            return self._hash_ref(
                section, {key: item.get(key) for key in ("command", "content_hash")}
            )
        return self._hash_ref(section, item)

    @staticmethod
    def _hash_ref(section: str, item: object) -> str:
        payload = json.dumps(item, sort_keys=True, default=str, separators=(",", ":"))
        digest = hashlib.sha256(payload.encode()).hexdigest()[:24]
        return f"{section}:{digest}"

    @staticmethod
    def _source_identity(item: dict[str, Any]) -> dict[str, Any]:
        return {
            key: item.get(key)
            for key in (
                "source_kind",
                "url",
                "content_hash",
                "page_number",
                "start_line",
                "end_line",
            )
        }

    def _upsert(
        self,
        section: str,
        item: dict[str, Any],
        *,
        reference: str | None = None,
    ) -> str:
        value = deepcopy(item)
        ref = reference or self._reference_for_section(section, value)
        existing = self._records[section].get(ref)
        if existing is not None:
            merged = dict(existing)
            for key, incoming in value.items():
                if (
                    section == "documents"
                    and key == "content"
                    and isinstance(merged.get(key), str)
                    and merged[key].strip()
                    and isinstance(incoming, str)
                    and incoming.strip()
                ):
                    # A repeated chunk identity is the same evidence, not a
                    # reason to replace the first bounded passage with a
                    # differently-ranked duplicate.
                    continue
                if (
                    section == "web_discoveries"
                    and key in {"title", "snippet", "provider", "query", "rank"}
                    and merged.get(key) not in (None, "")
                ):
                    continue
                if (
                    key == "score"
                    and isinstance(merged.get(key), (int, float))
                    and isinstance(incoming, (int, float))
                ):
                    merged[key] = max(merged[key], incoming)
                else:
                    merged[key] = incoming
            value = merged
        self._records[section][ref] = value
        if ref not in self._orders[section]:
            self._orders[section].append(ref)
        return ref

    def _add_message(self, item: dict[str, Any]) -> str:
        message = deepcopy(item)
        if message.get("id") is None and message.get("message_id") is not None:
            message["id"] = message["message_id"]
        return self._upsert("messages", message)

    def _add_document(self, item: dict[str, Any]) -> str:
        return self._upsert("documents", item)

    def _add_entity_page(self, entity_ref: str) -> dict[str, Any]:
        return self._entity_pages.setdefault(
            entity_ref,
            {
                "entity_ref": entity_ref,
                "relationship_refs": [],
                "episode_refs": [],
                "evidence_refs": [],
            },
        )

    def _link_entity(self, identifier: Any) -> str | None:
        if identifier is None:
            return None
        return f"entity:{identifier}"

    def _add_entity(self, item: dict[str, Any]) -> str:
        value = deepcopy(item)
        value.pop("top_connections", None)
        ref = self._upsert("entities", value)
        self._add_entity_page(ref)
        return ref

    def _admit_evidence(self, value: dict[str, Any]) -> None:
        """Normalize embedded messages into canonical evidence references."""

        raw_refs = value.pop("evidence_refs", [])
        evidence_refs = list(raw_refs) if isinstance(raw_refs, (list, tuple)) else []
        evidence = value.pop("evidence", [])
        for message in evidence if isinstance(evidence, list) else []:
            if isinstance(message, dict):
                evidence_refs.append(self._add_message(message))
        if evidence_refs:
            value["evidence_refs"] = list(dict.fromkeys(evidence_refs))

    def _add_relationship(self, item: dict[str, Any]) -> str:
        value = deepcopy(item)
        self._admit_evidence(value)
        ref = self._upsert("relationships", value)
        for identifier in (
            value.get("source_entity_id"),
            value.get("target_entity_id"),
        ):
            entity_ref = self._link_entity(identifier)
            if entity_ref:
                page = self._add_entity_page(entity_ref)
                if ref not in page["relationship_refs"]:
                    page["relationship_refs"].append(ref)
                for evidence_ref in value.get("evidence_refs", []):
                    if evidence_ref not in page["evidence_refs"]:
                        page["evidence_refs"].append(evidence_ref)
        return ref

    def _add_activity(self, item: dict[str, Any]) -> str:
        """Retain a chronological entity activity with its supporting evidence."""

        value = deepcopy(item)
        self._admit_evidence(value)
        ref = self._upsert("activities", value)
        entity_ref = self._link_entity(value.get("entity_id"))
        if entity_ref:
            self._add_entity_page(entity_ref)
        return ref

    def _add_episode(
        self,
        item: dict[str, Any],
        *,
        group: dict[str, Any] | None = None,
    ) -> str:
        value = deepcopy(item)
        if group:
            for key in (
                "query",
                "entity_name",
                "entity_id",
                "similarity",
                "resolution",
            ):
                if key in group and key not in value:
                    value[key] = group[key]
        self._admit_evidence(value)
        ref = self._upsert("episodes", value)
        episode_id = value.get("episode_id", value.get("id"))
        if isinstance(episode_id, (str, int)) and str(episode_id).strip():
            self._add_system_hint(
                "read_episode_messages",
                {"episode_id": episode_id},
                "when message-level detail is needed",
                [ref],
            )
        for entity in (
            value.get("entities", []) if isinstance(value.get("entities"), list) else []
        ):
            if not isinstance(entity, dict):
                continue
            entity_ref = self._link_entity(entity.get("entity_id", entity.get("id")))
            if entity_ref:
                page = self._add_entity_page(entity_ref)
                if ref not in page["episode_refs"]:
                    page["episode_refs"].append(ref)
        return ref

    @staticmethod
    def _observation_id_from_bundle(value: object) -> int | None:
        if not isinstance(value, dict):
            return None
        subject = value.get("subject")
        if not isinstance(subject, dict):
            return None
        identifier = subject.get("identifier")
        if (
            subject.get("kind") != "relationship_observation"
            or not isinstance(identifier, str)
            or not identifier.isdecimal()
        ):
            return None
        observation_id = int(identifier)
        return observation_id if observation_id > 0 else None

    def _add_observation_support(self, bundle: dict[str, Any]) -> str:
        observation_id = self._observation_id_from_bundle(bundle)
        if observation_id is None:
            raise ValueError("observation evidence must identify one observation")
        return self._upsert("observation_supports", bundle)

    def _add_path(self, item: dict[str, Any]) -> str:
        value = deepcopy(item)
        raw_evidence = value.get("evidence")
        observation_ids: list[int] = []
        if isinstance(raw_evidence, list):
            retained_evidence = []
            for evidence in raw_evidence:
                observation_id = self._observation_id_from_bundle(evidence)
                if (
                    observation_id is None
                    and isinstance(evidence, dict)
                    and evidence.get("kind") == "relationship_observation"
                ):
                    candidate = evidence.get("observation_id")
                    if (
                        isinstance(candidate, int)
                        and not isinstance(candidate, bool)
                        and candidate > 0
                    ):
                        observation_id = candidate
                if observation_id is None:
                    retained_evidence.append(evidence)
                elif observation_id not in observation_ids:
                    observation_ids.append(observation_id)
            value["evidence"] = retained_evidence
        observation_refs = []
        for observation_id in observation_ids:
            observation_refs.append(
                self._add_observation_support(
                    {
                        "subject": {
                            "kind": "relationship_observation",
                            "identifier": str(observation_id),
                        },
                        "nodes": [],
                        "edges": [],
                    }
                )
            )
        if observation_refs:
            value["observation_refs"] = observation_refs
        self._admit_evidence(value)
        ref = self._upsert("paths", value)
        for observation_id, observation_ref in zip(observation_ids, observation_refs):
            self._add_system_hint(
                "read_relationship_observation_evidence",
                {"observation_id": observation_id},
                "when this path's durable support needs inspection",
                [ref, observation_ref],
            )
        return ref

    @staticmethod
    def _valid_url(value: object) -> bool:
        if not isinstance(value, str) or not value.strip():
            return False
        parsed = urlsplit(value.strip())
        return parsed.scheme in {"http", "https"} and bool(parsed.netloc)

    def _add_source(self, section: str, item: dict[str, Any]) -> str | None:
        if not self._valid_url(item.get("url")):
            return None
        return self._upsert(section, item)

    def _add_file_passage(self, item: object) -> str | None:
        """A passage of a catalogued file, from the source the tool recorded.

        Only an item carrying a source becomes an entry: a file the catalog
        leaves out is still read, but it is not cited.
        """

        source = item.get("source_context") if isinstance(item, dict) else None
        if not isinstance(source, dict) or not source.get("content_hash"):
            return None
        locator = source.get("locator") or {}
        metadata = source.get("metadata") or {}
        excerpt = source.get("excerpt")
        if not isinstance(excerpt, str) or not excerpt.strip():
            return None
        return self._upsert(
            "file_passages",
            {
                "relative_path": str(metadata.get("relative_path") or ""),
                "start_line": locator.get("start_line"),
                "end_line": locator.get("end_line"),
                "content": excerpt,
                "content_hash": source["content_hash"],
            },
        )

    def _add_command_output(self, item: object) -> str | None:
        """A finished command's output, from the source the tool recorded."""

        source = item.get("source_context") if isinstance(item, dict) else None
        if not isinstance(source, dict) or not source.get("content_hash"):
            return None
        metadata = source.get("metadata") or {}
        return self._upsert(
            "command_outputs",
            {
                "command": str(metadata.get("command") or "command"),
                "exit_code": metadata.get("exit_code"),
                "workspace": metadata.get("workspace"),
                "content": str(source.get("excerpt") or ""),
                "content_hash": source["content_hash"],
            },
        )

    def _record_action(self, tool_name: str, data: Any) -> str:
        payload = {"tool": tool_name, "data": data}
        ref = self._hash_ref("action", payload)
        self._actions.setdefault(
            ref,
            {
                "action_ref": ref,
                "tool": tool_name,
                "result": deepcopy(data),
            },
        )
        return ref

    def _add_system_hint(
        self,
        tool: str,
        arguments: dict[str, Any],
        when: str,
        references: list[str] | tuple[str, ...] = (),
    ) -> None:
        hint = {
            "audience": "system",
            "tool": tool,
            "arguments": deepcopy(arguments),
            "when": when,
            "references": list(references),
        }
        if hint not in self.possible_next_steps:
            self.possible_next_steps.append(hint)

    def set_summary(
        self, text: str | None, references: list[str] | tuple[str, ...] = ()
    ) -> None:
        if text is not None and (not isinstance(text, str) or not text.strip()):
            raise ValueError("notebook summary must be non-blank when provided")
        previous_summary = self.summary
        self.summary = NotebookSummary(
            text=" ".join(text.split()) if text is not None else None,
            references=list(dict.fromkeys(str(ref) for ref in references)),
        )
        if not self._fits_capacity():
            self.summary = previous_summary
            raise ValueError("notebook summary exceeds capacity")

    def _apply_unchecked(
        self, tool_name: str, result: dict[str, Any]
    ) -> NotebookApplyResult:
        """Normalize one result without evaluating capacity.

        Callers should use :meth:`apply`; this unchecked form exists so an
        update can be evaluated on an isolated candidate and adopted
        atomically.
        """

        if not isinstance(result, dict) or result.get("error"):
            self._last_applied_references = ()
            return NotebookApplyResult(False)
        data = result.get("data")
        if data is None or data == [] or data == {}:
            self._last_applied_references = ()
            return NotebookApplyResult(False)

        references: list[str] = []
        positions: list[tuple[int, str]] = []
        if tool_name == "search_knowledge_entities":
            for item in data if isinstance(data, list) else []:
                if isinstance(item, dict):
                    references.append(self._add_entity(item))
            for ref in dict.fromkeys(references):
                if not ref.startswith("entity:"):
                    continue
                entity_id = ref.removeprefix("entity:")
                self._add_system_hint(
                    "get_entity_relationships",
                    {"entity_id": int(entity_id) if entity_id.isdigit() else entity_id},
                    "when more relationship detail is needed",
                    [ref],
                )
                self._add_system_hint(
                    "search_episodes",
                    {"entity_id": int(entity_id) if entity_id.isdigit() else entity_id},
                    "when history or developments are needed",
                    [ref],
                )
                self._add_system_hint(
                    "get_entity_recent_activity",
                    {"entity_id": int(entity_id) if entity_id.isdigit() else entity_id},
                    "when what they have been doing lately is needed",
                    [ref],
                )
        elif tool_name == "search_knowledge_messages":
            for item in data if isinstance(data, list) else []:
                if isinstance(item, dict):
                    references.append(self._add_message(item))
        elif tool_name == "get_entity_relationships":
            for item in data if isinstance(data, list) else []:
                if isinstance(item, dict) and (
                    {"source", "target"}.issubset(item)
                    or {
                        "source_entity_id",
                        "target_entity_id",
                    }.issubset(item)
                ):
                    references.append(self._add_relationship(item))
        elif tool_name == "get_entity_recent_activity":
            for item in data if isinstance(data, list) else []:
                if (
                    isinstance(item, dict)
                    and not item.get("error")
                    and item.get("entity_id") is not None
                    and item.get("time") is not None
                ):
                    references.append(self._add_activity(item))
        elif tool_name == "find_relationship_path":
            for item in data if isinstance(data, list) else []:
                if isinstance(item, dict):
                    references.append(self._add_path(item))
        elif tool_name == "read_relationship_observation_evidence" and isinstance(data, dict):
            references.append(self._add_observation_support(data))
        elif tool_name in {"search_episodes", "read_recent_episodes"}:
            groups = data.get("results", []) if isinstance(data, dict) else []
            resolution = data.get("resolution") if isinstance(data, dict) else None
            for group in groups if isinstance(groups, list) else []:
                if not isinstance(group, dict):
                    continue
                if resolution is not None and "resolution" not in group:
                    group = {**group, "resolution": resolution}
                episodes = group.get("episodes", [])
                if isinstance(episodes, list) and episodes:
                    for item in episodes:
                        if isinstance(item, dict):
                            references.append(self._add_episode(item, group=group))
                elif group.get("id") is not None or group.get("message") is not None:
                    references.append(self._add_message(group))
            if isinstance(data, list):
                for item in data:
                    if not isinstance(item, dict):
                        continue
                    if (
                        item.get("episode_id") is not None
                        or item.get("summary") is not None
                        or (
                            item.get("id") is not None
                            and not any(
                                key in item
                                for key in (
                                    "message",
                                    "content",
                                    "role",
                                    "context",
                                )
                            )
                        )
                    ):
                        references.append(self._add_episode(item))
                    elif item.get("id") is not None or item.get("message") is not None:
                        references.append(self._add_message(item))
        elif tool_name == "list_events":
            groups = data.get("results", []) if isinstance(data, dict) else []
            for group in groups if isinstance(groups, list) else []:
                for item in group.get("events", []) if isinstance(group, dict) else []:
                    if isinstance(item, dict) and item.get("what"):
                        references.append(self._upsert("events", item))
        elif tool_name == "read_episode_messages":
            for item in data if isinstance(data, list) else []:
                if isinstance(item, dict):
                    if item.get("episode_id") and any(item.get(key) for key in
                            ("forget_note", "context_updates", "context_updated_by")):
                        references.append(self._add_episode(item))
                    else:
                        references.append(self._add_message(item))
        elif tool_name in {
            "list_project_documents",
            "get_project_document_info",
            "search_project_documents",
            "read_project_document",
        }:
            for position, item in enumerate(data if isinstance(data, list) else []):
                if isinstance(item, dict) and item.get("document_id") is not None:
                    ref = self._add_document(item)
                    references.append(ref)
                    positions.append((position, ref))
        elif tool_name in {"search_web", "search_news"}:
            section = "web_discoveries"
            for position, item in enumerate(data if isinstance(data, list) else []):
                if isinstance(item, dict):
                    item = dict(item)
                    item.setdefault(
                        "source_kind",
                        "news_search_result"
                        if tool_name == "search_news"
                        else "web_search_result",
                    )
                    ref = self._add_source(section, item)
                    if ref:
                        references.append(ref)
                        positions.append((position, ref))
                        self._add_system_hint(
                            "read_web_page",
                            {"url": item.get("url")},
                            "when the source is promising and exact evidence is needed",
                            [ref],
                        )
        elif tool_name == "read_web_page":
            for position, item in enumerate(data if isinstance(data, list) else []):
                if isinstance(item, dict):
                    item = dict(item)
                    item.setdefault("source_kind", "web_page")
                    ref = self._add_source("web_reads", item)
                    if ref:
                        references.append(ref)
                        positions.append((position, ref))
        # Positions follow how sources are captured: a read or a command is
        # item 0, and a grep's matches follow the result itself.
        elif tool_name == "read_project_file":
            ref = self._add_file_passage(data)
            if ref:
                references.append(ref)
                positions.append((0, ref))
        elif tool_name == "grep_project_files":
            matches = data.get("matches") if isinstance(data, dict) else None
            admitted = 0
            for position, match in enumerate(
                matches if isinstance(matches, list) else [], start=1
            ):
                if admitted >= _MAX_GREP_MATCHES_ADMITTED:
                    break
                ref = self._add_file_passage(match)
                if ref:
                    admitted += 1
                    references.append(ref)
                    positions.append((position, ref))
        elif tool_name in {"run_workspace_command", "run_approved_command"}:
            ref = self._add_command_output(data)
            if ref:
                references.append(ref)
                positions.append((0, ref))
        elif tool_name == "load_project_topic_context":
            for topic_data in data.values() if isinstance(data, dict) else []:
                if not isinstance(topic_data, dict):
                    continue
                for item in topic_data.get("messages", []):
                    if isinstance(item, dict):
                        topic_message = dict(item)
                        topic_message.setdefault("score", 1.0)
                        topic_message.setdefault(
                            "context",
                            [
                                {
                                    "role": topic_message.get("role", "assistant"),
                                    "timestamp": topic_message.get("timestamp", ""),
                                    "content": topic_message.get("message", ""),
                                    "is_hit": True,
                                }
                            ],
                        )
                        references.append(self._add_message(topic_message))
        elif tool_name in _ACTION_TOOLS or (
            isinstance(data, dict)
            and any(key in data for key in ("success", "status", "action"))
        ):
            references.append(self._record_action(tool_name, data))
        elif (
            tool_name in get_configurable_tool_names()
            and tool_name not in _NOTEBOOK_CONTROL_TOOLS
            and _has_content(data)
        ):
            # A tool no section handles (a task or service list, a Brain
            # read) is kept as an action. Otherwise the agent sees its result
            # for one step only, and the duplicate guard then turns the same
            # call away as already in the run.
            references.append(self._record_action(tool_name, data))

        self._last_applied_references = tuple(dict.fromkeys(references))
        if self._last_applied_references:
            self._contribution_history.append(
                (str(tool_name), self._last_applied_references)
            )
            self._contribution_history = self._contribution_history[-8:]
        return NotebookApplyResult(
            bool(references), self._last_applied_references, positions=tuple(positions)
        )

    def _adopt_from(self, candidate: "RunNotebook") -> None:
        """Adopt candidate state while retaining this notebook's policy hooks."""

        self.generation = candidate.generation
        self._records = candidate._records
        self._orders = candidate._orders
        self._entity_pages = candidate._entity_pages
        self._actions = candidate._actions
        self.possible_next_steps = candidate.possible_next_steps
        self.summary = candidate.summary
        self._previous_page = candidate._previous_page
        self.show_previous_page = candidate.show_previous_page
        self._last_applied_references = candidate._last_applied_references
        self._contribution_history = candidate._contribution_history

    def apply(self, tool_name: str, result: dict[str, Any]) -> NotebookApplyResult:
        """Apply one result atomically, rolling over once when it does not fit."""

        if not isinstance(result, dict) or result.get("error"):
            self._last_applied_references = ()
            return NotebookApplyResult(False)
        data = result.get("data")
        if data is None or data == [] or data == {}:
            self._last_applied_references = ()
            return NotebookApplyResult(False)

        before = self.fingerprint()
        candidate = self._working_copy()
        applied = candidate._apply_unchecked(tool_name, result)
        if candidate._fits_capacity():
            applied = NotebookApplyResult(
                before != candidate.fingerprint(),
                applied.references,
                positions=applied.positions,
            )
            self._adopt_from(candidate)
            return applied

        for carried in self._carryover_options():
            rolled = self._working_copy()
            try:
                rollover = rolled.rollover(
                    active_references=carried, recent_contributions=0
                )
            except ValueError:
                continue
            retried = rolled._apply_unchecked(tool_name, result)
            if retried.references and rolled._fits_capacity():
                applied = NotebookApplyResult(
                    before != rolled.fingerprint(),
                    retried.references,
                    True,
                    f"rolled_over:{rollover.generation}",
                    positions=retried.positions,
                )
                self._adopt_from(rolled)
                return applied

        self._last_applied_references = ()
        return NotebookApplyResult(
            False,
            (),
            False,
            "capacity",
        )

    def _carryover_options(self) -> Iterator[list[str]]:
        """Yield what a new page could keep, giving up the oldest evidence first.

        A result the agent just asked for outranks older evidence, which stays
        readable on the previous page. Recorded actions are always kept.
        """

        retained = self._retain_references(None, recent_contributions=3)
        actions = [ref for ref in retained if self._ref_section(ref) == "action"]
        evidence = [
            reference
            for section in _ALL_SECTIONS
            for reference in self._orders[section]
            if reference in retained
        ]
        for dropped in range(len(evidence) + 1):
            yield evidence[dropped:] + actions

    @staticmethod
    def _ref_section(reference: str) -> str | None:
        if not isinstance(reference, str):
            return None
        prefix = reference.split(":", 1)[0]
        prefix = {
            "entity": "entities",
            "relationship": "relationships",
            "activity": "activities",
            "episode": "episodes",
            "event": "events",
            "path": "paths",
            "message": "messages",
            "document": "documents",
            "observation_support": "observation_supports",
            "web_discovery": "web_discoveries",
            "web_read": "web_reads",
        }.get(prefix, prefix)
        if prefix in _ALL_SECTIONS or prefix == "action":
            return prefix
        return None

    @classmethod
    def is_primary_reference(cls, reference: str) -> bool:
        """Whether a reference is a primary source: a message, document
        passage, page read, file passage or command output."""

        return cls._ref_section(reference) in _PRIMARY_SECTIONS

    def _known_reference(self, reference: str) -> bool:
        section = self._ref_section(reference)
        return bool(
            section == "action"
            and reference in self._actions
            or section in _ALL_SECTIONS
            and reference in self._records[section]
            or reference in self._entity_pages
        )

    def resolve_reference(self, reference: str) -> str | None:
        """The notebook reference a shown handle (D2, WR1) or reference names.

        None when it names nothing this notebook holds.
        """

        internal = self._record_reference(reference)
        return internal if self._known_reference(internal) else None

    def validates_research_reference(self, reference: str) -> bool:
        """Accept admitted evidence references but reject discovery-only snippets.

        The model cites what the rendered notebook shows (WR1, often followed by
        a title), so those handles resolve to their records here.
        """

        reference = self._record_reference(reference)
        section = self._ref_section(reference)
        return section != "web_discoveries" and self._known_reference(reference)

    def research_record(self, reference: str) -> dict[str, Any] | None:
        """The admitted evidence record a reference (or shown handle) names."""

        internal = self._record_reference(reference)
        if not self.validates_research_reference(internal):
            return None
        section = self._ref_section(internal)
        record = self._records.get(section, {}).get(internal) if section else None
        return deepcopy(record) if record is not None else None

    def _record_reference(self, reference: str) -> str:
        if not isinstance(reference, str) or self._known_reference(reference):
            return reference
        from core.agent.notebook_renderer import rendered_handles

        handles = rendered_handles(self)
        text = reference.strip()
        for candidate in (text, re.split(r"[\s:,]", text, maxsplit=1)[0]):
            if candidate in handles:
                return handles[candidate]
        return reference

    def _dependency_references(self, section: str, item: dict[str, Any]) -> set[str]:
        dependencies: set[str] = set()
        for reference in item.get("evidence_refs", []):
            if isinstance(reference, str):
                dependencies.add(reference)
        if section == "paths":
            for reference in item.get("observation_refs", []):
                if isinstance(reference, str):
                    dependencies.add(reference)
        if section == "relationships":
            identifiers = (
                item.get("source_entity_id"),
                item.get("target_entity_id"),
            )
        elif section == "paths":
            identifiers = (
                item.get("entity_a_id"),
                item.get("entity_b_id"),
            )
        elif section == "episodes":
            identifiers = tuple(
                entity.get("entity_id", entity.get("id"))
                for entity in item.get("entities", [])
                if isinstance(entity, dict)
            )
        elif section == "activities":
            identifiers = (item.get("entity_id"),)
        else:
            identifiers = ()
        dependencies.update(
            f"entity:{identifier}"
            for identifier in identifiers
            if identifier is not None
        )
        return dependencies

    def _retain_references(
        self,
        active_references: list[str] | tuple[str, ...] | None,
        recent_contributions: int,
    ) -> set[str]:
        roots: list[str] = [
            ref for ref in (active_references or ()) if self._known_reference(ref)
        ]
        if recent_contributions:
            roots.extend(
                ref
                for ref in self._last_applied_references
                if self._known_reference(ref)
            )
            for _, references in self._contribution_history[-recent_contributions:]:
                roots.extend(references)
            roots.extend(
                ref for ref in self.summary.references if self._known_reference(ref)
            )

        retained = {ref for ref in roots if self._known_reference(ref)}
        for hint in self.possible_next_steps:
            if hint.get("audience") == "system" and any(
                isinstance(ref, str) and ref in retained
                for ref in hint.get("references", [])
            ):
                retained.update(
                    ref for ref in hint.get("references", []) if isinstance(ref, str)
                )
        changed = True
        while changed:
            changed = False
            for section in _ALL_SECTIONS:
                for reference in tuple(retained):
                    if self._ref_section(reference) != section:
                        continue
                    item = self._records[section].get(reference)
                    if not item:
                        continue
                    for dependency in self._dependency_references(section, item):
                        if (
                            self._known_reference(dependency)
                            and dependency not in retained
                        ):
                            retained.add(dependency)
                            changed = True
        return retained

    def _bounded_retained_references(self, retained: set[str]) -> set[str]:
        limits = self._capacity_limits()
        bounded: set[str] = set()
        for section in _ALL_SECTIONS:
            limit = limits[section]
            ordered = [ref for ref in self._orders[section] if ref in retained]
            bounded.update(ordered[-limit:])
        page_entities = [ref for ref in self._entity_pages if ref in retained]
        bounded.update(page_entities[-self.capacity.max_entities :])
        bounded.update(
            ref for ref in list(retained) if self._ref_section(ref) == "action"
        )
        actions = [ref for ref in self._actions if ref in bounded]
        bounded.difference_update(
            [ref for ref in bounded if self._ref_section(ref) == "action"]
        )
        bounded.update(actions[-self.capacity.max_actions :])
        return bounded

    def rollover(
        self,
        summary: str | None = None,
        *,
        active_references: list[str] | tuple[str, ...] | None = None,
        recent_contributions: int = 3,
    ) -> NotebookRolloverResult:
        """Start a bounded generation while retaining addressable context.

        The retained neighborhood is selected from explicitly active refs,
        recent tool contributions, and system hints, then expanded with the
        evidence and entity dependencies those objects require.
        """

        if recent_contributions < 0:
            raise ValueError("recent_contributions must not be negative")
        previous_page = self._copy_page(share_records=True)
        previous_page.show_previous_page = False
        retained = self._bounded_retained_references(
            self._retain_references(active_references, recent_contributions)
        )
        prior_entity_page_refs = list(self._entity_pages)
        for section in _ALL_SECTIONS:
            self._records[section] = {
                reference: self._records[section][reference]
                for reference in self._orders[section]
                if reference in retained
            }
            self._orders[section] = list(self._records[section])

        self._actions = {
            reference: action
            for reference, action in self._actions.items()
            if reference in retained
        }
        self._entity_pages = {}
        retained_entity_refs = [
            ref
            for ref in prior_entity_page_refs
            if ref in retained or ref in self._orders["entities"]
        ]
        for reference in retained_entity_refs[-self.capacity.max_entities :]:
            self._entity_pages[reference] = {
                "entity_ref": reference,
                "relationship_refs": [],
                "episode_refs": [],
                "evidence_refs": [],
            }
        for section in ("relationships", "episodes"):
            for reference in self._orders[section]:
                item = self._records[section][reference]
                for entity_ref in self._dependency_references(section, item):
                    if (
                        entity_ref.startswith("entity:")
                        and entity_ref in self._entity_pages
                    ):
                        page = self._entity_pages[entity_ref]
                        key = (
                            "relationship_refs"
                            if section == "relationships"
                            else "episode_refs"
                        )
                        page[key].append(reference)
                for evidence_ref in item.get("evidence_refs", []):
                    if (
                        isinstance(evidence_ref, str)
                        and evidence_ref in self._records["messages"]
                    ):
                        for page in self._entity_pages.values():
                            if (
                                reference
                                in page["relationship_refs"] + page["episode_refs"]
                            ):
                                if evidence_ref not in page["evidence_refs"]:
                                    page["evidence_refs"].append(evidence_ref)

        self.possible_next_steps = [
            hint
            for hint in self.possible_next_steps
            if any(
                isinstance(ref, str) and ref in retained
                for ref in hint.get("references", [])
            )
        ][: self.capacity.max_next_steps]
        summary_references = tuple(
            ref for ref in self.summary.references if ref in retained
        )
        if summary is not None and not summary_references:
            summary_references = tuple(
                ref for section in _ALL_SECTIONS for ref in self._orders[section]
            )[: self.capacity.max_next_steps]
        if summary is None:
            summary = (
                "Previous generation retained "
                f"{len(self._orders['entities'])} entities, "
                f"{len(self._orders['relationships'])} relationships, "
                f"{len(self._orders['episodes'])} episodes, and "
                f"{sum(len(self._orders[name]) for name in _EVIDENCE_SECTIONS)} evidence objects."
            )
            summary_references = tuple(
                ref for section in _ALL_SECTIONS for ref in self._orders[section]
            )[: self.capacity.max_next_steps]
        self.generation += 1
        normalized_summary = " ".join(summary.split()) if summary else None
        if (
            normalized_summary
            and len(normalized_summary) > self.capacity.max_summary_chars
        ):
            normalized_summary = (
                normalized_summary[: self.capacity.max_summary_chars - 1] + "…"
            )
        self.set_summary(normalized_summary, summary_references)
        self._previous_page = previous_page
        self.show_previous_page = False
        self._contribution_history = [("rollover", tuple(retained))]
        self._last_applied_references = ()
        return NotebookRolloverResult(
            self.generation,
            tuple(ref for section in _ALL_SECTIONS for ref in self._orders[section]),
            tuple(self.summary.references),
        )

    def render(self, *, show_previous: bool | None = None) -> str:
        """Render this notebook for a model-facing prompt view."""

        from core.agent.notebook_renderer import render_notebook

        return render_notebook(self, show_previous=show_previous)

    def has_any(self) -> bool:
        return bool(
            any(self._orders[section] for section in _ALL_SECTIONS)
            or self._actions
            or self.summary.text
        )

    def has_admitted_evidence(self) -> bool:
        """Whether retained notebook evidence can ground an investigation.

        Structured Knowledge retrieval remains usable evidence. Entity profiles,
        document metadata, unread web discoveries, action records, and summary
        prose are model-visible context, but do not establish that an
        investigation observed useful evidence.
        """

        return any(
            self._orders[section] for section in _GROUNDED_KNOWLEDGE_SECTIONS
        ) or any(
            self._record_has_text(item)
            for section in (
                "messages", "documents", "web_reads", "file_passages", "command_outputs",
            )
            for item in self._section_values(section)
        ) or any(
            self._observation_support_has_text(item)
            for item in self._section_values("observation_supports")
        )

    @staticmethod
    def _record_has_text(item: dict[str, Any]) -> bool:
        """Return whether one direct result contains model-visible content."""

        for key in ("message", "content", "excerpt"):
            value = item.get(key)
            if isinstance(value, str) and value.strip():
                return True
        context = item.get("context")
        return isinstance(context, list) and any(
            isinstance(entry, dict)
            and isinstance(entry.get("content"), str)
            and entry["content"].strip()
            for entry in context
        )

    @staticmethod
    def _observation_support_has_text(bundle: dict[str, Any]) -> bool:
        """Require expanded observation evidence rather than a path placeholder."""

        nodes = bundle.get("nodes")
        return isinstance(nodes, list) and any(
            isinstance(node, dict)
            and isinstance(node.get("excerpt"), str)
            and node["excerpt"].strip()
            for node in nodes
        )

    def fingerprint(self) -> str:
        # Serializing reads the state without changing it, so it needs no copy.
        return json.dumps(
            self._state(), sort_keys=True, default=str, separators=(",", ":")
        )

    def as_dict(self) -> dict[str, Any]:
        """A detached copy of this page's state."""

        return deepcopy(self._state())

    def _state(self) -> dict[str, Any]:
        """This page's state, sharing the live records."""

        def section(name: str) -> dict[str, Any]:
            return {
                reference: self._records[name][reference]
                for reference in self._orders[name]
            }

        return {
            "generation": self.generation,
            "knowledge": {name: section(name) for name in _KNOWLEDGE_SECTIONS},
            "evidence": {
                "messages": section("messages"),
                "documents": section("documents"),
                "observation_supports": section("observation_supports"),
                "web": {
                    "discoveries": section("web_discoveries"),
                    "reads": section("web_reads"),
                },
                "files": section("file_passages"),
                "commands": section("command_outputs"),
            },
            "entity_pages": self._entity_pages,
            "actions": self._actions,
            "possible_next_steps": self.possible_next_steps,
            "summary": self.summary.as_dict(),
        }

    def clear(self) -> None:
        for section in _ALL_SECTIONS:
            self._records[section].clear()
            self._orders[section].clear()
        self._entity_pages.clear()
        self._actions.clear()
        self.possible_next_steps.clear()
        self.summary = NotebookSummary()
        self._previous_page = None
        self.show_previous_page = False
        self._last_applied_references = ()
        self._contribution_history.clear()
