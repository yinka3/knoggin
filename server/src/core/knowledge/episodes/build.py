"""Project-scoped, multi-proposal episode window construction.

This owns the model-facing representation. Database rows stay in persistence;
the model receives a compact evidence brief with stable local references only.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import tzinfo
from typing import Any

from common.schema.episode.generation import (
    EpisodeDecision,
    LLMEpisodeWindowDecision,
)
from common.schema.episode.models import (
    Episode,
    EpisodeEvent,
    EpisodeNarrativeLimitError,
    MessageEpisode,
)
from common.utils.local_references import resolve_local_id
from common.utils.time_utils import local_time, user_zone, zone_name
from core.knowledge.episodes.policy import (
    EpisodeGenerationPolicy,
    estimate_source_tokens,
)


@dataclass(slots=True)
class ProjectEpisodeBuild:
    """Build new immutable episodes from one frozen semantic window."""

    project_id: str
    policy: EpisodeGenerationPolicy
    messages: list[dict[str, Any]]
    build_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    local_message_ids: dict[int, str] = field(default_factory=dict)
    message_ids_by_local: dict[str, int] = field(default_factory=dict)
    decisions: list[EpisodeDecision] = field(default_factory=list)
    final_episodes: list[Episode] = field(default_factory=list)
    # Reasons for model proposals that failed validation and were dropped.
    rejected_proposals: list[str] = field(default_factory=list)
    # The user's clock: sent times are shown on it, so "today" is their day.
    zone: tzinfo = field(default_factory=user_zone)

    @property
    def message_ids(self) -> list[int]:
        return [int(message["message_id"]) for message in self.messages]

    def prepare_local_references(self) -> None:
        self.messages.sort(key=self._source_order_key)
        ids = self.message_ids
        if len(ids) != len(set(ids)):
            raise ValueError("project episode window contains duplicate messages")
        if not all(message.get("session_id") for message in self.messages):
            raise ValueError("project episode messages require source session IDs")
        self.local_message_ids = {
            message_id: f"message:{position}"
            for position, message_id in enumerate(ids, start=1)
        }
        self.message_ids_by_local = {
            local: message_id for message_id, local in self.local_message_ids.items()
        }

    def evidence_brief(self) -> str:
        """Render readable window evidence instead of a persistence payload."""

        if not self.local_message_ids:
            raise ValueError("episode local references have not been prepared")
        lines = [
            "PROJECT EPISODE EVIDENCE CATALOG",
            "Use only catalog handles that appear below. Group only genuinely coherent material.",
            "A paired user/assistant turn is one conversational unit.",
            f"Sent times are the user's local time ({zone_name(self.zone)}).",
            "",
            "SOURCE MESSAGES:",
        ]
        last_session: str | None = None
        for position, message in enumerate(self.messages, start=1):
            session_id = str(message["session_id"])
            if session_id != last_session:
                lines.extend(("", f"Session {session_id}:"))
                last_session = session_id
            message_id = int(message["message_id"])
            local = self.local_message_ids[message_id]
            role = str(message.get("role") or "message").upper()
            if role == "ASSISTANT" and message.get("exchange_outcome") == "clarification":
                role = "ASSISTANT CLARIFICATION (UNRESOLVED QUESTION)"
            content = " ".join(str(message.get("content") or "").split())
            sent_at = self._sent_at(message)
            lines.append(f"[{local}] source-position={position}{sent_at} {role}: {content}")
            if message.get("user_msg_id"):
                paired_local = self.local_message_ids.get(int(message["user_msg_id"]))
                if paired_local:
                    lines.append(f"  evidence: paired-with {paired_local}")
        return "\n".join(lines)

    def apply_llm_output(
        self, output: LLMEpisodeWindowDecision
    ) -> list[EpisodeDecision]:
        if not isinstance(output, LLMEpisodeWindowDecision):
            raise TypeError("ProjectEpisodeBuild requires LLMEpisodeWindowDecision")
        decisions: list[EpisodeDecision] = []
        used_sources: set[int] = set()
        source_ids = set(self.message_ids)
        self.rejected_proposals = []
        for index, proposal in enumerate(output.proposals):
            # One invalid proposal must not discard the valid ones or fail the
            # whole window; its messages simply get no Episode this time.
            try:
                influences = [
                    int(resolve_local_id(item, self.message_ids_by_local))
                    for item in proposal.message_influences
                ]
                decision = EpisodeDecision.model_validate(
                    {
                        **proposal.model_dump(exclude={"events"}),
                        "message_influences": influences,
                        "events": self._resolve_events(index, proposal.events, influences),
                    }
                )
                # Narrative overflow is repaired by the generator, not dropped.
                decision.validate_narrative_character_limit(
                    self.policy.max_narrative_chars
                )
                selected = set(decision.message_influences)
                if not selected.issubset(source_ids):
                    raise ValueError("episode proposal references a message outside the window")
                if selected.intersection(used_sources):
                    raise ValueError("episode proposals cannot share source messages")
                selected_messages = [
                    message
                    for message in self.messages
                    if int(message["message_id"]) in selected
                ]
                self._validate_source_limits(selected_messages)
            except EpisodeNarrativeLimitError:
                raise
            except ValueError as exc:
                self.rejected_proposals.append(f"proposal {index + 1}: {exc}")
                continue
            used_sources.update(selected)
            decisions.append(decision)
        self.decisions = decisions
        return decisions

    def _resolve_events(
        self, index: int, events: list, influences: list[int]
    ) -> list[EpisodeEvent]:
        """Keep events whose sources are this Episode's own messages."""

        kept = []
        for number, event in enumerate(events, start=1):
            try:
                sources = [
                    int(resolve_local_id(item, self.message_ids_by_local))
                    for item in event.sources
                ]
                if not set(sources).issubset(influences):
                    raise ValueError("cites a message outside its Episode")
                kept.append(
                    EpisodeEvent.model_validate(
                        {**event.model_dump(exclude={"sources"}), "source_message_ids": sources}
                    )
                )
            except ValueError as exc:
                self.rejected_proposals.append(
                    f"proposal {index + 1} event {number}: {exc}"
                )
        return kept

    def _validate_source_limits(self, source_messages: list[dict[str, Any]]) -> None:
        if not source_messages:
            raise ValueError("episode proposals require source messages")
        exchanges = {
            int(message.get("user_msg_id") or message["message_id"])
            if message.get("role") == "assistant"
            else int(message["message_id"])
            for message in source_messages
        }
        if len(exchanges) == 1:
            # One exchange cannot be split further, so it is always a valid
            # Episode even when a large paste exceeds the size limits.
            return
        if len(source_messages) > self.policy.max_episode_source_messages:
            raise ValueError(
                "episode proposal exceeds the configured source message limit"
            )
        if estimate_source_tokens(source_messages) > self.policy.max_episode_source_tokens:
            raise ValueError(
                "episode proposal exceeds the configured source token limit"
            )

    def _sent_at(self, message: dict[str, Any]) -> str:
        timestamp_ms = message.get("timestamp_ms")
        if timestamp_ms is None:
            return ""
        sent = local_time(int(timestamp_ms), self.zone)
        return f" sent={sent:%Y-%m-%d %H:%M:%S}"

    @staticmethod
    def _source_order_key(message: dict[str, Any]) -> tuple[bool, int, int]:
        return (
            message.get("timestamp_ms") is None,
            message.get("timestamp_ms") or 0,
            int(message["message_id"]),
        )

    def repair_brief(self, output: LLMEpisodeWindowDecision) -> str:
        """Render the rejected draft as readable repair input, never JSON."""

        lines = [self.evidence_brief(), "", "DRAFT PROPOSALS TO COMPRESS:"]
        for index, proposal in enumerate(output.proposals, start=1):
            lines.append(f"Proposal {index}:")
            lines.append("Messages: " + ", ".join(proposal.message_influences))
            lines.append("Summary: " + proposal.summary)
            for label, values in (
                ("New developments", proposal.new_developments),
                ("Updates", proposal.updates),
                ("Unresolved", proposal.unresolved),
            ):
                if values:
                    lines.append(f"{label}: " + " | ".join(values))
        return "\n".join(lines)

    def create_episodes(self) -> list[Episode]:
        """Materialize validated new episodes with stable source-derived IDs."""

        episodes: list[Episode] = []
        for decision in self.decisions:
            selected = set(decision.message_influences)
            source_messages = [
                message
                for message in self.messages
                if int(message["message_id"]) in selected
            ]
            if len(source_messages) != len(decision.message_influences):
                raise ValueError("episode proposal references a message outside the window")
            current = [
                MessageEpisode(
                    message_id=int(message["message_id"]),
                    session_id=str(message["session_id"]),
                    message_position=index,
                )
                for index, message in enumerate(source_messages)
            ]
            episode_id = str(
                uuid.uuid5(
                    uuid.NAMESPACE_URL,
                    "knoggin:episode:"
                    f"{self.project_id}:"
                    f"{','.join(str(item.message_id) for item in current)}",
                )
            )
            episodes.append(
                Episode(
                    episode_id=episode_id,
                    project_id=self.project_id,
                    summary=decision.summary,
                    new_developments=decision.new_developments,
                    updates=decision.updates,
                    unresolved=decision.unresolved,
                    messages=current,
                    events=decision.events,
                    generator_metadata={"episode_policy": self.policy.metadata()},
                )
            )
        self.final_episodes = episodes
        return episodes

    def attach_embeddings(self, embeddings: list[list[float]]) -> list[Episode]:
        if len(embeddings) != len(self.final_episodes):
            raise RuntimeError("episode embedding service returned an invalid result")
        self.final_episodes = [
            episode.validated_copy(update={"embedding": embedding})
            for episode, embedding in zip(self.final_episodes, embeddings)
        ]
        return self.final_episodes
