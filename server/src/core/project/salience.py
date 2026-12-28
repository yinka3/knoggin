"""Salience: what one project is focused on now.

Salience is project memory, kept by code with no model calls (the
project_salience_citations table). Scores are read, never stored, so they cannot drift from what they
count. An entity's score in a project is the sum of:

- 1 for each of the user's messages in the project that mentions it,
- 0.5 for each answer that cited it, directly or through a cited message
  that mentions it,

each halving every 14 days, plus 0.5 while a block of the project's current
Context rests on a message that mentions it.

A forgotten message counts for nothing at once: its mentions are skipped,
and the citations it asked for or was named in are deleted. The agent's own
messages count only when an answer cites them, so the agent cannot raise what
it talks about. Only active entities the project still knows are scored; a
merged entity's signals count for the entity it was merged into.

Salience orders entity search and names what the project has been about
lately in the agent's prompt.
"""

from __future__ import annotations

import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence

from common.scoping import require_scope_value

HALF_LIFE_DAYS = 14
# Past eight half-lives a signal is worth under half a percent.
LOOKBACK_DAYS = 8 * HALF_LIFE_DAYS
MENTION_WEIGHT = 1.0
CITATION_WEIGHT = 0.5
CONTEXT_WEIGHT = 0.5
# Roughly two recent mentions, or one and the Context.
FOCUS_MIN_SCORE = 1.5
FOCUS_LIMIT = 5
_DAY_MS = 86_400_000
_ENTITY_FIELDS = ("source_entity_id", "target_entity_id", "entity_a_id", "entity_b_id")


def _positive_int(value: Any) -> Optional[int]:
    try:
        number = int(value)
    except (TypeError, ValueError):
        return None
    return number if number > 0 else None


def cited_targets(
    references: Iterable[str],
    record_for: Callable[[str], Optional[Dict[str, Any]]],
) -> tuple[list[int], list[int]]:
    """The message and entity IDs an answer's cited notebook references name.

    A message reference reads ``message:<project>:<chat>:<id>``, an entity
    reference ``entity:<id>``; a cited relationship or path names its ends in
    its notebook record.
    """

    message_ids: dict[int, None] = {}
    entity_ids: dict[int, None] = {}
    for reference in references:
        kind, _, rest = reference.partition(":")
        if kind == "message":
            message_id = _positive_int(rest.rpartition(":")[2])
            if message_id:
                message_ids[message_id] = None
        elif kind == "entity":
            entity_id = _positive_int(rest)
            if entity_id:
                entity_ids[entity_id] = None
        elif kind in ("relationship", "path"):
            record = record_for(reference) or {}
            for field in _ENTITY_FIELDS:
                entity_id = _positive_int(record.get(field))
                if entity_id:
                    entity_ids[entity_id] = None
    return list(message_ids), list(entity_ids)


_SCORES = """
WITH signals AS (
    SELECT ref.entity_id,
           %(mention)s * power(
               0.5, (%(now_ms)s - message.timestamp_ms) / %(half_life_ms)s::float8
           ) AS weight
    FROM public.messages AS message
    JOIN public.message_entity_refs AS ref ON ref.message_id = message.message_id
    WHERE message.project_id = %(project_id)s
      AND message.user_name = %(user_name)s
      AND message.role = 'user'
      AND message.forgotten_at IS NULL
      AND message.lifecycle_state <> 'superseded'
      AND message.timestamp_ms BETWEEN %(since_ms)s AND %(now_ms)s
    UNION ALL
    SELECT COALESCE(ref.entity_id, citation.entity_id),
           %(citation)s * power(
               0.5,
               (%(now_ms)s - extract(epoch FROM citation.cited_at) * 1000)
               / %(half_life_ms)s::float8
           )
    FROM public.project_salience_citations AS citation
    LEFT JOIN public.messages AS cited
           ON cited.message_id = citation.cited_message_id
    LEFT JOIN public.message_entity_refs AS ref
           ON ref.message_id = citation.cited_message_id
    WHERE citation.project_id = %(project_id)s
      AND citation.cited_at >= to_timestamp(%(since_ms)s / 1000.0)
      AND (citation.entity_id IS NOT NULL
           OR (cited.forgotten_at IS NULL AND ref.entity_id IS NOT NULL))
    UNION ALL
    SELECT DISTINCT ref.entity_id, %(context)s
    FROM public.project_contexts AS context
    JOIN public.project_context_revision_blocks AS shown
      ON shown.revision_id = context.current_revision_id
     AND shown.project_id = context.project_id
    JOIN public.project_context_block_supports AS support
      ON support.block_id = shown.block_id AND support.project_id = shown.project_id
    JOIN public.messages AS supporting
      ON supporting.message_id = support.message_id AND supporting.forgotten_at IS NULL
    JOIN public.message_entity_refs AS ref ON ref.message_id = support.message_id
    WHERE context.project_id = %(project_id)s AND context.user_name = %(user_name)s
)
SELECT entity.entity_id, entity.canonical_name, known.topic,
       sum(signals.weight)::float8 AS score
FROM signals
JOIN public.entities AS signalled ON signalled.entity_id = signals.entity_id
JOIN public.entities AS entity
  ON entity.entity_id = COALESCE(signalled.redirect_entity_id, signalled.entity_id)
 AND entity.status = 'active' AND entity.user_name = %(user_name)s
JOIN public.project_entity_contexts AS known
  ON known.entity_id = entity.entity_id AND known.project_id = %(project_id)s
WHERE %(entity_ids)s::bigint[] IS NULL OR entity.entity_id = ANY(%(entity_ids)s::bigint[])
GROUP BY entity.entity_id, entity.canonical_name, known.topic
HAVING sum(signals.weight) >= %(min_score)s
ORDER BY score DESC, entity.entity_id
LIMIT %(limit)s
"""


class SalienceStore:
    """Salience in one project, for one user."""

    def __init__(self, client, *, user_name: str, project_id: str) -> None:
        self.client = client
        self.user_name = require_scope_value(user_name, "user_name", "SalienceStore")
        self.project_id = require_scope_value(project_id, "project_id", "SalienceStore")

    async def scores(
        self,
        *,
        entity_ids: Optional[Sequence[int]] = None,
        min_score: float = 0.0,
        limit: int = 100,
        now_ms: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """The highest current scores, or those of ``entity_ids``, highest first."""

        if entity_ids is not None and not entity_ids:
            return []
        now_ms = int(time.time() * 1000) if now_ms is None else now_ms
        rows = await self.client.fetch_all(
            _SCORES,
            {
                "project_id": self.project_id,
                "user_name": self.user_name,
                "mention": MENTION_WEIGHT,
                "citation": CITATION_WEIGHT,
                "context": CONTEXT_WEIGHT,
                "now_ms": now_ms,
                "since_ms": now_ms - LOOKBACK_DAYS * _DAY_MS,
                "half_life_ms": HALF_LIFE_DAYS * _DAY_MS,
                "entity_ids": list(entity_ids) if entity_ids is not None else None,
                "min_score": min_score,
                "limit": limit,
            },
        )
        return [dict(row) for row in rows or []]

    async def focus(self, *, now_ms: Optional[int] = None) -> List[Dict[str, Any]]:
        """What the project has been about lately, for the agent's prompt."""

        return await self.scores(min_score=FOCUS_MIN_SCORE, limit=FOCUS_LIMIT, now_ms=now_ms)

    async def record_citations(
        self,
        *,
        agent_run_id: str,
        question_message_id: int,
        message_ids: Sequence[int] = (),
        entity_ids: Sequence[int] = (),
    ) -> None:
        """Keep what one answer cited. Repeating a run's citations changes nothing."""

        agent_run_id = require_scope_value(
            agent_run_id, "agent_run_id", "SalienceStore.record_citations"
        )
        params = {
            "project_id": self.project_id,
            "user_name": self.user_name,
            "run_id": agent_run_id,
            "question": question_message_id,
        }
        # Only the user's own live messages and entities, in this project.
        scope = """
            FROM public.projects AS project
            JOIN public.messages AS question
              ON question.message_id = %(question)s
             AND question.project_id = project.project_id
             AND question.user_name = project.user_name
             AND question.forgotten_at IS NULL
        """
        if message_ids:
            await self.client.execute(
                f"""
                INSERT INTO public.project_salience_citations
                    (project_id, agent_run_id, question_message_id, cited_message_id)
                SELECT project.project_id, %(run_id)s, question.message_id,
                       cited.message_id
                {scope}
                JOIN public.messages AS cited
                  ON cited.message_id = ANY(%(cited)s::bigint[])
                 AND cited.user_name = project.user_name
                 AND cited.forgotten_at IS NULL
                WHERE project.project_id = %(project_id)s
                  AND project.user_name = %(user_name)s
                ON CONFLICT DO NOTHING
                """,
                params | {"cited": list(message_ids)},
            )
        if entity_ids:
            await self.client.execute(
                f"""
                INSERT INTO public.project_salience_citations
                    (project_id, agent_run_id, question_message_id, entity_id)
                SELECT project.project_id, %(run_id)s, question.message_id,
                       entity.entity_id
                {scope}
                JOIN public.entities AS entity
                  ON entity.entity_id = ANY(%(entities)s::bigint[])
                 AND entity.user_name = project.user_name
                WHERE project.project_id = %(project_id)s
                  AND project.user_name = %(user_name)s
                ON CONFLICT DO NOTHING
                """,
                params | {"entities": list(entity_ids)},
            )


def focus_text(focus: Sequence[Dict[str, Any]]) -> str:
    """One line per entity, with its topic."""

    return "\n".join(
        f"- {row['canonical_name']} (topic: {row['topic']})" for row in focus
    )


async def forget_messages_in_salience(cursor, *, message_ids: Sequence[int]) -> None:
    """A forgotten message stops counting: citations it asked for or named go."""

    if not message_ids:
        return
    await cursor.execute(
        """
        DELETE FROM public.project_salience_citations
        WHERE question_message_id = ANY(%(message_ids)s)
           OR cited_message_id = ANY(%(message_ids)s)
        """,
        {"message_ids": list(message_ids)},
    )
