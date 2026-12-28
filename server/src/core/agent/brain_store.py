"""Persistence for the agent Brain's learned items (the brain_items table).

Counts move in small steps and are re-scored in SQL after each run:

- Track record: strength is the smoothed share of calls whose results were
  cited, (cited + 1) / (calls + 2); it is active after three calls.
- Vocabulary: each clean rewording observed, and each search it helped,
  counts as a success; a search it changed that went uncited counts as a
  failure. Strength is successes / (successes + failures + 1). It becomes
  active after two successes at strength 0.5 or more, and is retired after
  three failures below 0.25.

Supports tie an item to what taught or confirmed it (brain_item_supports), so
the module-level functions at the end can carry a correction to the Brain
inside the correcting transaction.
"""

from __future__ import annotations

import json
import re
from typing import Any, Collection, Dict, List, Sequence

from common.scoping import require_scope_value
from common.utils.agent_identity import (
    EDITABLE_BRAIN_SECTIONS,
    normalize_agent_brain,
    normalize_agent_brain_for_read,
    replace_brain_section,
)
from core.agent.brain_outcomes import (
    GUESS_KEY,
    BrainOutcome,
    tool_key,
    vocabulary_key,
    vote_question_type,
)

# Each agent keeps this many recent labelled questions to guess from.
MAX_QUESTION_EXAMPLES = 300
_NEIGHBOURS = 7

_RESCORE = """
    UPDATE public.brain_items AS item
    SET strength = CASE
            WHEN item.item_key LIKE 'tools:%%' THEN (item.successes + 1.0) / (item.uses + 2.0)
            ELSE item.successes / (item.successes + item.failures + 1.0)
        END,
        status = CASE
            WHEN item.item_key LIKE 'tools:%%' THEN
                CASE WHEN item.uses >= 3 THEN 'active' ELSE 'candidate' END
            WHEN item.failures >= 3
                 AND item.successes / (item.successes + item.failures + 1.0) < 0.25
                THEN 'retired'
            WHEN item.successes >= 2
                 AND item.successes / (item.successes + item.failures + 1.0) >= 0.5
                THEN 'active'
            ELSE 'candidate'
        END,
        updated_at = now()
    WHERE item.user_name = %(user_name)s
      AND item.agent_id = %(agent_id)s
      AND item.item_key = ANY(%(keys)s)
"""
_RESCORE_BY_ID = _RESCORE.replace(
    "item.item_key = ANY(%(keys)s)", "item.item_id = ANY(%(item_ids)s::uuid[])"
)
# The layers the brain stage writes and judges, and what it may re-check.
CONSOLIDATED_LAYERS = ("user_model", "track_record")
# Items the brain stage lists for a window: the nearest to its messages
# first, then the strongest, up to the total.
_NEAREST_LISTED = 15
_LISTED = 30
# Vectors are 768-wide (brain_items.embedding); another size is not stored.
EMBEDDING_DIMENSIONS = 768


def similarity_text(layer: str, payload: Dict[str, Any]) -> str | None:
    """What an item says, for comparing it with others; None if not compared."""

    if layer == "user_model":
        return str(payload.get("statement") or "").strip() or None
    if layer == "track_record" and payload.get("kind") == "domain":
        topic = str(payload.get("topic") or "").strip()
        lesson = str(payload.get("lesson") or "").strip()
        return f"{topic}: {lesson}" if topic and lesson else None
    return None


def _vector(values: Sequence[float]) -> str:
    return "[" + ",".join(repr(float(value)) for value in values) + "]"


def normalize_text(text: object) -> str:
    """Lowercase words only, for comparing and keying what a model wrote."""
    return " ".join(re.sub(r"[^\w\s'-]", " ", str(text or "").casefold()).split())[:250]


def same_content(layer: str, old: Dict[str, Any], new: Dict[str, Any]) -> bool:
    """Whether two versions of an item under one key teach the same thing.

    The key holds what a lesson is about; this compares what it says: a
    domain lesson's lesson, a statement's wording. Keywords may differ
    between versions of one lesson.
    """
    field_name = "statement" if layer == "user_model" else "lesson"
    return normalize_text(old.get(field_name)) == normalize_text(new.get(field_name))


def _payload(value: Any) -> Dict[str, Any]:
    return json.loads(value) if isinstance(value, str) else dict(value or {})


class BrainStore:
    """One agent's learned items."""

    def __init__(self, client, *, user_name: str, agent_id: str) -> None:
        self.client = client
        self.user_name = require_scope_value(user_name, "user_name", "BrainStore")
        self.agent_id = require_scope_value(agent_id, "agent_id", "BrainStore")

    def _params(self, **extra: Any) -> Dict[str, Any]:
        return {"user_name": self.user_name, "agent_id": self.agent_id, **extra}

    async def record(
        self,
        outcome: BrainOutcome,
        *,
        project_id: str,
        support_message_id: int | None = None,
    ) -> None:
        """Apply one run's lessons in a single transaction.

        Vocabulary the run taught or confirmed cites ``support_message_id``,
        the user message the run answered.
        """
        if outcome.is_empty():
            return
        touched: List[str] = []
        supported: List[str] = []
        async with self.client.transaction() as cursor:
            for use in outcome.tool_uses:
                key = tool_key(use.question_type, use.tool)
                await cursor.execute(
                    _UPSERT,
                    self._params(
                        layer="track_record", key=key,
                        payload=json.dumps({
                            "question_type": use.question_type, "tool": use.tool,
                        }),
                        project_id=project_id, uses=use.calls, successes=use.cited,
                        failures=0, confirmed=False,
                    ),
                )
                touched.append(key)
            for pair in outcome.rewordings:
                key = vocabulary_key(pair.user_term, pair.canonical_term)
                await cursor.execute(
                    _UPSERT,
                    self._params(
                        layer="vocabulary", key=key,
                        payload=json.dumps({
                            "user_term": pair.user_term,
                            "canonical_term": pair.canonical_term,
                        }),
                        project_id=project_id, uses=0, successes=1, failures=0,
                        confirmed=True,
                    ),
                )
                touched.append(key)
                supported.append(key)
            for result in outcome.vocabulary_results:
                await cursor.execute(
                    """
                    UPDATE public.brain_items
                    SET uses = uses + 1,
                        successes = successes + %(success)s,
                        failures = failures + %(failure)s,
                        last_confirmed_at = CASE WHEN %(success)s = 1
                            THEN now() ELSE last_confirmed_at END
                    WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
                      AND layer = 'vocabulary' AND item_key = %(key)s
                    """,
                    self._params(
                        key=result.item_key,
                        success=int(result.cited), failure=int(not result.cited),
                    ),
                )
                touched.append(result.item_key)
                if result.cited:
                    supported.append(result.item_key)
            if outcome.shown_item_ids and support_message_id is not None:
                # Every shown item is recorded; only the ones the answer
                # followed are marked used. A row that turns used here is
                # returned, so each item counts one use per message.
                await cursor.execute(
                    """
                    INSERT INTO public.brain_item_exposures AS exposure (
                        item_id, project_id, user_message_id, used
                    )
                    SELECT item.item_id, %(project_id)s, %(message_id)s,
                           item.item_id = ANY(%(used_ids)s::uuid[])
                    FROM public.brain_items AS item
                    WHERE item.user_name = %(user_name)s AND item.agent_id = %(agent_id)s
                      AND item.item_id = ANY(%(item_ids)s::uuid[])
                    ON CONFLICT (item_id, project_id, user_message_id) DO UPDATE
                    SET used = true
                    WHERE EXCLUDED.used AND NOT exposure.used
                    RETURNING exposure.item_id, exposure.used
                    """,
                    self._params(
                        project_id=project_id, message_id=support_message_id,
                        item_ids=list(outcome.shown_item_ids),
                        used_ids=list(outcome.used_item_ids),
                    ),
                )
                newly_used = [
                    str(row["item_id"]) for row in await cursor.fetchall() if row["used"]
                ]
                # Vocabulary and tool statistics count their own uses.
                if newly_used:
                    await cursor.execute(
                        """
                        UPDATE public.brain_items
                        SET uses = uses + 1, updated_at = now()
                        WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
                          AND item_id = ANY(%(item_ids)s::uuid[])
                          AND layer <> 'vocabulary' AND item_key NOT LIKE 'tools:%%'
                        """,
                        self._params(item_ids=newly_used),
                    )
            if outcome.question_example is not None:
                example = outcome.question_example
                await cursor.execute(
                    """
                    INSERT INTO public.brain_question_examples (
                        user_name, agent_id, project_id, user_message_id,
                        question_type, embedding, embedding_fingerprint
                    )
                    SELECT %(user_name)s, agent.agent_id, %(project_id)s, %(message_id)s,
                           %(question_type)s, %(embedding)s::vector, %(fingerprint)s
                    FROM public.agents AS agent
                    WHERE agent.agent_id = %(agent_id)s AND agent.user_name = %(user_name)s
                    """,
                    self._params(
                        project_id=project_id, message_id=support_message_id,
                        question_type=example.question_type,
                        embedding=json.dumps(list(example.embedding)),
                        fingerprint=example.fingerprint,
                    ),
                )
                await cursor.execute(
                    """
                    DELETE FROM public.brain_question_examples
                    WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
                      AND example_id NOT IN (
                          SELECT example_id FROM public.brain_question_examples
                          WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
                          ORDER BY created_at DESC, example_id
                          LIMIT %(keep)s
                      )
                    """,
                    self._params(keep=MAX_QUESTION_EXAMPLES),
                )
            if outcome.guess_matched is not None:
                # How often the guessed type matched the agent's own label.
                await cursor.execute(
                    _UPSERT,
                    self._params(
                        layer="track_record", key=GUESS_KEY,
                        payload=json.dumps({"kind": "question_guess"}),
                        project_id=project_id, uses=1,
                        successes=int(outcome.guess_matched), failures=0,
                        confirmed=False,
                    ),
                )
                touched.append(GUESS_KEY)
            if supported and support_message_id is not None:
                await cursor.execute(
                    """
                    INSERT INTO public.brain_item_supports (
                        item_id, support_kind, ref_id, project_id
                    )
                    SELECT item.item_id, 'message', %(ref)s, %(project_id)s
                    FROM public.brain_items AS item
                    WHERE item.user_name = %(user_name)s AND item.agent_id = %(agent_id)s
                      AND item.layer = 'vocabulary' AND item.item_key = ANY(%(keys)s)
                    ON CONFLICT DO NOTHING
                    """,
                    self._params(
                        ref=str(support_message_id), project_id=project_id,
                        keys=list(dict.fromkeys(supported)),
                    ),
                )
            await cursor.execute(_RESCORE, self._params(keys=list(dict.fromkeys(touched))))

    async def learn(
        self,
        cursor,
        *,
        layer: str,
        key: str,
        payload: Dict[str, Any],
        project_id: str,
        evidence_message_ids: Sequence[int],
        skip_item_ids: Collection[str] = (),
    ) -> tuple[str, str | None]:
        """Propose or reconfirm one item from a window, citing its messages.

        The key says which lesson this is; the content (a statement's wording,
        a domain lesson's text) must match too before a proposal confirms it:

        - no item, or a retired one: the proposal starts as a new candidate;
        - same content: it confirms the item;
        - different content on a candidate: the new version replaces it and
          starts over, since nothing was settled yet;
        - different content on an active or suspended item: nothing changes
          ("conflict"). To change it, the window must retire it first.

        An item in ``skip_item_ids`` (already counted this window) is left
        as it is ("skipped"). Returns what happened and the item's ID (None
        for a conflict).
        """
        await cursor.execute(
            "SELECT item_id, status, payload FROM public.brain_items "
            "WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s "
            "AND layer = %(layer)s AND item_key = %(key)s FOR UPDATE",
            self._params(layer=layer, key=key),
        )
        existing = await cursor.fetchone()
        if existing is None:
            await cursor.execute(
                _UPSERT,
                self._params(
                    layer=layer, key=key, payload=json.dumps(payload), project_id=project_id,
                    uses=0, successes=1, failures=0, confirmed=True,
                ),
            )
            await self._add_supports(cursor, project_id, evidence_message_ids, key=key)
            await cursor.execute(
                "SELECT item_id FROM public.brain_items WHERE user_name = %(user_name)s "
                "AND agent_id = %(agent_id)s AND layer = %(layer)s AND item_key = %(key)s",
                self._params(layer=layer, key=key),
            )
            created = await cursor.fetchone()
            return "created", str(created["item_id"]) if created else None
        item_id = str(existing["item_id"])
        if item_id in skip_item_ids:
            return "skipped", item_id
        if existing["status"] == "retired" or (
            existing["status"] == "candidate"
            and not same_content(layer, _payload(existing["payload"]), payload)
        ):
            await self._restart(cursor, item_id, payload, project_id, evidence_message_ids)
            return "restarted", item_id
        if not same_content(layer, _payload(existing["payload"]), payload):
            return "conflict", None
        await self._confirm(cursor, item_id, project_id, evidence_message_ids)
        return "confirmed", item_id

    async def confirm_listed(
        self,
        cursor,
        *,
        item_id: str,
        layer: str,
        payload: Dict[str, Any],
        project_id: str,
        evidence_message_ids: Sequence[int],
    ) -> str | None:
        """Confirm an item the window's model named as the same lesson.

        A candidate takes the new wording, since nothing was settled yet; an
        active item keeps its own. None when the item is not this agent's,
        is of another layer, or is retired: the proposal stands on its own.
        """
        await cursor.execute(
            "SELECT status FROM public.brain_items WHERE user_name = %(user_name)s "
            "AND agent_id = %(agent_id)s AND item_id = %(item_id)s AND layer = %(layer)s "
            "FOR UPDATE",
            self._params(item_id=item_id, layer=layer),
        )
        row = await cursor.fetchone()
        if row is None or row["status"] == "retired":
            return None
        if row["status"] == "candidate":
            await cursor.execute(
                "UPDATE public.brain_items SET payload = %(payload)s::jsonb "
                "WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s "
                "AND item_id = %(item_id)s",
                self._params(item_id=item_id, payload=json.dumps(payload)),
            )
        await self._confirm(cursor, item_id, project_id, evidence_message_ids)
        return "confirmed"

    async def _confirm(
        self, cursor, item_id: str, project_id: str, message_ids: Sequence[int]
    ) -> None:
        await cursor.execute(
            """
            UPDATE public.brain_items AS item
            SET successes = item.successes + 1, last_confirmed_at = now(), updated_at = now(),
                learned_in = ARRAY(
                    SELECT DISTINCT project FROM unnest(item.learned_in || ARRAY[%(project_id)s])
                        AS project
                )
            WHERE item.user_name = %(user_name)s AND item.agent_id = %(agent_id)s
              AND item.item_id = %(item_id)s
            """,
            self._params(item_id=item_id, project_id=project_id),
        )
        await self._add_supports(cursor, project_id, message_ids, item_id=item_id)

    async def _restart(
        self, cursor, item_id: str, payload: Dict[str, Any], project_id: str,
        message_ids: Sequence[int],
    ) -> None:
        """Replace an item with a new version that has to earn its place again.

        What taught or exposed the old version no longer bears on it.
        """
        params = self._params(item_id=item_id, project_id=project_id,
                              payload=json.dumps(payload))
        await cursor.execute(
            """
            UPDATE public.brain_items
            SET payload = %(payload)s::jsonb, learned_in = ARRAY[%(project_id)s]::text[],
                status = 'candidate', strength = 0, uses = 0, successes = 1, failures = 0,
                last_confirmed_at = now(), updated_at = now()
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
              AND item_id = %(item_id)s
            """,
            params,
        )
        for table in ("brain_item_supports", "brain_item_exposures"):
            await cursor.execute(
                f"DELETE FROM public.{table} WHERE item_id = %(item_id)s", params
            )
        await self._add_supports(cursor, project_id, message_ids, item_id=item_id)

    async def judge(
        self,
        cursor,
        *,
        item_id: str,
        verdict: str,
        project_id: str,
        evidence_message_ids: Sequence[int] = (),
    ) -> None:
        """Apply one judgment: held_up and confirm count for the item,
        pushed_back against it, and retire ends it."""
        if verdict in {"held_up", "confirm"}:
            await cursor.execute(
                """
                UPDATE public.brain_items
                SET successes = successes + 1, last_confirmed_at = now(), updated_at = now()
                WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
                  AND item_id = %(item_id)s
                """,
                self._params(item_id=item_id),
            )
            await self._add_supports(cursor, project_id, evidence_message_ids, item_id=item_id)
        elif verdict == "pushed_back":
            await cursor.execute(
                """
                UPDATE public.brain_items
                SET failures = failures + 1, updated_at = now()
                WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
                  AND item_id = %(item_id)s
                """,
                self._params(item_id=item_id),
            )

    async def rescore(self, cursor, item_ids: Sequence[str], *, retire: Sequence[str] = ()) -> None:
        """Re-score items after judgments, then retire the ones ended outright."""
        if item_ids:
            await cursor.execute(_RESCORE_BY_ID, self._params(item_ids=list(item_ids)))
        if retire:
            await cursor.execute(
                """
                UPDATE public.brain_items SET status = 'retired', updated_at = now()
                WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
                  AND item_id = ANY(%(item_ids)s::uuid[])
                """,
                self._params(item_ids=list(retire)),
            )

    async def _add_supports(
        self, cursor, project_id: str, message_ids: Sequence[int],
        *, key: str | None = None, item_id: str | None = None,
    ) -> None:
        if not message_ids:
            return
        selector = "item.item_key = %(key)s" if key is not None else "item.item_id = %(item_id)s"
        await cursor.execute(
            f"""
            INSERT INTO public.brain_item_supports (item_id, support_kind, ref_id, project_id)
            SELECT item.item_id, 'message', ref.ref_id, %(project_id)s
            FROM public.brain_items AS item
            CROSS JOIN unnest(%(refs)s::text[]) AS ref(ref_id)
            WHERE item.user_name = %(user_name)s AND item.agent_id = %(agent_id)s
              AND {selector}
            ON CONFLICT DO NOTHING
            """,
            self._params(
                project_id=project_id, key=key, item_id=item_id,
                refs=[str(message_id) for message_id in dict.fromkeys(message_ids)],
            ),
        )

    async def items_to_embed(self, fingerprint: str, *, limit: int = 200) -> List[Dict[str, Any]]:
        """Compared items with no vector under this configuration."""

        rows = await self.client.fetch_all(
            """
            SELECT item_id, layer, payload FROM public.brain_items
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
              AND status <> 'retired'
              AND (layer = 'user_model'
                   OR (layer = 'track_record' AND payload->>'kind' = 'domain'))
              AND embedding_fingerprint IS DISTINCT FROM %(fingerprint)s
            ORDER BY updated_at DESC
            LIMIT %(limit)s
            """,
            self._params(fingerprint=fingerprint, limit=limit),
        )
        return [{**dict(row), "payload": _payload(row["payload"])} for row in rows]

    async def store_embeddings(
        self, vectors: Dict[str, Sequence[float]], fingerprint: str, *, cursor=None
    ) -> None:
        """Keep each item's vector, made under ``fingerprint``."""

        for item_id, vector in vectors.items():
            if len(vector) != EMBEDDING_DIMENSIONS:
                continue
            sql = (
                "UPDATE public.brain_items SET embedding = %(embedding)s::vector, "
                "embedding_fingerprint = %(fingerprint)s "
                "WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s "
                "AND item_id = %(item_id)s"
            )
            params = self._params(
                item_id=item_id, embedding=_vector(vector), fingerprint=fingerprint
            )
            if cursor is None:
                await self.client.execute(sql, params)
            else:
                await cursor.execute(sql, params)

    async def nearest_item(
        self,
        cursor,
        *,
        layer: str,
        vector: Sequence[float],
        fingerprint: str,
        exclude_item_ids: Collection[str] = (),
    ) -> Dict[str, Any] | None:
        """The closest item of the same kind that is not retired, with its similarity."""

        if len(vector) != EMBEDDING_DIMENSIONS:
            return None
        await cursor.execute(
            """
            SELECT item_id, payload, status,
                   1 - (embedding <=> %(embedding)s::vector) AS similarity
            FROM public.brain_items
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
              AND layer = %(layer)s AND status <> 'retired'
              AND (%(layer)s <> 'track_record' OR payload->>'kind' = 'domain')
              AND embedding_fingerprint = %(fingerprint)s
              AND NOT (item_id = ANY(%(exclude)s::uuid[]))
            ORDER BY embedding <=> %(embedding)s::vector
            LIMIT 1
            """,
            self._params(
                layer=layer, embedding=_vector(vector), fingerprint=fingerprint,
                exclude=list(exclude_item_ids),
            ),
        )
        row = await cursor.fetchone()
        if row is None:
            return None
        return {**dict(row), "item_id": str(row["item_id"]),
                "payload": _payload(row["payload"]), "similarity": float(row["similarity"])}

    async def other_kind_copies(
        self,
        cursor,
        *,
        item_ids: Sequence[str],
        fingerprint: str,
        min_similarity: float,
        exclude_item_ids: Collection[str] = (),
    ) -> List[Dict[str, Any]]:
        """Items of the other kind that say what one of these items says.

        A statement for a domain lesson and the reverse, not retired, at
        least ``min_similarity`` to one of ``item_ids`` under this
        fingerprint, and not in ``exclude_item_ids``.
        """

        if not item_ids:
            return []
        await cursor.execute(
            """
            SELECT DISTINCT ON (other.item_id) other.item_id, other.layer, other.payload,
                   gone.layer AS of_layer, gone.payload AS of_payload,
                   1 - (other.embedding <=> gone.embedding) AS similarity
            FROM public.brain_items AS gone
            JOIN public.brain_items AS other
              ON other.user_name = gone.user_name AND other.agent_id = gone.agent_id
            WHERE gone.user_name = %(user_name)s AND gone.agent_id = %(agent_id)s
              AND gone.item_id = ANY(%(item_ids)s::uuid[])
              AND gone.embedding_fingerprint = %(fingerprint)s
              AND other.embedding_fingerprint = %(fingerprint)s
              AND other.status <> 'retired'
              AND NOT (other.item_id = ANY(%(exclude)s::uuid[]))
              AND (gone.layer = 'user_model') <> (other.layer = 'user_model')
              AND (other.layer = 'user_model'
                   OR (other.layer = 'track_record' AND other.payload->>'kind' = 'domain'))
              AND 1 - (other.embedding <=> gone.embedding) >= %(min_similarity)s
            ORDER BY other.item_id, other.embedding <=> gone.embedding
            """,
            self._params(
                item_ids=list(item_ids), fingerprint=fingerprint,
                min_similarity=min_similarity, exclude=list(exclude_item_ids),
            ),
        )
        return [
            {**dict(row), "item_id": str(row["item_id"]), "payload": _payload(row["payload"]),
             "of_payload": _payload(row["of_payload"]), "similarity": float(row["similarity"])}
            for row in await cursor.fetchall()
        ]

    async def has_key(self, cursor, *, layer: str, key: str) -> bool:
        await cursor.execute(
            "SELECT 1 FROM public.brain_items WHERE user_name = %(user_name)s "
            "AND agent_id = %(agent_id)s AND layer = %(layer)s AND item_key = %(key)s",
            self._params(layer=layer, key=key),
        )
        return await cursor.fetchone() is not None

    async def consolidation_view(
        self,
        *,
        project_id: str,
        user_message_ids: Sequence[int],
        window_vector: Sequence[float] | None = None,
        fingerprint: str | None = None,
    ) -> Dict[str, List[Dict[str, Any]]]:
        """What the brain stage reads for one agent and one window.

        - shown: items the answers to these user messages followed, not yet
          judged (shown but unused items are not judged);
        - suspended: items whose evidence in this project changed, with their
          remaining supporting messages as they now read (ID, role, text);
        - current: active and candidate items it may confirm or retire. With
          a ``window_vector``, the items nearest the window's messages come
          first, so a reworded proposal can name its item; then the
          strongest, up to 30 in all.
        """
        params = self._params(
            project_id=project_id, message_ids=list(user_message_ids),
            layers=list(CONSOLIDATED_LAYERS),
        )
        shown = await self.client.fetch_all(
            """
            SELECT DISTINCT ON (item.item_id) item.item_id, item.layer, item.payload,
                   item.status, exposure.user_message_id
            FROM public.brain_item_exposures AS exposure
            JOIN public.brain_items AS item ON item.item_id = exposure.item_id
            WHERE exposure.project_id = %(project_id)s
              AND exposure.user_message_id = ANY(%(message_ids)s)
              AND NOT exposure.judged AND exposure.used
              AND item.user_name = %(user_name)s AND item.agent_id = %(agent_id)s
              -- A suspended item is re-checked against its changed evidence
              -- in its own section; a held_up here would restore it unread.
              AND item.status IN ('active', 'candidate')
            ORDER BY item.item_id, exposure.user_message_id
            """,
            params,
        )
        suspended = await self.client.fetch_all(
            """
            SELECT item.item_id, item.layer, item.payload,
                   COALESCE(json_agg(json_build_object(
                       'message_id', message.message_id, 'role', message.role,
                       'content', message.content
                   ) ORDER BY message.message_id)
                       FILTER (WHERE message.content IS NOT NULL), '[]'::json) AS evidence
            FROM public.brain_items AS item
            JOIN public.brain_item_supports AS support
              ON support.item_id = item.item_id AND support.project_id = %(project_id)s
            LEFT JOIN public.messages AS message
              ON message.project_id = support.project_id
             AND message.message_id::text = support.ref_id
             AND message.lifecycle_state <> 'forgotten'
            WHERE item.user_name = %(user_name)s AND item.agent_id = %(agent_id)s
              AND item.status = 'suspended'
            GROUP BY item.item_id, item.layer, item.payload
            ORDER BY max(item.updated_at) DESC
            LIMIT 10
            """,
            params,
        )
        listable = """
            SELECT item_id, layer, payload, status FROM public.brain_items
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
              AND status IN ('active', 'candidate')
              AND layer = ANY(%(layers)s)
              AND item_key NOT LIKE 'tools:%%'
              AND NOT (item_id = ANY(%(listed)s::uuid[]))
        """
        # Items already listed as shown are judged there, not again here.
        listed = [str(row["item_id"]) for row in shown]
        nearest: List[Any] = []
        if (
            window_vector is not None and fingerprint
            and len(window_vector) == EMBEDDING_DIMENSIONS
        ):
            nearest = await self.client.fetch_all(
                listable + """
                  AND embedding_fingerprint = %(fingerprint)s
                ORDER BY embedding <=> %(embedding)s::vector
                LIMIT %(limit)s
                """,
                {**params, "listed": listed, "fingerprint": fingerprint,
                 "embedding": _vector(window_vector), "limit": _NEAREST_LISTED},
            )
        strongest = await self.client.fetch_all(
            listable + """
            ORDER BY strength DESC, updated_at DESC
            LIMIT %(limit)s
            """,
            {**params, "listed": listed + [str(row["item_id"]) for row in nearest],
             "limit": _LISTED - len(nearest)},
        )
        current = list(nearest) + list(strongest)

        def rows(found) -> List[Dict[str, Any]]:
            items = []
            for row in found:
                item = dict(row)
                for key in ("payload", "evidence"):
                    if isinstance(item.get(key), str):
                        item[key] = json.loads(item[key])
                items.append(item)
            return items

        return {"shown": rows(shown), "suspended": rows(suspended), "current": rows(current)}

    async def mark_judged(self, cursor, *, project_id: str, user_message_ids: Sequence[int]) -> None:
        """Exposures for these messages have had their outcome judged."""
        await cursor.execute(
            """
            UPDATE public.brain_item_exposures AS exposure SET judged = true
            FROM public.brain_items AS item
            WHERE item.item_id = exposure.item_id
              AND item.user_name = %(user_name)s AND item.agent_id = %(agent_id)s
              AND exposure.project_id = %(project_id)s
              AND exposure.user_message_id = ANY(%(message_ids)s)
            """,
            self._params(project_id=project_id, message_ids=list(user_message_ids)),
        )

    async def active_items(self) -> List[Dict[str, Any]]:
        """Every active item of this agent, strongest first, for working memory."""
        rows = await self.client.fetch_all(
            """
            SELECT item_id, layer, item_key, payload, learned_in, strength,
                   uses, successes, failures
            FROM public.brain_items
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
              AND status = 'active'
            ORDER BY strength DESC, item_key
            LIMIT 400
            """,
            self._params(),
        )
        items = []
        for row in rows:
            item = dict(row)
            if isinstance(item["payload"], str):
                item["payload"] = json.loads(item["payload"])
            item["learned_in"] = list(item["learned_in"] or [])
            item["strength"] = float(item["strength"])
            items.append(item)
        return items

    async def project_labels(self, project_ids: Sequence[str]) -> Dict[str, Dict[str, str]]:
        """Name and one-line description of this user's projects, for labels."""
        if not project_ids:
            return {}
        rows = await self.client.fetch_all(
            """
            SELECT project_id, name, description FROM public.projects
            WHERE user_name = %(user_name)s AND project_id = ANY(%(project_ids)s)
            """,
            self._params(project_ids=list(dict.fromkeys(project_ids))),
        )
        return {
            row["project_id"]: {"name": row["name"], "description": row["description"] or ""}
            for row in rows
        }

    async def guess_question_type(
        self, embedding: Sequence[float], *, fingerprint: str
    ) -> str | None:
        """The type of this agent's nearest past questions, when they agree."""
        rows = await self.client.fetch_all(
            """
            SELECT question_type, 1 - (embedding <=> %(embedding)s::vector) AS similarity
            FROM public.brain_question_examples
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
              AND embedding_fingerprint = %(fingerprint)s
            ORDER BY embedding <=> %(embedding)s::vector
            LIMIT %(limit)s
            """,
            self._params(
                embedding=json.dumps(list(embedding)), fingerprint=fingerprint,
                limit=_NEIGHBOURS,
            ),
        )
        return vote_question_type(
            (row["question_type"], float(row["similarity"])) for row in rows
        )

    async def active_vocabulary(self) -> Sequence[Dict[str, Any]]:
        """Active rewordings, strongest first, with the projects they came from."""
        rows = await self.client.fetch_all(
            """
            SELECT item_key, payload, learned_in, strength
            FROM public.brain_items
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
              AND layer = 'vocabulary' AND status = 'active'
            ORDER BY strength DESC, item_key
            LIMIT 200
            """,
            self._params(),
        )
        items = []
        for row in rows:
            payload = row["payload"]
            if isinstance(payload, str):
                payload = json.loads(payload)
            items.append({
                "item_key": row["item_key"],
                "user_term": payload["user_term"],
                "canonical_term": payload["canonical_term"],
                "learned_in": list(row["learned_in"] or []),
                "strength": float(row["strength"]),
            })
        return tuple(items)


_UPSERT = """
    INSERT INTO public.brain_items (
        item_id, user_name, agent_id, layer, item_key, payload, learned_in,
        uses, successes, failures, last_confirmed_at
    )
    SELECT gen_random_uuid(), %(user_name)s, %(agent_id)s, %(layer)s, %(key)s,
           %(payload)s::jsonb, ARRAY[%(project_id)s]::text[],
           %(uses)s, %(successes)s, %(failures)s,
           CASE WHEN %(confirmed)s THEN now() END
    FROM public.agents AS agent
    WHERE agent.agent_id = %(agent_id)s AND agent.user_name = %(user_name)s
    ON CONFLICT (user_name, agent_id, layer, item_key) DO UPDATE
    SET uses = public.brain_items.uses + EXCLUDED.uses,
        successes = public.brain_items.successes + EXCLUDED.successes,
        failures = public.brain_items.failures + EXCLUDED.failures,
        learned_in = ARRAY(
            SELECT DISTINCT project FROM unnest(
                public.brain_items.learned_in || EXCLUDED.learned_in
            ) AS project
        ),
        last_confirmed_at = COALESCE(
            EXCLUDED.last_confirmed_at, public.brain_items.last_confirmed_at
        ),
        updated_at = now()
"""


async def _drop_supports(cursor, sql: str, params: Dict[str, Any]) -> None:
    """Delete supports, then the items left with none; the rest are suspended."""
    await cursor.execute(sql + " RETURNING item_id", params)
    item_ids = list({row["item_id"] for row in await cursor.fetchall()})
    if not item_ids:
        return
    await cursor.execute(
        """
        DELETE FROM public.brain_items AS item
        WHERE item.item_id = ANY(%(item_ids)s)
          AND NOT EXISTS (
              SELECT 1 FROM public.brain_item_supports AS support
              WHERE support.item_id = item.item_id
          )
        """,
        {"item_ids": item_ids},
    )
    await _suspend(cursor, item_ids)


async def _suspend(cursor, item_ids: List[Any]) -> None:
    await cursor.execute(
        """
        UPDATE public.brain_items
        SET status = 'suspended', updated_at = now()
        WHERE item_id = ANY(%(item_ids)s) AND status <> 'retired'
        """,
        {"item_ids": item_ids},
    )


async def forget_messages_in_brain(cursor, *, project_id: str, message_ids: Sequence[int]) -> None:
    """Forgotten messages no longer support anything the Brain learned."""
    if not message_ids:
        return
    for table in ("brain_item_exposures", "brain_question_examples"):
        await cursor.execute(
            f"""
            DELETE FROM public.{table}
            WHERE project_id = %(project_id)s AND user_message_id = ANY(%(message_ids)s)
            """,
            {"project_id": project_id, "message_ids": list(message_ids)},
        )
    await _drop_supports(
        cursor,
        """
        DELETE FROM public.brain_item_supports
        WHERE project_id = %(project_id)s AND support_kind = 'message'
          AND ref_id = ANY(%(refs)s)
        """,
        {"project_id": project_id, "refs": [str(message_id) for message_id in message_ids]},
    )


_WORD = re.compile(r"\w+(?:[.,']\w+)*")


def changes_meaning(before: str | None, after: str | None) -> bool:
    """Whether an edit could change what a message says.

    An edit that only changes spacing, punctuation between words, or letter
    case does not: the same words in the same order remain. Anything else,
    even one word ("not"), might, so it counts. A number keeps its decimal
    point or separators ("3.5" is not "35").
    """
    def words(text: str | None) -> list[str]:
        return _WORD.findall((text or "").casefold())

    return words(before) != words(after)


async def mark_messages_changed_in_brain(
    cursor, *, project_id: str, message_ids: Sequence[int]
) -> None:
    """An edited message may no longer say what an item learned from it.

    Callers skip edits that cannot change the meaning (``changes_meaning``).
    """
    if not message_ids:
        return
    await cursor.execute(
        """
        SELECT DISTINCT item_id FROM public.brain_item_supports
        WHERE project_id = %(project_id)s AND support_kind = 'message'
          AND ref_id = ANY(%(refs)s)
        """,
        {"project_id": project_id, "refs": [str(message_id) for message_id in message_ids]},
    )
    item_ids = [row["item_id"] for row in await cursor.fetchall()]
    if item_ids:
        await _suspend(cursor, item_ids)


async def forget_project_in_brain(cursor, *, user_name: str, project_id: str) -> None:
    """A deleted project is forgotten: its supports go, and its label too."""
    await _drop_supports(
        cursor,
        "DELETE FROM public.brain_item_supports WHERE project_id = %(project_id)s",
        {"project_id": project_id},
    )
    await cursor.execute(
        """
        UPDATE public.brain_items
        SET learned_in = array_remove(learned_in, %(project_id)s), updated_at = now()
        WHERE user_name = %(user_name)s AND %(project_id)s = ANY(learned_in)
        """,
        {"user_name": user_name, "project_id": project_id},
    )


# How long Brain items last without fresh evidence (see upkeep_brain).
CANDIDATE_DAYS = 60
SUSPENDED_DAYS = 60
USER_MODEL_DAYS = 90
LEARNED_DAYS = 180
RETIRED_DAYS = 180
EXPOSURE_DAYS = 30


async def upkeep_brain(client, *, user_name: str) -> Dict[str, int]:
    """Let unused and unconfirmed items fade, for every agent of one user.

    Being wrong is cheap because it does not last: a proposal no later window
    confirmed is deleted, a statement about the user that was not reconfirmed
    retires first, and anything left suspended is retired. Tool statistics are
    counts, not beliefs, and never fade.
    """
    user_name = require_scope_value(user_name, "user_name", "upkeep_brain")
    params = {
        "user_name": user_name,
        "candidate_days": CANDIDATE_DAYS, "suspended_days": SUSPENDED_DAYS,
        "user_model_days": USER_MODEL_DAYS, "learned_days": LEARNED_DAYS,
        "retired_days": RETIRED_DAYS, "exposure_days": EXPOSURE_DAYS,
    }
    counts: Dict[str, int] = {}
    async with client.transaction() as cursor:
        await cursor.execute(
            """
            DELETE FROM public.brain_items
            WHERE user_name = %(user_name)s AND status = 'candidate'
              AND item_key NOT LIKE 'tools:%%'
              AND updated_at < now() - make_interval(days => %(candidate_days)s)
            """,
            params,
        )
        counts["candidates_deleted"] = cursor.rowcount
        await cursor.execute(
            """
            UPDATE public.brain_items SET status = 'retired', updated_at = now()
            WHERE user_name = %(user_name)s AND item_key NOT LIKE 'tools:%%'
              AND (
                  (status = 'suspended'
                   AND updated_at < now() - make_interval(days => %(suspended_days)s))
                  OR (status = 'active' AND layer = 'user_model'
                      AND COALESCE(last_confirmed_at, created_at)
                          < now() - make_interval(days => %(user_model_days)s))
                  OR (status = 'active' AND layer <> 'user_model'
                      AND COALESCE(last_confirmed_at, created_at)
                          < now() - make_interval(days => %(learned_days)s))
              )
            """,
            params,
        )
        counts["retired"] = cursor.rowcount
        await cursor.execute(
            """
            DELETE FROM public.brain_items
            WHERE user_name = %(user_name)s AND status = 'retired'
              AND updated_at < now() - make_interval(days => %(retired_days)s)
            """,
            params,
        )
        counts["retired_deleted"] = cursor.rowcount
        await cursor.execute(
            """
            DELETE FROM public.brain_item_exposures AS exposure
            USING public.brain_items AS item
            WHERE item.item_id = exposure.item_id AND item.user_name = %(user_name)s
              AND exposure.created_at < now() - make_interval(days => %(exposure_days)s)
            """,
            params,
        )
        counts["exposures_deleted"] = cursor.rowcount
    return counts


async def wipe_brain(client, *, user_name: str, agent_id: str) -> Dict[str, int] | None:
    """Permanently forget everything an agent learned; None if no such agent.

    Deletes its learned items (with their supports and exposures), its
    labelled past questions, and every Brain snapshot, so nothing can restore
    them, and empties its editable Brain sections. Its identity stays: the
    Self-Conception section, persona, and settings. Open loops stay too: they
    belong to the projects, as things owed there.
    """
    user_name = require_scope_value(user_name, "user_name", "wipe_brain")
    agent_id = require_scope_value(agent_id, "agent_id", "wipe_brain")
    scope = {"user_name": user_name, "agent_id": agent_id}
    async with client.transaction() as cursor:
        await cursor.execute(
            """
            SELECT brain, persona FROM public.agents
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
            FOR UPDATE
            """,
            scope,
        )
        row = await cursor.fetchone()
        if row is None:
            return None
        persona = row["persona"] or ""
        brain = normalize_agent_brain_for_read(row["brain"] or "", persona)
        for section in EDITABLE_BRAIN_SECTIONS:
            brain = replace_brain_section(brain, section, "- [Empty]")
        brain = normalize_agent_brain(brain, persona)
        counts: Dict[str, int] = {}
        for table, name in (
            ("brain_items", "items"),
            ("brain_question_examples", "question_examples"),
            ("agent_brain_snapshots", "snapshots"),
        ):
            await cursor.execute(
                f"DELETE FROM public.{table} "
                "WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s",
                scope,
            )
            counts[name] = cursor.rowcount
        await cursor.execute(
            """
            UPDATE public.agents
            SET brain = %(brain)s, brain_revision = brain_revision + 1, updated_at = now()
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
            """,
            {**scope, "brain": brain},
        )
    return counts
