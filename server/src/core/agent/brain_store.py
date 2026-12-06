"""Persistence for the agent Brain's learned items (see migration 0017).

Counts move in small steps and are re-scored in SQL after each run:

- Track record: strength is the smoothed share of calls whose results were
  cited, (cited + 1) / (calls + 2); it is active after three calls.
- Vocabulary: each clean rewording observed, and each search it helped,
  counts as a success; a search it changed that went uncited counts as a
  failure. Strength is successes / (successes + failures + 1). It becomes
  active after two successes at strength 0.5 or more, and is retired after
  three failures below 0.25.

Supports tie an item to what taught or confirmed it (see migration 0018), so
the module-level functions at the end can carry a correction to the Brain
inside the correcting transaction.
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Sequence

from common.scoping import require_scope_value
from core.agent.brain_outcomes import BrainOutcome, tool_key, vocabulary_key

_RESCORE = """
    UPDATE public.brain_items AS item
    SET strength = CASE item.layer
            WHEN 'track_record' THEN (item.successes + 1.0) / (item.uses + 2.0)
            ELSE item.successes / (item.successes + item.failures + 1.0)
        END,
        status = CASE
            WHEN item.layer = 'track_record' THEN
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
    """Delete supports, then the items left with none; the rest go stale."""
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
    await _mark_stale(cursor, item_ids)


async def _mark_stale(cursor, item_ids: List[Any]) -> None:
    await cursor.execute(
        """
        UPDATE public.brain_items
        SET status = 'stale', updated_at = now()
        WHERE item_id = ANY(%(item_ids)s) AND status <> 'retired'
        """,
        {"item_ids": item_ids},
    )


async def forget_messages_in_brain(cursor, *, project_id: str, message_ids: Sequence[int]) -> None:
    """Forgotten messages no longer support anything the Brain learned."""
    if not message_ids:
        return
    await _drop_supports(
        cursor,
        """
        DELETE FROM public.brain_item_supports
        WHERE project_id = %(project_id)s AND support_kind = 'message'
          AND ref_id = ANY(%(refs)s)
        """,
        {"project_id": project_id, "refs": [str(message_id) for message_id in message_ids]},
    )


async def mark_messages_changed_in_brain(
    cursor, *, project_id: str, message_ids: Sequence[int]
) -> None:
    """An edited message may no longer say what an item learned from it."""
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
        await _mark_stale(cursor, item_ids)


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
