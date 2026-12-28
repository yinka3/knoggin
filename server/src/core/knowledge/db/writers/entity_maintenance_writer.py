"""Writes behind user-global entity maintenance: duplicate checks, the merge
lock, and the semantic frontiers a merge is reviewed against."""

from __future__ import annotations

from typing import Any


class EntityMaintenanceWriter:
    def __init__(self, client) -> None:
        self.client = client

    async def record_duplicate_check(
        self, *, user_name: str, entity_a_id: int, entity_b_id: int,
        state_hash: str, verdict: str, advice: str,
    ) -> None:
        """Keep the merge model's verdict on a pair; ``advice`` is JSON text."""

        await self.client.execute(
            """INSERT INTO public.entity_duplicate_checks
                   (user_name, entity_a_id, entity_b_id, state_hash, verdict, advice)
               VALUES (%s, %s, %s, %s, %s, %s::jsonb)
               ON CONFLICT (user_name, entity_a_id, entity_b_id) DO UPDATE
               SET state_hash = EXCLUDED.state_hash, verdict = EXCLUDED.verdict,
                   advice = EXCLUDED.advice, checked_at = now()""",
            (user_name, entity_a_id, entity_b_id, state_hash, verdict, advice),
        )

    async def dismiss_duplicate(self, *, user_name: str, entity_a_id: int, entity_b_id: int) -> int:
        """Mark a checked pair as not the same; rows changed."""

        return await self.client.execute(
            """UPDATE public.entity_duplicate_checks SET verdict = 'dismissed', checked_at = now()
               WHERE user_name = %s AND entity_a_id = %s AND entity_b_id = %s""",
            (user_name, entity_a_id, entity_b_id),
        )

    @staticmethod
    async def lock_merges(cur, *, user_name: str) -> None:
        """Hold this user's merge lock until the transaction ends."""

        await cur.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (f"entity-merge:{user_name}",),
        )

    @staticmethod
    async def save_frontier(cur, *, user_name: str, project_id: str, frontier: dict[str, Any]) -> None:
        """Keep the semantic boundary a project's merge review was made at."""

        await cur.execute(
            """
                    INSERT INTO public.maintenance_frontiers
                        (user_name, project_id, frontier_message_id,
                         frontier_timestamp_ms, frontier_token)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (user_name, project_id) DO UPDATE SET
                        frontier_message_id = EXCLUDED.frontier_message_id,
                        frontier_timestamp_ms = EXCLUDED.frontier_timestamp_ms,
                        frontier_token = EXCLUDED.frontier_token,
                        updated_at = now()
                    """,
            (
                user_name,
                project_id,
                frontier["message_id"],
                frontier["timestamp_ms"],
                frontier["token"],
            ),
        )


__all__ = ["EntityMaintenanceWriter"]
