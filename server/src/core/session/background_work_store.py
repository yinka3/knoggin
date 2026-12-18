"""Durable records of background work, so a restart does not lose it."""

from __future__ import annotations

import json
from typing import Any, Literal

BackgroundKind = Literal["background_task", "folder_notice", "tool_handoff"]


class BackgroundWorkStore:
    """One row per research job or folder notice. The owning service keeps
    its live state in memory and writes it here at each change."""

    def __init__(self, postgres, user_name: str) -> None:
        self._postgres = postgres
        self._user_name = user_name

    async def save(
        self, kind: BackgroundKind, work_id: str, *, project_id: str,
        session_id: str, state: str, payload: dict[str, Any],
    ) -> None:
        await self._postgres.execute(
            """INSERT INTO public.background_work
                   (work_id, user_name, kind, project_id, session_id, state, payload)
               VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
               ON CONFLICT (work_id) DO UPDATE
               SET state = EXCLUDED.state, payload = EXCLUDED.payload, updated_at = now()""",
            (work_id, self._user_name, kind, project_id, session_id, state,
             json.dumps(payload, default=str)),
        )

    async def delete(self, work_id: str) -> None:
        await self._postgres.execute(
            "DELETE FROM public.background_work WHERE user_name = %s AND work_id = %s",
            (self._user_name, work_id),
        )

    async def load(
        self, kind: BackgroundKind, *, limit: int = 500,
        finished: frozenset[str] = frozenset(),
    ) -> list[dict[str, Any]]:
        """Every unfinished row of one kind and the newest `limit` finished
        ones, oldest first. Older finished rows are deleted: they were only
        kept for listing, and nothing lists them any more."""

        await self._postgres.execute(
            """DELETE FROM public.background_work
               WHERE user_name = %s AND kind = %s AND state = ANY(%s)
                 AND work_id NOT IN (
                     SELECT work_id FROM public.background_work
                     WHERE user_name = %s AND kind = %s AND state = ANY(%s)
                     ORDER BY created_at DESC LIMIT %s
                 )""",
            (self._user_name, kind, list(finished),
             self._user_name, kind, list(finished), limit),
        )
        rows = await self._postgres.fetch_all(
            """SELECT work_id, project_id, session_id, state, payload
               FROM public.background_work
               WHERE user_name = %s AND kind = %s
               ORDER BY created_at""",
            (self._user_name, kind),
        )
        return list(rows)

    async def report_in_chat(self, session_id: str, key: str, value: str) -> bool:
        """Whether a report turn tagged `key=value` was saved in the chat. A
        report is only queued in memory until its turn runs, so after a
        restart this, not the queued flag, says whether it arrived."""

        row = await self._postgres.fetch_one(
            """SELECT 1 FROM public.messages
               WHERE user_name = %s AND session_id = %s AND role = 'user'
                 AND metadata->>%s = %s
               LIMIT 1""",
            (self._user_name, session_id, key, value),
        )
        return row is not None
