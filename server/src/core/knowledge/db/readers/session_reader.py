"""Reads of a user's chat sessions (the sessions table)."""

from __future__ import annotations

from typing import Any


class SessionReader:
    """Session rows, scoped to one user."""

    def __init__(self, client) -> None:
        self.client = client

    async def list_open_sessions(self, *, user_name: str) -> list[dict[str, Any]]:
        return await self.client.fetch_all(
            """
                SELECT session_id, project_id, model, agent_id, enabled_tools,
                       document_focus, status, created_at, last_active_at
                FROM public.sessions
                WHERE user_name = %(user_name)s
                  AND status = 'open'
            """,
            {"user_name": user_name},
        )

    async def open_session_settings(self, *, user_name: str, session_id: str) -> dict[str, Any] | None:
        """An open session's project, model, agent, tools and document focus."""

        rows = await self.client.fetch_all(
            """
            SELECT project_id, model, agent_id, enabled_tools, document_focus
            FROM public.sessions
            WHERE user_name = %(user_name)s
              AND session_id = %(session_id)s
              AND status = 'open'
        """,
            {"user_name": user_name, "session_id": session_id},
        )
        return rows[0] if rows else None

    async def document_focus(self, *, user_name: str, session_id: str) -> dict[str, Any] | None:
        """The open session's row holding its document focus; None when
        there is no such open session."""

        rows = await self.client.fetch_all(
            """
            SELECT document_focus
            FROM public.sessions
            WHERE user_name = %(user_name)s
              AND session_id = %(session_id)s
              AND status = 'open'
        """,
            {"user_name": user_name, "session_id": session_id},
        )
        return rows[0] if rows else None


    async def is_open_in_project(self, *, user_name: str, session_id: str, project_id: str) -> bool:
        row = await self.client.fetch_one(
            """SELECT 1 FROM public.sessions
               WHERE user_name = %s AND session_id = %s AND project_id = %s
                 AND status = 'open'""",
            (user_name, session_id, project_id),
        )
        return row is not None

    async def chat_summary(self, *, user_name: str, session_id: str) -> dict[str, Any] | None:
        """A session's chat summary and the newest message id it covers."""

        return await self.client.fetch_one(
            """SELECT chat_summary, chat_summary_through_message_id
               FROM public.sessions WHERE user_name = %s AND session_id = %s""",
            (user_name, session_id),
        )


__all__ = ["SessionReader"]
