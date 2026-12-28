"""Writes to a user's chat sessions (the sessions table). Deleting a session
for good is SessionDeletionWriter's."""

from __future__ import annotations

from typing import Any

from psycopg import sql


class SessionWriter:
    """Session rows, scoped to one user."""

    def __init__(self, client) -> None:
        self.client = client

    async def insert_session(
        self,
        *,
        session_id: str,
        user_name: str,
        project_id: str,
        model: str | None,
        agent_id: str | None,
        enabled_tools: str | None,
    ) -> None:
        """A new open session; ``enabled_tools`` is JSON text."""

        await self.client.execute(
            """
                INSERT INTO public.sessions (
                    session_id, user_name, project_id, model, agent_id, enabled_tools, status
                ) VALUES (
                    %(session_id)s, %(user_name)s, %(project_id)s, %(model)s, %(agent_id)s, %(enabled_tools)s, 'open'
                )
            """,
            {
                "session_id": session_id,
                "user_name": user_name,
                "project_id": project_id,
                "model": model,
                "agent_id": agent_id,
                "enabled_tools": enabled_tools,
            },
        )

    async def delete_unfinished_session(self, *, user_name: str, session_id: str) -> None:
        """Remove a session whose creation failed, leaving no tombstone."""

        await self.client.execute(
            "DELETE FROM public.sessions "
            "WHERE user_name = %(user_name)s AND session_id = %(session_id)s",
            {"user_name": user_name, "session_id": session_id},
        )

    async def touch(self, *, user_name: str, session_id: str) -> int:
        """Mark an open session active now; rows changed."""

        return await self.client.execute(
            """
                UPDATE public.sessions
                SET last_active_at = now()
                WHERE user_name = %(user_name)s
                  AND session_id = %(session_id)s
                  AND status = 'open'
            """,
            {"user_name": user_name, "session_id": session_id},
        )

    async def update_columns(self, *, user_name: str, session_id: str, values: dict[str, Any]) -> int:
        """Set these columns of an open session; rows changed. The caller
        chooses which columns are allowed."""

        stmt = sql.SQL(
            "UPDATE public.sessions SET {fields} WHERE user_name = %s AND session_id = %s AND status = 'open'"
        ).format(
            fields=sql.SQL(", ").join(
                sql.SQL("{} = %s").format(sql.Identifier(k)) for k in values
            )
        )
        return await self.client.execute(stmt, [*values.values(), user_name, session_id])

    async def set_document_focus(self, *, user_name: str, session_id: str, focus: str) -> int:
        """Pin an open session's document focus (JSON text); rows changed."""

        return await self.client.execute(
            "UPDATE public.sessions SET document_focus = %(focus)s WHERE user_name = %(user_name)s AND session_id = %(session_id)s AND status = 'open'",
            {"focus": focus, "user_name": user_name, "session_id": session_id},
        )

    async def clear_document_focus(self, *, user_name: str, session_id: str) -> int:
        return await self.client.execute(
            """
            UPDATE public.sessions
            SET document_focus = NULL
            WHERE user_name = %(user_name)s
              AND session_id = %(session_id)s
              AND status = 'open'
            RETURNING session_id
        """,
            {"user_name": user_name, "session_id": session_id},
        )


    async def advance_chat_summary(
        self, *, user_name: str, session_id: str, summary: str,
        through_message_id: int, expected_through_message_id: int,
    ) -> int:
        """Replace the chat summary if it still covers up to
        ``expected_through_message_id``; rows changed (0 when another pass
        moved it first or the chat is gone)."""

        return await self.client.execute(
            """UPDATE public.sessions
               SET chat_summary = %s, chat_summary_through_message_id = %s
               WHERE user_name = %s AND session_id = %s
                 AND chat_summary_through_message_id = %s""",
            (summary, through_message_id, user_name, session_id, expected_through_message_id),
        )


__all__ = ["SessionWriter"]
