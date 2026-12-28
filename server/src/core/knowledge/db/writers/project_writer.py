"""Writes to a user's projects (the projects table, its read scopes and
workspaces) and to which of a project's sessions feed semantic work.

Methods that take ``cur`` run inside a transaction the caller holds, so it
can check what it read before it writes.
"""

from __future__ import annotations

from typing import Any, Iterable

_INSERT_READ_SCOPE = """
            INSERT INTO public.project_read_scopes (
                user_name, project_id, readable_project_id
            )
            VALUES (%(user_name)s, %(project_id)s, %(readable)s)
        """


class ProjectWriter:
    """Project rows, scoped to one user."""

    def __init__(self, client) -> None:
        self.client = client

    async def insert_project(
        self,
        *,
        user_name: str,
        project_id: str,
        name: str,
        description: str | None,
        status: str,
        domain_config: str,
        connections: list[str],
        sandbox_profile: str | None,
        readable_project_ids: Iterable[str],
    ) -> None:
        """A new project and the projects it may read, in one transaction."""

        async with self.client.transaction() as cur:
            await cur.execute(
                """
            INSERT INTO public.projects (
                project_id, user_name, name, description, status,
                domain_config, connections, sandbox_profile
            ) VALUES (
                %(project_id)s, %(user_name)s, %(name)s, %(description)s,
                %(status)s, %(domain_config)s, %(connections)s, %(sandbox_profile)s
            )
        """,
                {
                    "project_id": project_id,
                    "user_name": user_name,
                    "name": name,
                    "description": description,
                    "status": status,
                    "domain_config": domain_config,
                    "connections": connections,
                    "sandbox_profile": sandbox_profile,
                },
            )
            for readable_id in readable_project_ids:
                await cur.execute(
                    _INSERT_READ_SCOPE,
                    {"user_name": user_name, "project_id": project_id, "readable": readable_id},
                )

    async def replace_read_scopes(
        self, cur, *, user_name: str, project_id: str, readable_project_ids: Iterable[str]
    ) -> None:
        await cur.execute(
            "DELETE FROM public.project_read_scopes "
            "WHERE user_name = %(user_name)s "
            "AND project_id = %(project_id)s",
            {"user_name": user_name, "project_id": project_id},
        )
        for readable_id in readable_project_ids:
            await cur.execute(
                _INSERT_READ_SCOPE,
                {"user_name": user_name, "project_id": project_id, "readable": readable_id},
            )

    async def update_columns(
        self, cur, *, user_name: str, project_id: str, values: dict[str, Any]
    ) -> None:
        """Set these project columns; the caller chooses which are allowed."""

        fields = ", ".join(f"{column} = %s" for column in values)
        await cur.execute(
            f"UPDATE public.projects SET {fields}, updated_at = now()"
            " WHERE user_name = %s AND project_id = %s",
            [*values.values(), user_name, project_id],
        )

    async def archive(self, *, user_name: str, project_id: str, status: str) -> None:
        await self.client.execute(
            "UPDATE public.projects SET status = %(status)s, archived_at = now(), updated_at = now() WHERE user_name = %(user_name)s AND project_id = %(project_id)s",
            {"status": status, "user_name": user_name, "project_id": project_id},
        )

    async def reactivate(self, *, user_name: str, project_id: str, status: str) -> None:
        await self.client.execute(
            "UPDATE public.projects SET status = %(status)s, archived_at = NULL, updated_at = now() WHERE user_name = %(user_name)s AND project_id = %(project_id)s",
            {"status": status, "user_name": user_name, "project_id": project_id},
        )

    # Semantic participation: lock the project, then its sessions, then
    # change those whose choice differs.

    async def lock_project_status(self, cur, *, user_name: str, project_id: str) -> str | None:
        await cur.execute(
            """
                SELECT status FROM public.projects
                WHERE user_name = %s AND project_id = %s
                FOR UPDATE
                """,
            (user_name, project_id),
        )
        project = await cur.fetchone()
        return None if project is None else project["status"]

    async def lock_session_participation(
        self, cur, *, user_name: str, project_id: str
    ) -> list[dict[str, Any]]:
        await cur.execute(
            """
                SELECT session_id, semantic_participation_enabled
                FROM public.sessions
                WHERE user_name = %s
                  AND project_id = %s
                  AND status <> 'deleted'
                ORDER BY session_id
                FOR UPDATE
                """,
            (user_name, project_id),
        )
        return await cur.fetchall()

    async def set_session_participation(
        self, cur, *, user_name: str, project_id: str, session_id: str, enabled: bool
    ) -> None:
        """Turn a session's participation on or off from its latest message."""

        await cur.execute(
            """
                    UPDATE public.sessions
                    SET semantic_participation_enabled = %s,
                        semantic_participation_after_message_id = COALESCE(
                            (
                                SELECT MAX(message_id)
                                FROM public.messages
                                WHERE user_name = %s
                                  AND project_id = %s
                                  AND session_id = %s
                            ),
                            0
                        )
                    WHERE user_name = %s
                      AND project_id = %s
                      AND session_id = %s
                    """,
            (
                enabled,
                user_name,
                project_id,
                session_id,
                user_name,
                project_id,
                session_id,
            ),
        )

    # Workspaces live in the project row's workspaces object.

    async def add_workspace(
        self, *, user_name: str, project_id: str, name: str, settings: str, limit: int
    ) -> Any | None:
        """Add a workspace to an active project that has room and no
        workspace by this name; the new workspaces, or None."""

        row = await self.client.fetch_one(
            """UPDATE public.projects
               SET workspaces = workspaces || jsonb_build_object(%(name)s, %(settings)s::jsonb),
                   updated_at = now()
               WHERE user_name = %(user_name)s AND project_id = %(project_id)s
                 AND status = 'active'
                 AND NOT workspaces ? %(name)s
                 AND (SELECT count(*) FROM jsonb_object_keys(workspaces)) < %(limit)s
               RETURNING workspaces""",
            {"user_name": user_name, "project_id": project_id, "name": name,
             "settings": settings, "limit": limit},
        )
        return None if row is None else row["workspaces"]

    async def update_workspace(
        self, *, user_name: str, project_id: str, name: str, settings: str
    ) -> Any | None:
        row = await self.client.fetch_one(
            """UPDATE public.projects
               SET workspaces = jsonb_set(workspaces, ARRAY[%(name)s], %(settings)s::jsonb),
                   updated_at = now()
               WHERE user_name = %(user_name)s AND project_id = %(project_id)s
                 AND status = 'active'
                 AND workspaces ? %(name)s
               RETURNING workspaces""",
            {"user_name": user_name, "project_id": project_id, "name": name,
             "settings": settings},
        )
        return None if row is None else row["workspaces"]

    async def lock_workspace(self, cur, *, user_name: str, project_id: str, name: str) -> bool:
        """Lock an active project's row; whether it has this workspace.

        Locking the row first waits out any document insert still in
        progress (its foreign key check holds a share lock on the row) and
        holds new ones until the transaction commits, so a later check sees
        every document. A check in the same statement as the update would
        not: it misses an insert not yet committed.
        """

        await cur.execute(
            """SELECT workspaces ? %(name)s AS present FROM public.projects
                   WHERE user_name = %(user_name)s AND project_id = %(project_id)s
                     AND status = 'active'
                   FOR UPDATE""",
            {"user_name": user_name, "project_id": project_id, "name": name},
        )
        project = await cur.fetchone()
        return project is not None and bool(project["present"])

    async def workspace_has_documents(self, cur, *, user_name: str, project_id: str, name: str) -> bool:
        await cur.execute(
            """SELECT EXISTS (
                       SELECT 1 FROM public.project_documents
                       WHERE project_id = %(project_id)s AND status <> 'deleted'
                         AND starts_with(relative_path, %(name)s || '/')
                   ) AS has_documents""",
            {"user_name": user_name, "project_id": project_id, "name": name},
        )
        return bool((await cur.fetchone())["has_documents"])

    async def remove_workspace(self, cur, *, user_name: str, project_id: str, name: str) -> Any:
        await cur.execute(
            """UPDATE public.projects
                   SET workspaces = workspaces - %(name)s, updated_at = now()
                   WHERE user_name = %(user_name)s AND project_id = %(project_id)s
                   RETURNING workspaces""",
            {"user_name": user_name, "project_id": project_id, "name": name},
        )
        return (await cur.fetchone())["workspaces"]


__all__ = ["ProjectWriter"]
