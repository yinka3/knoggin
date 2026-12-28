"""Reads of a user's projects (the projects table, its read scopes and
workspaces) and the sessions each one holds."""

from __future__ import annotations

from typing import Any

_PROJECT_WITH_COUNTS = """
            SELECT p.*,
                   (SELECT COUNT(*) FROM public.sessions s WHERE s.project_id = p.project_id AND s.status <> 'deleted') as session_count,
                   (SELECT array_agg(readable_project_id) FROM public.project_read_scopes rs WHERE rs.project_id = p.project_id) as allowed_projects
            FROM public.projects p"""


class ProjectReader:
    """Project rows, scoped to one user."""

    def __init__(self, client) -> None:
        self.client = client

    async def list_projects(self, *, user_name: str) -> list[dict[str, Any]]:
        """Every project, most recently changed first, with its session
        count and the projects it may read."""

        return await self.client.fetch_all(
            _PROJECT_WITH_COUNTS + """
            WHERE p.user_name = %(user_name)s
            ORDER BY p.updated_at DESC
        """,
            {"user_name": user_name},
        )

    async def get_project(self, *, user_name: str, project_id: str) -> dict[str, Any] | None:
        rows = await self.client.fetch_all(
            _PROJECT_WITH_COUNTS + """
            WHERE p.user_name = %(user_name)s AND p.project_id = %(project_id)s
        """,
            {"user_name": user_name, "project_id": project_id},
        )
        return rows[0] if rows else None

    async def readable_project_ids(self, *, user_name: str, project_ids: list[str]) -> list[str]:
        """Those of ``project_ids`` that are active or archived."""

        rows = await self.client.fetch_all(
            """
                SELECT project_id FROM public.projects
                WHERE user_name = %(user_name)s AND project_id = ANY(%(allowed)s)
                AND status IN ('active', 'archived')
            """,
            {"user_name": user_name, "allowed": project_ids},
        )
        return [r["project_id"] for r in rows]

    async def project_statuses(self, *, user_name: str, project_ids: list[str]) -> dict[str, str]:
        """The status of each of ``project_ids`` that exists."""

        rows = await self.client.fetch_all(
            """
            SELECT project_id, status FROM public.projects
            WHERE user_name = %(user_name)s AND project_id = ANY(%(requested)s)
        """,
            {"user_name": user_name, "requested": project_ids},
        )
        return {r["project_id"]: r["status"] for r in rows}

    async def session_ids(self, *, user_name: str, project_id: str) -> list[str]:
        """The project's sessions that are not deleted, oldest first."""

        rows = await self.client.fetch_all(
            """
            SELECT session_id
            FROM public.sessions
            WHERE user_name = %(user_name)s
              AND project_id = %(project_id)s
              AND status <> 'deleted'
            ORDER BY created_at ASC
            """,
            {"user_name": user_name, "project_id": project_id},
        )
        return [row["session_id"] for row in rows]

    async def session_participation(self, *, user_name: str, project_id: str) -> list[dict[str, Any]]:
        """Whether each open session feeds semantic work, and from which
        message on."""

        return await self.client.fetch_all(
            """
            SELECT session_id, semantic_participation_enabled,
                   semantic_participation_after_message_id
            FROM public.sessions
            WHERE user_name = %(user_name)s
              AND project_id = %(project_id)s
              AND status <> 'deleted'
            ORDER BY created_at ASC
            """,
            {"user_name": user_name, "project_id": project_id},
        )

    async def workspaces(self, *, user_name: str, project_id: str) -> Any | None:
        """The project's stored workspaces; None when there is no project."""

        row = await self.client.fetch_one(
            "SELECT workspaces FROM public.projects WHERE user_name = %s AND project_id = %s",
            (user_name, project_id),
        )
        return None if row is None else row["workspaces"]


    async def readable_project_ids_for_user(self, *, user_name: str) -> list[str]:
        """Every active or archived project of the user, by id."""

        rows = await self.client.fetch_all(
            """
            SELECT project_id
            FROM public.projects
            WHERE user_name = %(user_name)s
              AND status IN ('active', 'archived')
            ORDER BY project_id
            """,
            {"user_name": user_name},
        )
        return [str(row["project_id"]) for row in rows if row.get("project_id")]


__all__ = ["ProjectReader"]
