"""Reads of a user's durable agents (the agents table)."""

from __future__ import annotations

from typing import Any

_AGENT_COLUMNS = """
            SELECT agent_id, name, persona, brain, model, temperature,
                   enabled_tools, is_default, aac_enabled, spawned_by,
                   brain_revision, created_at, last_turn_at
            FROM public.agents"""


class AgentReader:
    """Agent rows, scoped to one user."""

    def __init__(self, client) -> None:
        self.client = client

    async def list_agents(self, *, user_name: str) -> list[dict[str, Any]]:
        return await self.client.fetch_all(
            _AGENT_COLUMNS + """
            WHERE user_name = %(user_name)s
        """,
            {"user_name": user_name},
        )

    async def get_agent(self, *, user_name: str, agent_id: str) -> dict[str, Any] | None:
        rows = await self.client.fetch_all(
            _AGENT_COLUMNS + """
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
        """,
            {"user_name": user_name, "agent_id": agent_id},
        )
        return rows[0] if rows else None

    async def get_agent_by_name(self, *, user_name: str, name: str) -> dict[str, Any] | None:
        """The agent with this name, ignoring case."""

        rows = await self.client.fetch_all(
            _AGENT_COLUMNS + """
            WHERE user_name = %(user_name)s AND LOWER(name) = LOWER(%(name)s)
            LIMIT 1
        """,
            {"user_name": user_name, "name": name},
        )
        return rows[0] if rows else None

    async def default_agent_id(self, *, user_name: str) -> str | None:
        rows = await self.client.fetch_all(
            "SELECT agent_id FROM public.agents "
            "WHERE user_name = %(user_name)s AND is_default = true LIMIT 1",
            {"user_name": user_name},
        )
        return rows[0]["agent_id"] if rows else None

    async def oldest_agent_id(self, *, user_name: str) -> str | None:
        rows = await self.client.fetch_all(
            """
                SELECT agent_id
                FROM public.agents
                WHERE user_name = %(user_name)s
                ORDER BY created_at ASC, agent_id ASC
                LIMIT 1
                """,
            {"user_name": user_name},
        )
        return rows[0]["agent_id"] if rows else None

    async def brain_state(self, *, user_name: str, agent_id: str) -> dict[str, Any] | None:
        """An agent's Brain, persona and Brain revision."""

        rows = await self.client.fetch_all(
            """
            SELECT brain, persona, brain_revision
            FROM public.agents
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
            """,
            {"user_name": user_name, "agent_id": agent_id},
        )
        return rows[0] if rows else None

    async def brain_revision(self, *, user_name: str, agent_id: str) -> int | None:
        rows = await self.client.fetch_all(
            """
            SELECT brain_revision
            FROM public.agents
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
            """,
            {"user_name": user_name, "agent_id": agent_id},
        )
        return int(rows[0].get("brain_revision", 1)) if rows else None

    async def list_brain_snapshots(self, *, user_name: str, agent_id: str) -> list[dict[str, Any]]:
        """An agent's Brain restore points, newest first, without their text."""

        return await self.client.fetch_all(
            """
            SELECT
                revision,
                edited_by,
                change_type,
                changed_section,
                change_summary,
                restored_from_revision,
                created_at
            FROM public.agent_brain_snapshots
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
            ORDER BY revision DESC
            """,
            {"user_name": user_name, "agent_id": agent_id},
        )

    async def get_brain_snapshot(
        self, *, user_name: str, agent_id: str, revision: int
    ) -> dict[str, Any] | None:
        rows = await self.client.fetch_all(
            """
            SELECT
                revision,
                content,
                edited_by,
                change_type,
                changed_section,
                change_summary,
                restored_from_revision,
                created_at
            FROM public.agent_brain_snapshots
            WHERE user_name = %(user_name)s
              AND agent_id = %(agent_id)s
              AND revision = %(revision)s
            """,
            {"user_name": user_name, "agent_id": agent_id, "revision": revision},
        )
        return rows[0] if rows else None

    async def brain_snapshot_content(
        self, *, user_name: str, agent_id: str, revision: int
    ) -> str | None:
        """The text of one Brain restore point; None when there is none."""

        rows = await self.client.fetch_all(
            """
                SELECT content
                FROM public.agent_brain_snapshots
                WHERE user_name = %(user_name)s
                  AND agent_id = %(agent_id)s
                  AND revision = %(revision)s
                """,
            {"user_name": user_name, "agent_id": agent_id, "revision": revision},
        )
        return (rows[0].get("content") or "") if rows else None


__all__ = ["AgentReader"]
