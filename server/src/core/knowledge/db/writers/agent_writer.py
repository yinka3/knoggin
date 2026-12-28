"""Writes to a user's durable agents (the agents table) and the Brain snapshot
each new agent starts with."""

from __future__ import annotations

from typing import Any

# A new agent's Brain is kept as its first snapshot, in the same statement.
_FIRST_SNAPSHOT = """
            INSERT INTO public.agent_brain_snapshots (
                agent_id, revision, user_name, content, edited_by,
                change_type, change_summary
            )
            SELECT agent_id, brain_revision, user_name, COALESCE(brain, ''),
                   {edited_by}, {change_type}, {change_summary}
            FROM inserted
"""


class AgentWriter:
    """Agent rows, scoped to one user."""

    def __init__(self, client) -> None:
        self.client = client

    async def insert_default_agent(self, **row: Any) -> None:
        """The user's default agent, unless they already have one."""

        await self.client.execute(
            """
            WITH inserted AS (
                INSERT INTO public.agents (
                agent_id, user_name, name, persona, brain, model, temperature,
                enabled_tools, is_default
                ) VALUES (
                    %(agent_id)s, %(user_name)s, %(name)s, %(persona)s, %(brain)s,
                    %(model)s, %(temperature)s, %(enabled_tools)s, true
                )
                ON CONFLICT (user_name) WHERE is_default DO NOTHING
                RETURNING agent_id, user_name, brain_revision, brain
            )""" + _FIRST_SNAPSHOT.format(
                edited_by="'seed'", change_type="'initial_seed'", change_summary="'Initial Brain'",
            ),
            row,
        )

    async def insert_maintenance_agent(self, **row: Any) -> None:
        """The user's Maintenance agent, unless it exists."""

        await self.client.execute(
            """
            WITH inserted AS (
                INSERT INTO public.agents (
                    agent_id, user_name, name, persona, brain, model, temperature,
                    enabled_tools, is_default
                ) VALUES (
                    %(agent_id)s, %(user_name)s, %(name)s, %(persona)s, %(brain)s,
                    %(model)s, %(temperature)s, %(enabled_tools)s, false
                )
                ON CONFLICT (agent_id) DO NOTHING
                RETURNING agent_id, user_name, brain_revision, brain
            )""" + _FIRST_SNAPSHOT.format(
                edited_by="'seed'", change_type="'initial_seed'", change_summary="'Initial Brain'",
            ),
            row,
        )

    async def insert_agent(self, **row: Any) -> None:
        """An agent the user created."""

        await self.client.execute(
            """
            WITH inserted AS (
                INSERT INTO public.agents (
                agent_id, user_name, name, persona, brain,
                model, temperature, enabled_tools, is_default, aac_enabled
                ) VALUES (
                    %(agent_id)s, %(user_name)s, %(name)s, %(persona)s, %(brain)s,
                    %(model)s, %(temperature)s, %(enabled_tools)s, false, false
                )
                RETURNING agent_id, user_name, brain_revision, brain
            )""" + _FIRST_SNAPSHOT.format(
                edited_by="'user'", change_type="'initial_seed'", change_summary="'Initial Brain'",
            ),
            row,
        )

    async def insert_specialist(self, **row: Any) -> None:
        """A specialist an agent spawned, keeping its parent in spawned_by."""

        await self.client.execute(
            """
            WITH inserted AS (
                INSERT INTO public.agents (
                    agent_id, user_name, name, persona, brain,
                    model, temperature, enabled_tools, is_default,
                    aac_enabled, spawned_by
                ) VALUES (
                    %(agent_id)s, %(user_name)s, %(name)s, %(persona)s,
                    %(brain)s, %(model)s, %(temperature)s, %(enabled_tools)s,
                    false, false, %(spawned_by)s
                )
                RETURNING agent_id, user_name, brain_revision, brain
            )""" + _FIRST_SNAPSHOT.format(
                edited_by="'aac_spawn'", change_type="'specialist_spawn'",
                change_summary="%(change_summary)s",
            ),
            row,
        )

    async def update_agent(
        self,
        *,
        user_name: str,
        agent_id: str,
        changes: dict[str, Any],
        expected_brain_revision: int | None = None,
        snapshot_summary: str | None = None,
    ) -> int:
        """Change an agent's columns; the number of rows changed.

        ``changes`` maps name, brain, model, temperature or enabled_tools to
        the new value. A Brain change needs ``expected_brain_revision``, raises
        the revision and matches no row if another change came first; with
        ``snapshot_summary`` the new Brain is also kept as a snapshot.
        """

        updates = []
        params: dict[str, Any] = {"user_name": user_name, "agent_id": agent_id}
        for column in ("name", "brain", "model", "temperature", "enabled_tools"):
            if column not in changes:
                continue
            updates.append(f"{column} = %({column})s")
            params[column] = changes[column]
            if column == "brain":
                updates.append("brain_revision = brain_revision + 1")
                params["expected_brain_revision"] = expected_brain_revision
        updates.append("updated_at = now()")
        set_clause = ", ".join(updates)
        where_clause = """
                WHERE user_name = %(user_name)s
                  AND agent_id = %(agent_id)s
        """
        if "brain" in changes:
            where_clause += " AND brain_revision = %(expected_brain_revision)s"

        if "brain" in changes and snapshot_summary is not None:
            params["change_summary"] = snapshot_summary
            query = f'''
                WITH updated AS (
                    UPDATE public.agents
                    SET {set_clause}
                    {where_clause}
                    RETURNING agent_id, user_name, brain_revision, brain
                )
                INSERT INTO public.agent_brain_snapshots (
                    agent_id,
                    revision,
                    user_name,
                    content,
                    edited_by,
                    change_type,
                    change_summary
                )
                SELECT
                    agent_id,
                    brain_revision,
                    user_name,
                    COALESCE(brain, ''),
                    'user',
                    'full_user_update',
                    %(change_summary)s
                FROM updated
            '''
        else:
            query = f'''
                UPDATE public.agents
                SET {set_clause}
                {where_clause}
            '''
        return await self.client.execute(query, params)

    async def mark_default(self, *, user_name: str, agent_id: str) -> None:
        await self.client.execute(
            """
                    UPDATE public.agents
                    SET is_default = true, updated_at = now()
                    WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
                    """,
            {"user_name": user_name, "agent_id": agent_id},
        )

    async def set_persona(self, *, user_name: str, agent_id: str, persona: str) -> None:
        await self.client.execute(
            """
            UPDATE public.agents
            SET persona = %(persona)s, updated_at = now()
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
            """,
            {"persona": persona, "user_name": user_name, "agent_id": agent_id},
        )

    async def set_aac_enabled(self, *, user_name: str, agent_id: str, enabled: bool) -> None:
        await self.client.execute(
            """
            UPDATE public.agents
            SET aac_enabled = %(aac_enabled)s, updated_at = now()
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
            """,
            {"user_name": user_name, "agent_id": agent_id, "aac_enabled": enabled},
        )

    async def mark_turn_completed(self, *, user_name: str, agent_id: str, at) -> int:
        return await self.client.execute(
            """
            UPDATE public.agents
            SET last_turn_at = %(last_turn_at)s, updated_at = NOW()
            WHERE user_name = %(user_name)s AND agent_id = %(agent_id)s
            """,
            {"user_name": user_name, "agent_id": agent_id, "last_turn_at": at},
        )

    async def delete_agent(self, *, user_name: str, agent_id: str) -> int:
        """Delete an agent that is not the default; rows deleted."""

        return await self.client.execute(
            """
                DELETE FROM public.agents
                WHERE user_name = %(user_name)s
                  AND agent_id = %(agent_id)s
                  AND is_default = false
                """,
            {"user_name": user_name, "agent_id": agent_id},
        )

    async def set_default(self, *, user_name: str, agent_id: str) -> bool:
        """Make this agent the only default, in one transaction; False when
        there is no such agent."""

        async with self.client.transaction() as cur:
            await cur.execute(
                """
                    SELECT agent_id
                    FROM public.agents
                    WHERE user_name = %(user_name)s
                      AND agent_id = %(agent_id)s
                    FOR UPDATE
                    """,
                {"user_name": user_name, "agent_id": agent_id},
            )
            if await cur.fetchone() is None:
                return False
            await cur.execute(
                """
                    UPDATE public.agents
                    SET is_default = false,
                        updated_at = now()
                    WHERE user_name = %(user_name)s AND is_default = true
                    """,
                {"user_name": user_name},
            )
            await cur.execute(
                """
                    UPDATE public.agents
                    SET is_default = true,
                        updated_at = now()
                    WHERE user_name = %(user_name)s
                      AND agent_id = %(agent_id)s
                    """,
                {"user_name": user_name, "agent_id": agent_id},
            )
        return True

    async def write_brain(
        self,
        *,
        user_name: str,
        agent_id: str,
        expected_revision: int,
        content: str,
        snapshot: dict[str, Any] | None = None,
    ) -> int:
        """Replace the Brain an agent edited if it is still at
        ``expected_revision``; rows changed (0 when another change came first).

        ``snapshot`` keeps the new Brain as a restore point: it holds
        change_type ('section_edit' or 'section_restore'), changed_section,
        change_summary and, for a restore, restored_from_revision.
        """

        params = {
            "user_name": user_name,
            "agent_id": agent_id,
            "expected_revision": expected_revision,
            "content": content,
        }
        if snapshot is None:
            return await self.client.execute(
                """
                    UPDATE public.agents
                    SET brain = %(content)s,
                        brain_revision = brain_revision + 1,
                        updated_at = now()
                    WHERE user_name = %(user_name)s
                      AND agent_id = %(agent_id)s
                      AND brain_revision = %(expected_revision)s
                """,
                params,
            )
        params["changed_section"] = snapshot["changed_section"]
        params["change_summary"] = snapshot["change_summary"]
        if snapshot["change_type"] == "section_restore":
            params["restored_from_revision"] = snapshot["restored_from_revision"]
            return await self.client.execute(
                """
                WITH changed AS (
                    UPDATE public.agents
                    SET brain = %(content)s,
                        brain_revision = brain_revision + 1,
                        updated_at = now()
                    WHERE user_name = %(user_name)s
                      AND agent_id = %(agent_id)s
                      AND brain_revision = %(expected_revision)s
                    RETURNING agent_id, user_name, brain_revision, brain
                )
                INSERT INTO public.agent_brain_snapshots (
                    agent_id,
                    revision,
                    user_name,
                    content,
                    edited_by,
                    change_type,
                    changed_section,
                    change_summary,
                    restored_from_revision
                )
                SELECT
                    agent_id,
                    brain_revision,
                    user_name,
                    brain,
                    'agent',
                    'section_restore',
                    %(changed_section)s,
                    %(change_summary)s,
                    %(restored_from_revision)s
                FROM changed
                """,
                params,
            )
        return await self.client.execute(
            """
                    WITH changed AS (
                        UPDATE public.agents
                        SET brain = %(content)s,
                            brain_revision = brain_revision + 1,
                            updated_at = now()
                        WHERE user_name = %(user_name)s
                          AND agent_id = %(agent_id)s
                          AND brain_revision = %(expected_revision)s
                        RETURNING agent_id, user_name, brain_revision, brain
                    )
                    INSERT INTO public.agent_brain_snapshots (
                        agent_id,
                        revision,
                        user_name,
                        content,
                        edited_by,
                        change_type,
                        changed_section,
                        change_summary
                    )
                    SELECT
                        agent_id,
                        brain_revision,
                        user_name,
                        brain,
                        'agent',
                        'section_edit',
                        %(changed_section)s,
                        %(change_summary)s
                    FROM changed
                """,
            params,
        )


__all__ = ["AgentWriter"]
