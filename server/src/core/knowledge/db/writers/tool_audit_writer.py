"""The audit trail of an agent's write tools (the agent_tool_audits table)."""

from __future__ import annotations

from typing import Any


class ToolAuditWriter:
    def __init__(self, client) -> None:
        self.client = client

    async def start(self, **row: Any) -> None:
        """Record a write tool call as started; ``arguments`` is JSON text."""

        await self.client.execute(
            """
        INSERT INTO public.agent_tool_audits (
            audit_id,
            user_name,
            agent_id,
            project_id,
            session_id,
            run_id,
            tool_name,
            capability,
            arguments,
            status
        ) VALUES (
            %(audit_id)s,
            %(user_name)s,
            %(agent_id)s,
            %(project_id)s,
            %(session_id)s,
            %(run_id)s,
            %(tool_name)s,
            %(capability)s,
            %(arguments)s::jsonb,
            'started'
        )
        """,
            row,
        )

    async def finish(self, *, audit_id: str, status: str, result: str | None, error: str | None) -> None:
        """Record how the call ended; ``result`` is JSON text."""

        await self.client.execute(
            """
        UPDATE public.agent_tool_audits
        SET status = %(status)s,
            result = %(result)s::jsonb,
            error = %(error)s,
            completed_at = NOW()
        WHERE audit_id = %(audit_id)s
        """,
            {"audit_id": audit_id, "status": status, "result": result, "error": error},
        )


__all__ = ["ToolAuditWriter"]
