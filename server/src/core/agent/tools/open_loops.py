"""Agent tools to open and close the project's open loops."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Dict, List, Optional

from common.exceptions import ToolExecutionError
from core.project.open_loops import OpenLoopStore


def _due_at(value: Optional[str]) -> Optional[datetime]:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("due_at must be an ISO 8601 date or time")
    try:
        parsed = datetime.fromisoformat(value.strip())
    except ValueError as exc:
        raise ValueError("due_at must be an ISO 8601 date or time") from exc
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)


class OpenLoopTools:
    """Mixed into the agent's tools; needs postgres, scope ids and agent_run."""

    def _open_loop_store(self, tool: str) -> OpenLoopStore:
        postgres = getattr(self, "postgres", None)
        if postgres is None:
            raise ToolExecutionError(tool, "Open loops are unavailable")
        return OpenLoopStore(postgres, user_name=self.user_name, project_id=self.project_id)

    def _remember_loop(self, loop_id: str) -> str:
        """The short handle (L1, L2) this run uses for a loop."""
        run = getattr(self, "agent_run", None)
        if run is None:
            return str(loop_id)
        handles: Dict[str, str] = run.open_loop_handles
        for handle, known in handles.items():
            if known == str(loop_id):
                return handle
        handle = f"L{len(handles) + 1}"
        handles[handle] = str(loop_id)
        return handle

    async def add_open_loop(
        self,
        kind: str,
        statement: str,
        due_at: Optional[str] = None,
        mention_terms: Optional[List[str]] = None,
        at_next_session: bool = False,
    ) -> Dict:
        run = getattr(self, "agent_run", None)
        loop = await self._open_loop_store("add_open_loop").open(
            kind=kind,
            statement=statement,
            session_id=self.session_id,
            agent_id=getattr(self, "agent_id", None) if getattr(self, "agent_id", None)
            != "AGENT_IDENTITY" else None,
            source_message_id=getattr(run, "user_message_id", None),
            due_at=_due_at(due_at),
            mention_terms=mention_terms or (),
            at_next_session=bool(at_next_session),
        )
        return {
            "status": "open",
            "loop": self._remember_loop(loop["loop_id"]),
            "kind": loop["kind"],
            "statement": loop["statement"],
        }

    async def close_open_loop(
        self, loop: str, outcome: str, note: Optional[str] = None
    ) -> Dict:
        run = getattr(self, "agent_run", None)
        handles = run.open_loop_handles if run is not None else {}
        loop_id = handles.get(loop.strip(), loop.strip()) if isinstance(loop, str) else ""
        try:
            closed = await self._open_loop_store("close_open_loop").close(
                loop_id, outcome=outcome, note=note
            )
        except ValueError:
            raise
        except Exception as exc:  # a malformed id is not an internal failure
            raise ToolExecutionError(
                "close_open_loop", "That open loop is not known here"
            ) from exc
        if not closed:
            raise ToolExecutionError(
                "close_open_loop", f"{loop} is not an open loop in this project"
            )
        return {"status": outcome, "loop": loop}
