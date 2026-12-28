"""Open loops: what an agent said it would do, follow up on, or check.

They are project memory (the project_open_loops table). A loop fires at the start of a
run, and fired loops go into the prompt:

- when it is due,
- when the question mentions one of its terms, or
- for an at-next-chat loop, in a later chat than the one that opened it.

A due or next-chat loop fires once per chat, so an unanswered follow-up comes
back in the next chat instead of on every turn. A mention always fires.
"""

from __future__ import annotations

import re
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence

from common.scoping import require_scope_value

LOOP_KINDS = ("commitment", "follow_up", "hypothesis")
# A hypothesis nobody confirms should not linger.
HYPOTHESIS_DAYS = 30
MAX_FIRED = 5
MAX_OPEN_PER_PROJECT = 50
LIST_STATUSES = ("open", "closed", "all")
MAX_LISTED = 200
_MAX_TERMS = 5


def _mentions(text: str, term: str) -> bool:
    return re.search(rf"(?<!\w){re.escape(term)}(?!\w)", text, re.IGNORECASE) is not None


def fired_loops(
    loops: Sequence[Dict[str, Any]], *, query: str, session_id: str, now: datetime
) -> List[Dict[str, Any]]:
    """The open, unexpired loops that fire for this run, newest first."""

    fired = []
    for loop in loops:
        if loop["status"] != "open" or (
            loop["expires_at"] is not None and loop["expires_at"] <= now
        ):
            continue
        new_chat = loop["last_surfaced_session_id"] != session_id
        due = loop["due_at"] is not None and loop["due_at"] <= now and new_chat
        later_chat = (
            loop["at_next_session"] and loop["source_session_id"] != session_id and new_chat
        )
        mentioned = any(_mentions(query, term) for term in loop["mention_terms"])
        if due or later_chat or mentioned:
            fired.append(loop)
    fired.sort(key=lambda loop: loop["created_at"], reverse=True)
    return fired[:MAX_FIRED]


class OpenLoopStore:
    """One project's open loops, for one user."""

    def __init__(self, client, *, user_name: str, project_id: str) -> None:
        self.client = client
        self.user_name = require_scope_value(user_name, "user_name", "OpenLoopStore")
        self.project_id = require_scope_value(project_id, "project_id", "OpenLoopStore")

    async def open(
        self,
        *,
        kind: str,
        statement: str,
        session_id: str,
        agent_id: Optional[str] = None,
        source_message_id: Optional[int] = None,
        due_at: Optional[datetime] = None,
        mention_terms: Sequence[str] = (),
        at_next_session: bool = False,
    ) -> Dict[str, Any]:
        """Record one loop; it must have a way to fire."""
        if kind not in LOOP_KINDS:
            raise ValueError(f"kind must be one of {', '.join(LOOP_KINDS)}")
        statement = " ".join(statement.split()) if isinstance(statement, str) else ""
        if not 1 <= len(statement) <= 500:
            raise ValueError("statement must be 1 to 500 characters")
        terms = list(dict.fromkeys(
            " ".join(term.split()) for term in mention_terms
            if isinstance(term, str) and term.strip()
        ))
        if len(terms) > _MAX_TERMS or any(len(term) > 80 for term in terms):
            raise ValueError(f"mention_terms takes at most {_MAX_TERMS} terms of 80 characters")
        if due_at is None and not terms and not at_next_session:
            raise ValueError(
                "An open loop needs a way to come back: due_at, mention_terms, "
                "or at_next_session"
            )
        expires_at = (
            datetime.now(timezone.utc) + timedelta(days=HYPOTHESIS_DAYS)
            if kind == "hypothesis" else None
        )
        row = await self.client.fetch_one(
            """
            INSERT INTO public.project_open_loops (
                loop_id, project_id, user_name, agent_id, kind, statement, due_at,
                mention_terms, at_next_session, source_session_id,
                source_message_id, expires_at
            )
            SELECT %(loop_id)s, project.project_id, project.user_name,
                   %(agent_id)s, %(kind)s, %(statement)s, %(due_at)s,
                   %(terms)s, %(at_next_session)s, %(session_id)s,
                   %(source_message_id)s, %(expires_at)s
            FROM public.projects AS project
            WHERE project.project_id = %(project_id)s
              AND project.user_name = %(user_name)s
              AND (
                  SELECT count(*) FROM public.project_open_loops AS existing
                  WHERE existing.project_id = project.project_id
                    AND existing.status = 'open'
              ) < %(max_open)s
            RETURNING loop_id, kind, statement, due_at, mention_terms,
                      at_next_session, expires_at
            """,
            {
                "loop_id": uuid.uuid4(), "agent_id": agent_id, "kind": kind,
                "statement": statement, "due_at": due_at, "terms": terms,
                "at_next_session": at_next_session, "session_id": session_id,
                "source_message_id": source_message_id, "expires_at": expires_at,
                "project_id": self.project_id, "user_name": self.user_name,
                "max_open": MAX_OPEN_PER_PROJECT,
            },
        )
        if row is None:
            raise ValueError(
                "The loop was not opened: this project is not available, or it "
                f"already has {MAX_OPEN_PER_PROJECT} open loops (close some first)"
            )
        return dict(row)

    async def close(self, loop_id: str, *, outcome: str, note: Optional[str] = None) -> bool:
        """Close an open loop as done or dropped; False if it is not open here."""
        if outcome not in {"done", "dropped"}:
            raise ValueError("outcome must be done or dropped")
        note = " ".join(note.split())[:500] if isinstance(note, str) and note.strip() else None
        updated = await self.client.execute(
            """
            UPDATE public.project_open_loops
            SET status = %(outcome)s, close_note = %(note)s, closed_at = now(),
                updated_at = now()
            WHERE loop_id = %(loop_id)s AND project_id = %(project_id)s
              AND user_name = %(user_name)s AND status = 'open'
            """,
            {
                "outcome": outcome, "note": note, "loop_id": loop_id,
                "project_id": self.project_id, "user_name": self.user_name,
            },
        )
        return updated == 1

    async def list_loops(self, *, status: str = "open", limit: int = 50) -> List[Dict[str, Any]]:
        """The project's loops, newest first: open ones, closed ones, or all.

        An open loop past its expiry no longer fires; it is listed as expired.
        """
        if status not in LIST_STATUSES:
            raise ValueError(f"status must be one of {', '.join(LIST_STATUSES)}")
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= MAX_LISTED:
            raise ValueError(f"limit must be 1 to {MAX_LISTED}")
        rows = await self.client.fetch_all(
            """
            SELECT loop_id, agent_id, kind, statement, due_at, mention_terms,
                   at_next_session, status, close_note, source_session_id,
                   source_message_id, last_surfaced_session_id, last_surfaced_at,
                   created_at, expires_at, closed_at,
                   (status = 'open' AND expires_at IS NOT NULL AND expires_at <= now())
                       AS expired
            FROM public.project_open_loops
            WHERE project_id = %(project_id)s AND user_name = %(user_name)s
              AND (%(status)s = 'all' OR (%(status)s = 'open') = (status = 'open'))
            ORDER BY created_at DESC, loop_id
            LIMIT %(limit)s
            """,
            {
                "project_id": self.project_id, "user_name": self.user_name,
                "status": status, "limit": limit,
            },
        )
        return [dict(row) for row in rows or []]

    async def open_statements(self) -> List[str]:
        """The statements of the project's 20 newest open loops."""

        rows = await self.client.fetch_all(
            "SELECT statement FROM public.project_open_loops "
            "WHERE project_id = %(project_id)s AND status = 'open' "
            "ORDER BY created_at DESC LIMIT 20",
            {"project_id": self.project_id},
        )
        return [row["statement"] for row in rows]

    async def delete(self, loop_id: str) -> bool:
        """Remove a loop entirely, open or closed; False if it is not in this project."""
        deleted = await self.client.execute(
            """
            DELETE FROM public.project_open_loops
            WHERE loop_id = %(loop_id)s AND project_id = %(project_id)s
              AND user_name = %(user_name)s
            """,
            {"loop_id": loop_id, "project_id": self.project_id, "user_name": self.user_name},
        )
        return deleted == 1

    async def fire(self, *, query: str, session_id: str) -> List[Dict[str, Any]]:
        """The loops that fire for this run, marked as shown in this chat."""
        rows = await self.client.fetch_all(
            """
            SELECT loop_id, kind, statement, due_at, mention_terms, at_next_session,
                   status, source_session_id, last_surfaced_session_id, created_at,
                   expires_at, now() AS checked_at
            FROM public.project_open_loops
            WHERE project_id = %(project_id)s AND user_name = %(user_name)s
              AND status = 'open'
            ORDER BY created_at DESC
            LIMIT %(limit)s
            """,
            {
                "project_id": self.project_id, "user_name": self.user_name,
                "limit": MAX_OPEN_PER_PROJECT,
            },
        )
        if not rows:
            return []
        loops = [dict(row) for row in rows]
        fired = fired_loops(
            loops, query=query, session_id=session_id, now=loops[0]["checked_at"]
        )
        if fired:
            await self.client.execute(
                """
                UPDATE public.project_open_loops
                SET last_surfaced_session_id = %(session_id)s, last_surfaced_at = now()
                WHERE loop_id = ANY(%(loop_ids)s) AND project_id = %(project_id)s
                """,
                {
                    "session_id": session_id, "project_id": self.project_id,
                    "loop_ids": [loop["loop_id"] for loop in fired],
                },
            )
        return fired


async def forget_messages_in_open_loops(
    cursor, *, project_id: str, message_ids: Sequence[int]
) -> None:
    """A loop opened while answering a forgotten message is forgotten too."""
    if not message_ids:
        return
    await cursor.execute(
        """
        DELETE FROM public.project_open_loops
        WHERE project_id = %(project_id)s AND source_message_id = ANY(%(message_ids)s)
        """,
        {"project_id": project_id, "message_ids": list(message_ids)},
    )
