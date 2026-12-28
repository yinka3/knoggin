"""Record an agent run for offline replay.

A capture keeps what a run was given, each step's model settings and output,
and every tool call with its exact result: the notebook is built only from
tool results and every prompt is built from the notebook, so a recorded run
can be replayed against changed prompt code on the same evidence.

Recording never fails or slows a run beyond two database writes: the row is
written at the start (its database start time is what a forget compares) and
everything else is written in one transaction at the end. Any storage error
is logged and the capture dropped.
"""

from __future__ import annotations

import json
from dataclasses import asdict, is_dataclass
from typing import Any

from loguru import logger

CAPTURE_VERSION = 1
_KINDS = frozenset({"briefing", "step", "step_output", "tool_result", "tool_skipped"})
_STATUSES = frozenset({"answered", "clarification", "failed", "stopped"})


def _plain(value: Any) -> Any:
    """JSON-ready, keeping structure; anything else is stored as its text."""

    if is_dataclass(value) and not isinstance(value, type):
        return asdict(value)
    model_dump = getattr(value, "model_dump", None)
    if callable(model_dump):
        return model_dump(mode="json")
    if isinstance(value, (set, frozenset, tuple)):
        return list(value)
    return str(value)


def _dumps(value: Any) -> str:
    return json.dumps(value, default=_plain, ensure_ascii=False, allow_nan=False)


class RunCapture:
    def __init__(
        self,
        postgres: Any,
        *,
        run_id: str,
        user_name: str,
        project_id: str,
        session_id: str,
        readable_project_ids: list[str] | tuple[str, ...],
        max_bytes: int,
        max_runs_per_project: int,
        max_age_days: int | None = None,
    ) -> None:
        self._postgres = postgres
        self.run_id = run_id
        self._user_name = user_name
        self._project_id = project_id
        self._session_id = session_id
        self._readable = sorted({project_id, *readable_project_ids})
        self._max_bytes = max_bytes
        self._max_runs = max_runs_per_project
        self._max_age_days = max_age_days
        self._events: list[tuple[str, str]] = []
        self._bytes = 0
        self.truncated = False
        self.started = False
        self._finished = False
        self._briefing: tuple[str, str, str] | None = None

    async def start(self, inputs: dict[str, Any]) -> None:
        """Write the run's row with what it was given."""

        try:
            payload = _dumps(inputs)
            async with self._postgres.transaction() as cur:
                await cur.execute(
                    """INSERT INTO public.agent_run_captures
                           (run_id, user_name, project_id, session_id,
                            readable_project_ids, inputs, capture_version)
                       VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s)
                       ON CONFLICT (run_id) DO NOTHING""",
                    (self.run_id, self._user_name, self._project_id, self._session_id,
                     self._readable, payload, CAPTURE_VERSION),
                )
                # Keep the newest runs of this project.
                await cur.execute(
                    """DELETE FROM public.agent_run_captures
                       WHERE run_id IN (
                           SELECT run_id FROM public.agent_run_captures
                           WHERE user_name = %s AND project_id = %s
                           ORDER BY started_at DESC, run_id DESC
                           OFFSET %s)""",
                    (self._user_name, self._project_id, self._max_runs),
                )
                if self._max_age_days is not None:
                    # And none older than the age limit, in any of the user's
                    # projects, so a project no longer used does not keep its own.
                    await cur.execute(
                        """DELETE FROM public.agent_run_captures
                           WHERE user_name = %s
                             AND started_at < now() - make_interval(days => %s)""",
                        (self._user_name, self._max_age_days),
                    )
        except Exception:
            logger.exception("Run capture: could not record the start of run {}", self.run_id)
            return
        self._bytes = len(payload)
        self.started = True

    def briefing(self, project_brief: str, project_context: str, documents_context: str) -> None:
        """The project texts a step's prompt used, when they changed."""

        current = (project_brief, project_context, documents_context)
        if current == self._briefing:
            return
        self._briefing = current
        self.record("briefing", {
            "project_brief": project_brief,
            "project_context": project_context,
            "documents_context": documents_context,
        })

    def record(self, kind: str, payload: dict[str, Any]) -> None:
        """Freeze one event now; later changes to `payload` are not kept."""

        if not self.started or self._finished:
            return
        if kind not in _KINDS:
            raise ValueError(f"Unknown run capture event: {kind}")
        try:
            text = _dumps(payload)
        except (TypeError, ValueError):
            text = _dumps({key: str(value) for key, value in payload.items()})
        if self._bytes + len(text) > self._max_bytes and "result" in payload:
            # Keep the call, its order and arguments; drop the body.
            self.truncated = True
            text = _dumps({**payload, "result": {"omitted_bytes": len(text)}})
        self._bytes += len(text)
        self._events.append((kind, text))

    async def finish(self, status: str, outcome: dict[str, Any]) -> None:
        """Write the run's events and how it ended, in one transaction."""

        if not self.started or self._finished:
            return
        self._finished = True
        if status not in _STATUSES:
            status = "failed"
        try:
            async with self._postgres.transaction() as cur:
                await cur.execute(
                    """SELECT 1 FROM public.agent_run_captures
                       WHERE run_id = %s AND user_name = %s FOR UPDATE""",
                    (self.run_id, self._user_name),
                )
                if await cur.fetchone() is None:
                    return  # erased by a forget, or pruned, while it ran
                if self._events:
                    await cur.executemany(
                        """INSERT INTO public.agent_run_capture_events
                               (run_id, sequence, kind, payload)
                           VALUES (%s, %s, %s, %s::jsonb)""",
                        [
                            (self.run_id, sequence, kind, text)
                            for sequence, (kind, text) in enumerate(self._events)
                        ],
                    )
                await cur.execute(
                    """UPDATE public.agent_run_captures
                       SET status = %s, outcome = %s::jsonb, truncated = %s,
                           finished_at = now()
                       WHERE run_id = %s""",
                    (status, _dumps(outcome), self.truncated, self.run_id),
                )
        except Exception:
            logger.exception("Run capture: could not record the end of run {}", self.run_id)
        finally:
            self._events.clear()


async def load_capture(postgres: Any, run_id: str) -> dict[str, Any] | None:
    """A captured run's row; None when there is no such run."""

    return await postgres.fetch_one(
        "SELECT * FROM public.agent_run_captures WHERE run_id = %s", (run_id,),
    )


async def load_capture_events(postgres: Any, run_id: str) -> list[dict[str, Any]]:
    """A captured run's events, in order."""

    return await postgres.fetch_all(
        "SELECT kind, payload FROM public.agent_run_capture_events "
        "WHERE run_id = %s ORDER BY sequence", (run_id,),
    )
