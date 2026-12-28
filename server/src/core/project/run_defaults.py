"""A project's saved run depth: what a run uses when the user set no mode and
their words asked for none.

It is saved only when the user confirms it, such as a "from now on" ask JEV
proposed (core.agent.run_settings_choice); nothing saves it by itself.
"""

from __future__ import annotations

from typing import Any, Literal, get_args

RunDepth = Literal["quick", "standard", "research", "deep_research"]
RUN_DEPTHS: tuple[str, ...] = get_args(RunDepth)


async def read_default_depth(postgres: Any, user_name: str, project_id: str) -> RunDepth | None:
    """The project's saved depth, or None for the usual run."""

    rows = await postgres.fetch_all(
        "SELECT default_run_depth FROM public.projects "
        "WHERE user_name = %s AND project_id = %s",
        (user_name, project_id),
    )
    depth = rows[0]["default_run_depth"] if rows else None
    return depth if depth in RUN_DEPTHS else None


async def save_default_depth(
    postgres: Any, user_name: str, project_id: str, depth: RunDepth | None,
) -> bool:
    """Save the project's depth; None clears it. False when there is no such
    project."""

    if depth is not None and depth not in RUN_DEPTHS:
        raise ValueError(f"unknown run depth: {depth!r}")
    rows = await postgres.fetch_all(
        "UPDATE public.projects SET default_run_depth = %s, updated_at = now() "
        "WHERE user_name = %s AND project_id = %s RETURNING project_id",
        (depth, user_name, project_id),
    )
    return bool(rows)


__all__ = ["RUN_DEPTHS", "RunDepth", "read_default_depth", "save_default_depth"]
