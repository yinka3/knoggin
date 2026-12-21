"""A project's memory beside its Context: open loops and what it is focused on.

Open loops are what an agent said it would do, follow up on, or check in the
project. The user can see them, close them as the agent would, or remove
them. The focus is the project's salience: what it has been about lately.
"""

from uuid import UUID

from pydantic import ValidationError
from starlette.responses import JSONResponse
from starlette.routing import Route

from contracts.project_memory import CloseLoop
from core.project.open_loops import LIST_STATUSES, MAX_LISTED, OpenLoopStore
from core.project.salience import SalienceStore
from routes.project_settings import _error, _json, _project_error

_TIMES = ("due_at", "last_surfaced_at", "created_at", "expires_at", "closed_at")


def _public(loop: dict) -> dict:
    loop = dict(loop)
    loop["loop_id"] = str(loop["loop_id"])
    for key in _TIMES:
        loop[key] = loop[key].isoformat() if loop[key] is not None else None
    loop["mention_terms"] = list(loop["mention_terms"] or [])
    return loop


def _loops(request) -> OpenLoopStore:
    runtime = request.app.state.runtime
    return OpenLoopStore(
        runtime.resources.postgres,
        user_name=runtime.sessions.user_name,
        project_id=request.path_params["project_id"],
    )


def _loop_id(request) -> str | None:
    try:
        return str(UUID(request.path_params["loop_id"]))
    except ValueError:
        return None


async def list_open_loops(request):
    runtime = request.app.state.runtime
    if error := await _project_error(runtime, request.path_params["project_id"], write=False):
        return error
    status = request.query_params.get("status", "open")
    try:
        limit = int(request.query_params.get("limit", "50"))
    except ValueError:
        limit = 0
    if status not in LIST_STATUSES or not 1 <= limit <= MAX_LISTED:
        return _error(
            "invalid_query",
            f"status must be one of {', '.join(LIST_STATUSES)}; limit 1 to {MAX_LISTED}",
            422,
        )
    loops = await _loops(request).list_loops(status=status, limit=limit)
    return JSONResponse({"loops": [_public(loop) for loop in loops]})


async def close_open_loop(request):
    runtime = request.app.state.runtime
    if error := await _project_error(runtime, request.path_params["project_id"], write=True):
        return error
    try:
        body = CloseLoop.model_validate(await _json(request))
    except ValidationError:
        return _error("invalid_close", "outcome must be done or dropped", 422)
    loop_id = _loop_id(request)
    if loop_id is None or not await _loops(request).close(
        loop_id, outcome=body.outcome, note=body.note
    ):
        return _error("open_loop_not_found", "No open loop with that ID here", 404)
    return JSONResponse({"loop_id": loop_id, "status": body.outcome})


async def delete_open_loop(request):
    runtime = request.app.state.runtime
    if error := await _project_error(runtime, request.path_params["project_id"], write=True):
        return error
    loop_id = _loop_id(request)
    if loop_id is None or not await _loops(request).delete(loop_id):
        return _error("open_loop_not_found", "No open loop with that ID here", 404)
    return JSONResponse({"deleted": loop_id})


async def get_focus(request):
    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    if error := await _project_error(runtime, project_id, write=False):
        return error
    scores = await SalienceStore(
        runtime.resources.postgres, user_name=runtime.sessions.user_name,
        project_id=project_id,
    ).scores(limit=50)
    return JSONResponse({"entities": [
        {
            "entity_id": int(row["entity_id"]),
            "name": row["canonical_name"],
            "topic": row["topic"],
            "score": round(float(row["score"]), 3),
        }
        for row in scores
    ]})


routes = [
    Route("/v1/projects/{project_id}/open-loops", list_open_loops, methods=["GET"]),
    Route(
        "/v1/projects/{project_id}/open-loops/{loop_id}/close",
        close_open_loop, methods=["POST"],
    ),
    Route(
        "/v1/projects/{project_id}/open-loops/{loop_id}", delete_open_loop,
        methods=["DELETE"],
    ),
    Route("/v1/projects/{project_id}/focus", get_focus, methods=["GET"]),
]
