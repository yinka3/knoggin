"""Context's revision history, and restoring an earlier revision."""

from uuid import UUID

from pydantic import ValidationError
from starlette.responses import JSONResponse
from starlette.routing import Route

from contracts.context_notes import ContextRestore
from core.knowledge.context.models import (
    ContextProjectionConflictError,
    ContextRevisionConflictError,
    ContextWindowActiveError,
)
from project_lease import project_runtime
from routes.project_settings import _error, _json, _project_error

_MAX_LIMIT = 200


def _revision_id(request) -> UUID | None:
    try:
        return UUID(request.path_params["revision_id"])
    except ValueError:
        return None


def _not_found() -> JSONResponse:
    return _error("context_revision_not_found", "Context revision not found", 404)


def _time(value):
    return value.isoformat() if hasattr(value, "isoformat") else value


def _block(block, hidden: str | None = None) -> dict:
    # A forget covers a hidden block: its words stay out of every reply,
    # also before erasure replaces them.
    return {
        "block_id": str(block.block_id),
        "section_key": block.section_key,
        "assertion_kind": str(block.assertion_kind),
        "markdown": None if hidden else block.markdown,
        "hidden": hidden,
    }


async def list_revisions(request):
    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    if error := await _project_error(runtime, project_id, write=False):
        return error
    try:
        limit = int(request.query_params.get("limit", 50))
        before = request.query_params.get("before")
        before = None if before is None else int(before)
    except ValueError:
        limit = 0
    if not 1 <= limit <= _MAX_LIMIT:
        return _error(
            "invalid_query", f"limit must be 1 to {_MAX_LIMIT} and before an integer", 422
        )
    rows = await runtime.resources.knowledge_store.list_project_context_revisions(
        user_name=runtime.sessions.user_name, project_id=project_id,
        limit=limit, before_number=before,
    )
    return JSONResponse({
        "revisions": [{
            "revision_id": str(row["revision_id"]),
            "revision_number": row["revision_number"],
            "parent_revision_id": (
                str(row["parent_revision_id"]) if row["parent_revision_id"] else None
            ),
            "change": row["change"],
            "edit_summary": row["edit_summary"],
            "maintained": row["maintained"],
            "block_count": row["block_count"],
            "current": row["is_current"],
            "created_at": _time(row["created_at"]),
        } for row in rows],
        "next_before": rows[-1]["revision_number"] if len(rows) == limit else None,
    })


async def read_revision(request):
    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    if error := await _project_error(runtime, project_id, write=False):
        return error
    if (revision_id := _revision_id(request)) is None:
        return _not_found()
    store = runtime.resources.knowledge_store
    scope = {"user_name": runtime.sessions.user_name, "project_id": project_id}
    snapshot = await store.get_project_context_snapshot(str(revision_id), **scope)
    if snapshot is None:
        return _not_found()
    hidden = await store.get_project_context_forgotten_block_reasons(
        [block.block_id for block in snapshot.blocks], **scope
    )
    return JSONResponse({
        "revision_id": str(snapshot.revision_id),
        "revision_number": snapshot.revision_number,
        "edit_summary": snapshot.edit_summary,
        "blocks": [_block(block, hidden.get(block.block_id)) for block in snapshot.blocks],
    })


def _plan(plan) -> dict:
    return {
        "revision_id": str(plan.target.revision_id),
        "revision_number": plan.target.revision_number,
        "current_revision_id": (
            str(plan.current_revision_id) if plan.current_revision_id else None
        ),
        "changes": plan.changes,
        "restored": [_block(block) for block in plan.restored],
        "removed": [_block(block) for block in plan.removed],
        "kept": plan.kept,
        "left_out": [
            {**_block(block, None if reason == "section_removed" else reason),
             "reason": reason}
            for block, reason in plan.left_out
        ],
    }


async def _restore(request, *, commit: bool):
    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    # Restoring needs the running project, so an archived one is refused
    # for the preview too, as its result could not be applied.
    if error := await _project_error(runtime, project_id, write=True):
        return error
    if (revision_id := _revision_id(request)) is None:
        return _not_found()
    body = None
    if commit:
        try:
            body = ContextRestore.model_validate(await _json(request))
        except ValidationError:
            return _error("invalid_restore", "Invalid Context restore request", 422)
    scope = {"user_name": runtime.sessions.user_name, "project_id": project_id}
    try:
        async with project_runtime(runtime, project_id) as project:
            processor = project.project_semantic_processor
            try:
                if not commit:
                    return JSONResponse(_plan(await processor.preview_context_restore(
                        **scope, revision_id=revision_id,
                    )))
                committed, plan = await processor.restore_context_revision(
                    **scope, revision_id=revision_id,
                    expected_revision_id=body.expected_revision_id,
                )
            except FileNotFoundError:
                return _not_found()
            except ContextRevisionConflictError:
                return _error(
                    "context_conflict",
                    "Context changed since the preview; preview the restore again",
                    409,
                )
            except ContextWindowActiveError:
                return _error(
                    "memory_update_running",
                    "Memory is being updated; try again when it finishes",
                    409,
                )
            except ContextProjectionConflictError:
                return _error(
                    "context_projection_conflict", "Context file has unimported changes", 409
                )
            if committed is not None:
                project.signal_semantic_work()
    except ValueError:
        # Archived or removed between the check and the lease; any other
        # ValueError is not about the project and goes to the error handler.
        if error := await _project_error(runtime, project_id, write=True):
            return error
        raise
    return JSONResponse({
        **_plan(plan),
        "committed_revision_id": str(committed.revision_id) if committed else None,
    })


async def preview_restore(request):
    return await _restore(request, commit=False)


async def restore(request):
    return await _restore(request, commit=True)


routes = [
    Route("/v1/projects/{project_id}/context/revisions", list_revisions, methods=["GET"]),
    Route("/v1/projects/{project_id}/context/revisions/{revision_id}", read_revision, methods=["GET"]),
    Route("/v1/projects/{project_id}/context/revisions/{revision_id}/restore", preview_restore, methods=["GET"]),
    Route("/v1/projects/{project_id}/context/revisions/{revision_id}/restore", restore, methods=["POST"]),
]
