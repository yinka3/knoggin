"""User-authored Context blocks through the versioned Context owner."""

from uuid import UUID

from pydantic import ValidationError
from starlette.responses import JSONResponse
from starlette.routing import Route

from contracts.context_notes import DiscardLocalEdits, NoteCreate, NoteDelete, NoteReplace
from core.knowledge.context.models import (
    ContextProjectionConflictError, ContextRevisionConflictError, ContextWindowActiveError,
)
from project_lease import project_runtime
from routes.project_settings import _error, _json, _project_error


async def _notes(runtime, project_id):
    store = runtime.resources.knowledge_store
    user = runtime.sessions.user_name
    revision = await store.get_current_project_context_revision(
        user_name=user, project_id=project_id
    )
    snapshot = await store.get_project_context_snapshot(
        str(revision.revision_id), user_name=user, project_id=project_id
    ) if revision else None
    return {
        "revision_id": str(revision.revision_id) if revision else None,
        "notes": [{
            "block_id": str(block.block_id),
            "section_key": block.section_key,
            "markdown": block.markdown,
        } for block in snapshot.blocks
            if block.assertion_kind == "human_asserted"] if snapshot else [],
    }


def _proposal(review) -> dict:
    plan = review.proposed_plan
    return {
        "review_id": review.review_id,
        "block_id": str(plan.block_id),
        "change": "remove" if plan.markdown is None else "replace",
        "section_key": plan.section_key,
        "markdown": plan.markdown,
        "current_markdown": review.expected_state.get("current_markdown"),
        "message_ids": [int(ref.identifier) for ref in review.evidence_refs
                        if ref.kind == "message"],
        "created_at": review.created_at.isoformat() if review.created_at else None,
    }


async def _view(runtime, project_id):
    """The notes, and open proposals to change one whose note is unchanged."""
    view = await _notes(runtime, project_id)
    current = {note["block_id"] for note in view["notes"]}
    proposals = await runtime.projects.maintenance_service.list_context_note_proposals(project_id)
    view["proposals"] = [
        _proposal(review) for review in proposals
        if str(review.proposed_plan.block_id) in current
    ]
    return view


async def list_notes(request):
    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    if error := await _project_error(runtime, project_id, write=False):
        return error
    return JSONResponse(await _view(runtime, project_id))


async def _open_proposal(runtime, project_id, review_id):
    review = await runtime.projects.maintenance_service.get_context_note_proposal(
        project_id, review_id
    )
    if review is None:
        return None, _error("proposal_not_found", "Note proposal not found", 404)
    if review.status != "open":
        return None, _error(
            "proposal_closed", "Note proposal was already resolved", 409,
            proposal_status=review.status,
        )
    return review, None


async def accept_proposal(request):
    """Apply a chat's proposed change to a user note as the user's own edit."""
    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    review_id = request.path_params["review_id"]
    if error := await _project_error(runtime, project_id, write=True):
        return error
    service = runtime.projects.maintenance_service
    async with project_runtime(runtime, project_id) as project:
        review, error = await _open_proposal(runtime, project_id, review_id)
        if error is not None:
            return error
        plan = review.proposed_plan
        notes = await _notes(runtime, project_id)
        if str(plan.block_id) not in {note["block_id"] for note in notes["notes"]}:
            # A note's block changes whenever its text does.
            await service.close_context_note_proposal(
                project_id, review_id, status="stale", reason="The note changed first",
            )
            return _error("note_changed", "The note changed since this was proposed", 409)
        try:
            await project.project_semantic_processor.change_user_note(
                user_name=runtime.sessions.user_name,
                project_id=project_id,
                expected_revision_id=(
                    UUID(notes["revision_id"]) if notes["revision_id"] else None
                ),
                operation="delete" if plan.markdown is None else "replace",
                block_id=plan.block_id,
                section_key=plan.section_key,
                markdown=plan.markdown,
            )
        except ContextRevisionConflictError:
            return _error("context_conflict", "Context has changed; try again", 409)
        except ContextWindowActiveError:
            return _error(
                "memory_update_running", "Memory is being updated; try again when it finishes", 409
            )
        except ContextProjectionConflictError:
            return _error("context_projection_conflict", "Context file has unimported changes", 409)
        await service.close_context_note_proposal(
            project_id, review_id, status="applied", reason="Accepted by the user",
        )
        project.signal_semantic_work()
    return JSONResponse(await _view(runtime, project_id))


async def decline_proposal(request):
    """Keep the note as it is."""
    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    review_id = request.path_params["review_id"]
    if error := await _project_error(runtime, project_id, write=True):
        return error
    _review, error = await _open_proposal(runtime, project_id, review_id)
    if error is not None:
        return error
    await runtime.projects.maintenance_service.close_context_note_proposal(
        project_id, review_id, status="dismissed", reason="Declined by the user",
    )
    return JSONResponse(await _view(runtime, project_id))


async def _change(request, *, operation, model):
    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    if error := await _project_error(runtime, project_id, write=True):
        return error
    try:
        body = model.model_validate(await _json(request))
    except ValidationError:
        return _error("invalid_user_note", "Invalid Context user note", 422)
    block_id = None
    if operation != "add":
        try:
            block_id = UUID(request.path_params["block_id"])
        except ValueError:
            return _error("note_not_found", "User note not found", 404)
    async with project_runtime(runtime, project_id) as project:
        try:
            await project.project_semantic_processor.change_user_note(
                user_name=runtime.sessions.user_name,
                project_id=project_id,
                expected_revision_id=body.expected_revision_id,
                operation=operation,
                block_id=block_id,
                section_key=getattr(body, "section_key", None),
                markdown=getattr(body, "markdown", None),
            )
        except ContextRevisionConflictError:
            return _error("context_conflict", "Context has changed", 409)
        except ContextWindowActiveError:
            return _error(
                "memory_update_running", "Memory is being updated; try again when it finishes", 409
            )
        except ContextProjectionConflictError:
            return _error("context_projection_conflict", "Context file has unimported changes", 409)
        except FileNotFoundError:
            return _error("note_not_found", "User note not found", 404)
        except ValueError:
            return _error("invalid_user_note", "Invalid Context user note", 422)
        project.signal_semantic_work()
    return JSONResponse(await _view(runtime, project_id),
                        status_code=201 if operation == "add" else 200)


async def create_note(request):
    return await _change(request, operation="add", model=NoteCreate)


async def replace_note(request):
    return await _change(request, operation="replace", model=NoteReplace)


async def delete_note(request):
    return await _change(request, operation="delete", model=NoteDelete)


async def read_local_file(request):
    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    # The file is read for review before a discard, which needs a running
    # (active) project, so archived projects get the same 409 as the writes.
    if error := await _project_error(runtime, project_id, write=True):
        return error
    try:
        async with project_runtime(runtime, project_id) as project:
            local = project.project_semantic_processor.read_context_file()
    except ValueError:
        # Archived or removed between the check and the lease.
        return await _project_error(runtime, project_id, write=True) or _error(
            "project_unavailable", "Project is unavailable", 409
        )
    if local is None:
        return JSONResponse({"content": None, "content_hash": None})
    content, content_hash = local
    return JSONResponse({"content": content, "content_hash": content_hash})


async def discard_local_edits(request):
    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    if error := await _project_error(runtime, project_id, write=True):
        return error
    try:
        body = DiscardLocalEdits.model_validate(await _json(request))
    except ValidationError:
        return _error("invalid_discard", "Invalid Context discard request", 422)
    async with project_runtime(runtime, project_id) as project:
        try:
            discarded = await project.project_semantic_processor.discard_context_edits(
                user_name=runtime.sessions.user_name,
                project_id=project_id,
                expected_file_hash=body.expected_file_hash,
            )
        except ContextProjectionConflictError:
            return _error("context_projection_conflict", "Context file changed since it was reviewed", 409)
        project.signal_semantic_work()
    return JSONResponse({"discarded_content": discarded})


routes = [
    Route("/v1/projects/{project_id}/context/local-file", read_local_file, methods=["GET"]),
    Route("/v1/projects/{project_id}/context/discard-local-edits", discard_local_edits, methods=["POST"]),
    Route("/v1/projects/{project_id}/context/user-notes", list_notes, methods=["GET"]),
    Route("/v1/projects/{project_id}/context/user-notes", create_note, methods=["POST"]),
    Route("/v1/projects/{project_id}/context/user-notes/{block_id}", replace_note, methods=["PUT"]),
    Route("/v1/projects/{project_id}/context/user-notes/{block_id}", delete_note, methods=["DELETE"]),
    Route("/v1/projects/{project_id}/context/note-proposals/{review_id}/accept", accept_proposal, methods=["POST"]),
    Route("/v1/projects/{project_id}/context/note-proposals/{review_id}/decline", decline_proposal, methods=["POST"]),
]
