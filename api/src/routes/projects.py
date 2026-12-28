"""Project metadata and lifecycle routes."""

from loguru import logger
from pydantic import ValidationError
from starlette.responses import JSONResponse
from starlette.routing import Route

from common.conf.domain_config import DomainConfig
from common.exceptions import WorkspaceConflictError
from contracts.projects import workspace_views
from core.project.project_files import workspace_name
from project_lease import project_documents

from routes.project_settings import _error, _json, _project_error


DEFAULT_DOMAIN = DomainConfig.from_mapping(
    {
        "version": 0,
        "topics": {"Identity": {}, "General": {}},
        "entity_types": {
            "Identity": {"topic": "Identity", "labels": ["person"]},
            "Concept": {"topic": "General", "labels": ["concept"]},
        },
    }
)


def _public(row):
    from contracts.projects import ProjectView

    return ProjectView.model_validate(row).model_dump(mode="json")


async def list_projects(request):
    rows = await request.app.state.runtime.projects.list_projects()
    return JSONResponse([_public(row) for row in rows])


async def list_forget_records(request):
    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    if error := await _project_error(runtime, project_id, write=False):
        return error
    rows = await runtime.resources.knowledge_store.list_forget_records(
        user_name=runtime.sessions.user_name, project_id=project_id,
    )
    return JSONResponse(rows)


async def forget(request):
    """Forget words, messages or Context blocks now, without asking a model."""
    from contracts.projects import ForgetRequest

    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    if error := await _project_error(runtime, project_id, write=True):
        return error
    try:
        body = ForgetRequest.model_validate(await _json(request))
    except ValidationError:
        return _error("invalid_forget", "Invalid forget request", 422)
    if not (body.values or body.message_ids or body.block_ids):
        return _error("invalid_forget", "Say what to forget", 422)
    try:
        outcome = await runtime.projects.maintenance_service.forget(
            project_id,
            values=tuple(body.values),
            message_ids=tuple(body.message_ids),
            block_ids=tuple(body.block_ids),
        )
    except LookupError:
        return _error("context_block_not_found", "Context block not found", 404)
    except ValueError:
        return _error("invalid_forget", "Invalid forget request", 422)
    if outcome is None:
        return JSONResponse({"forget_id": None, "message_ids": [], "block_ids": []})
    return JSONResponse({
        "forget_id": str(outcome.forget_id),
        "message_ids": list(outcome.message_ids),
        "block_ids": [str(block_id) for block_id in outcome.block_ids],
    })


async def get_project(request):
    row = await request.app.state.runtime.projects.get_project(
        request.path_params["project_id"]
    )
    if row is None or row["status"] == "deleted":
        return _error("project_not_found", "Project not found", 404)
    return JSONResponse(_public(row))


async def create_project(request):
    from contracts.projects import CreateProject

    try:
        body = CreateProject.model_validate(await _json(request))
    except ValidationError:
        return _error("invalid_project", "Invalid project", 422)
    try:
        row = await request.app.state.runtime.projects.create_project(
            name=body.name, description=body.description,
            domain_config=DEFAULT_DOMAIN, connections=body.connections,
            sandbox_profile=body.sandbox_profile,
        )
    except ValueError:
        return _error("invalid_project", "Invalid project", 422)
    return JSONResponse(_public(row), status_code=201)


async def update_project(request):
    from contracts.projects import UpdateProject

    project_id = request.path_params["project_id"]
    if error := await _editable(request, project_id):
        return error
    try:
        body = UpdateProject.model_validate(await _json(request))
    except ValidationError:
        return _error("invalid_project", "Invalid project", 422)
    if not body.model_fields_set:
        return _error("invalid_project", "Invalid project", 422)
    runtime = request.app.state.runtime
    try:
        changes = body.model_dump(exclude_unset=True)
        if "sandbox_profile" in changes and changes["sandbox_profile"] is None:
            del changes["sandbox_profile"]
            changes["clear_sandbox_profile"] = True
        if "description" in changes and changes["description"] is None:
            # The manager skips None, so an empty string is what clears it.
            changes["description"] = ""
        if "allowed_projects" in changes:
            await runtime.sessions.unload_idle_sessions(project_id)
        row = await runtime.projects.update_project(project_id, **changes)
    except WorkspaceConflictError:  # a ValueError, so it is caught first
        return _error("project_busy", "Project has active sessions", 409)
    except ValueError:
        return _error("invalid_project", "Invalid project", 422)
    if row is None:  # deleted meanwhile
        return _error("project_not_found", "Project not found", 404)
    return JSONResponse(_public(row))


async def _editable(request, project_id):
    row = await request.app.state.runtime.projects.get_project(project_id)
    if row is None or row["status"] == "deleted":
        return _error("project_not_found", "Project not found", 404)
    if row["status"] != "active":
        return _error("project_archived", "Archived project cannot be changed", 409)
    return None


async def archive_project(request):
    project_id = request.path_params["project_id"]
    if error := await _editable(request, project_id):
        return error
    runtime = request.app.state.runtime
    try:
        await runtime.sessions.unload_idle_sessions(project_id)
        row = await runtime.projects.archive_project(project_id)
    except WorkspaceConflictError:
        return _error("project_busy", "Project has active sessions", 409)
    if row is None:  # deleted meanwhile
        return _error("project_not_found", "Project not found", 404)
    return JSONResponse(_public(row))


async def reactivate_project(request):
    project_id = request.path_params["project_id"]
    project = await request.app.state.runtime.projects.get_project(project_id)
    if project is None or project["status"] == "deleted":
        return _error("project_not_found", "Project not found", 404)
    try:
        row = await request.app.state.runtime.projects.reactivate_project(project_id)
    except ValueError:  # deleted after the check above
        row = None
    if row is None:
        return _error("project_not_found", "Project not found", 404)
    return JSONResponse(_public(row))


async def delete_project(request):
    project_id = request.path_params["project_id"]
    # The owner also retries pending file cleanup for an already-deleted row.
    runtime = request.app.state.runtime
    try:
        await runtime.sessions.unload_idle_sessions(project_id)
        row = await runtime.projects.delete_project(project_id)
    except WorkspaceConflictError:
        return _error("project_busy", "Project has active sessions", 409)
    if row is None:
        return _error("project_not_found", "Project not found", 404)
    return JSONResponse(
        {"project_id": project_id, "deleted": True,
         "file_cleanup_status": row["file_cleanup_status"]}
    )


async def add_workspace(request):
    from contracts.projects import AddWorkspace

    project_id = request.path_params["project_id"]
    if error := await _editable(request, project_id):
        return error
    try:
        body = AddWorkspace.model_validate(await _json(request))
        name = workspace_name(body.name)
    except (ValidationError, ValueError):
        return _error("invalid_workspace", "Invalid workspace name", 422)
    projects = request.app.state.runtime.projects
    try:
        workspaces = await projects.add_workspace(project_id, name, read_only=body.read_only)
    except ValueError:
        return _error(
            "workspace_unavailable",
            "Workspace exists or the project has reached its workspace limit", 409,
        )
    leased = False
    try:
        async with project_documents(request.app.state.runtime, project_id) as service:
            leased = True
            await service.create_project_folder(name)
    except Exception as exc:
        # Any failure undoes the workspace, so it never outlives its folder;
        # a failed undo is logged instead of hiding the original error.
        try:
            await projects.remove_workspace(project_id, name)
        except Exception:
            logger.exception("Could not undo workspace {} in project {}", name, project_id)
        if isinstance(exc, ValueError) and not leased:
            # The project changed state before the lease, not a name clash.
            return _error("project_unavailable", "Project is unavailable", 409)
        if isinstance(exc, (OSError, ValueError, WorkspaceConflictError)):
            # A file already has that name; the folder is the workspace.
            return _error("invalid_workspace", "A project file already uses that name", 409)
        raise
    return JSONResponse({"workspaces": workspace_views(workspaces)}, status_code=201)


async def update_workspace(request):
    from contracts.projects import UpdateWorkspace

    project_id = request.path_params["project_id"]
    if error := await _editable(request, project_id):
        return error
    try:
        changes = UpdateWorkspace.model_validate(await _json(request)).model_dump(
            exclude_none=True
        )
    except ValidationError:
        return _error("invalid_workspace", "Invalid workspace settings", 422)
    workspaces = await request.app.state.runtime.projects.update_workspace(
        project_id, request.path_params["name"], changes
    )
    if workspaces is None:
        return _error("workspace_not_found", "Workspace not found", 404)
    return JSONResponse({"workspaces": workspace_views(workspaces)})


async def remove_workspace(request):
    project_id = request.path_params["project_id"]
    if error := await _editable(request, project_id):
        return error
    try:
        workspaces = await request.app.state.runtime.projects.remove_workspace(
            project_id, request.path_params["name"]
        )
    except WorkspaceConflictError:
        return _error("workspace_not_empty", "Workspace still has documents", 409)
    if workspaces is None:
        return _error("workspace_not_found", "Workspace not found", 404)
    return JSONResponse({"workspaces": workspace_views(workspaces)})


routes = [
    Route("/v1/projects/{project_id}/forget-records", list_forget_records, methods=["GET"]),
    Route("/v1/projects/{project_id}/forget", forget, methods=["POST"]),
    Route("/v1/projects", list_projects, methods=["GET"]),
    Route("/v1/projects", create_project, methods=["POST"]),
    Route("/v1/projects/{project_id}", get_project, methods=["GET"]),
    Route("/v1/projects/{project_id}", update_project, methods=["PATCH"]),
    Route("/v1/projects/{project_id}/archive", archive_project, methods=["POST"]),
    Route("/v1/projects/{project_id}/reactivate", reactivate_project, methods=["POST"]),
    Route("/v1/projects/{project_id}", delete_project, methods=["DELETE"]),
    Route("/v1/projects/{project_id}/workspaces", add_workspace, methods=["POST"]),
    Route(
        "/v1/projects/{project_id}/workspaces/{name}", remove_workspace,
        methods=["DELETE"],
    ),
    Route(
        "/v1/projects/{project_id}/workspaces/{name}", update_workspace,
        methods=["PATCH"],
    ),
]
