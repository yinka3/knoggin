"""Export a project's sources as a zip, and import one as a new project.

An export holds what the user made: chats with their times, the project's
files, Context user notes, saved links, the domain and project settings.
Importing creates a new project and feeds the chats through chat import, so
its memory (Episodes, Context, the graph) is built again by the normal
pipeline, at about what building it cost the first time.
"""

import asyncio
import os
import re
import tempfile
import zipfile
from datetime import datetime
from uuid import UUID

from loguru import logger
from pydantic import ValidationError
from starlette.background import BackgroundTask
from starlette.responses import FileResponse, JSONResponse
from starlette.routing import Route

from common.exceptions import SavedWebLinkAlreadyExistsError
from contracts.project_settings import FolderScanSettingsRequest, RunSettingsRequest
from contracts.projects import workspace_views
from contracts.sessions import SessionPreferences
from core.project import project_bundle as bundles
from core.project.project_files import PROJECT_FILE_PATH
from project_lease import project_runtime, readable_project_documents
from routes.context_notes import _notes
from routes.project_settings import _error, _project_error
from routes.projects import _public


def _limits(runtime) -> tuple[int, int]:
    documents = runtime.config_manager.config.developer_settings.documents
    return documents.max_reconciled_files, documents.max_staged_folder_bytes


def _download_name(name: str) -> str:
    stem = re.sub(r"[^A-Za-z0-9._-]+", "-", name).strip("-.")[:80]
    return f"{stem or 'project'}.knoggin.zip"


async def _saved_links(runtime, project_id: str) -> list[dict]:
    links: list[dict] = []
    before = None
    async with readable_project_documents(runtime, project_id) as service:
        while True:
            rows = await service.list_saved_web_links(limit=1000, before=before)
            links.extend(
                {"url": row["url"], "title": row["title"], "summary": row["summary"]}
                for row in rows
            )
            if len(rows) < 1000:
                return links
            last = rows[-1]
            before = (datetime.fromisoformat(last["updated_at"]), UUID(last["link_id"]))


async def export_project(request):
    """The project's sources as a zip another install can import."""
    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    if error := await _project_error(runtime, project_id, write=False):
        return error
    projects = runtime.projects
    row = await projects.get_project(project_id)
    try:
        domain = await projects.get_domain_config(project_id)
        scan_settings = await projects.get_document_scan_settings(project_id)
        depth = await projects.get_default_run_depth(project_id)
        links = await _saved_links(runtime, project_id)
    except ValueError:  # deleted meanwhile
        return await _project_error(runtime, project_id, write=False) or _error(
            "project_unavailable", "Project is unavailable", 409
        )
    bundle = bundles.ProjectBundle(
        project={
            "name": row["name"],
            "description": row.get("description"),
            "domain": domain.to_dict(),
            "workspaces": workspace_views(row.get("workspaces")),
            "connections": list(row.get("connections") or []),
            "sandbox_profile": row.get("sandbox_profile"),
            "default_run_depth": depth,
            "scan_settings": scan_settings.model_dump(mode="json"),
        },
        sessions=await bundles.read_session_turns(
            runtime.resources.postgres,
            user_name=runtime.sessions.user_name, project_id=project_id,
        ),
        context_notes=[
            {"section_key": note["section_key"], "markdown": note["markdown"]}
            for note in (await _notes(runtime, project_id))["notes"]
        ],
        links=links,
    )
    max_files, max_bytes = _limits(runtime)
    handle = tempfile.NamedTemporaryFile(prefix="knoggin-export-", suffix=".zip", delete=False)
    try:
        with handle:
            await asyncio.to_thread(
                bundles.write_bundle, handle, bundle, projects.project_filesystem(project_id),
                max_files=max_files, max_bytes=max_bytes,
            )
    except bundles.BundleError as exc:
        os.unlink(handle.name)
        return _error("export_too_large", str(exc), 413)
    except BaseException:
        os.unlink(handle.name)
        raise
    return FileResponse(
        handle.name, media_type="application/zip",
        filename=_download_name(row["name"]),
        background=BackgroundTask(os.unlink, handle.name),
    )


async def _receive(request, limit: int):
    """Stream the request body to a temporary file of at most ``limit`` bytes."""
    handle = tempfile.NamedTemporaryFile(prefix="knoggin-import-", suffix=".zip", delete=False)
    size = 0
    try:
        with handle:
            async for chunk in request.stream():
                size += len(chunk)
                if size > limit:
                    os.unlink(handle.name)
                    return None, _error("payload_too_large", "The export is too large", 413)
                handle.write(chunk)
    except BaseException:
        os.unlink(handle.name)
        raise
    return handle.name, None


def _project_settings(project: dict) -> dict:
    """The bundle's project fields, checked before anything is created."""
    try:
        workspaces = [
            (str(item["name"]), bool(item.get("read_only", False)))
            for item in project.get("workspaces") or []
        ]
        settings = {
            "name": str(project["name"]).strip()[:200],
            "description": project.get("description"),
            "domain": {**project["domain"], "version": 0},
            "workspaces": workspaces,
            "connections": list(project.get("connections") or []),
            "sandbox_profile": project.get("sandbox_profile"),
            "default_run_depth": RunSettingsRequest.model_validate(
                {"default_depth": project.get("default_run_depth")}
            ).default_depth,
            "scan_settings": (
                FolderScanSettingsRequest.model_validate(project["scan_settings"])
                if project.get("scan_settings") is not None else None
            ),
        }
    except (KeyError, TypeError, ValueError) as exc:  # ValidationError is a ValueError
        raise bundles.BundleError("The export's project settings are malformed") from exc
    if settings["description"] is not None and not isinstance(settings["description"], str):
        raise bundles.BundleError("The export's project settings are malformed")
    return settings


def _session_preferences(session: dict) -> dict:
    """A chat's model and tools, or this install's defaults where they are not valid here."""
    try:
        preferences = SessionPreferences.model_validate(
            {"model": session["model"], "enabled_tools": session["enabled_tools"]}
        )
    except ValidationError:
        return {"model": None, "enabled_tools": None}
    return {"model": preferences.model, "enabled_tools": preferences.enabled_tools}


def _copy_files(archive: zipfile.ZipFile, files, filesystem) -> None:
    for item in files:
        content = bundles.read_file(archive, item)
        filesystem.write_bytes(
            item.path, content,
            overwrite=item.path.casefold() == PROJECT_FILE_PATH.casefold(),
            _allow_empty=True,
        )


async def _fill(runtime, project_id: str, bundle, archive, settings) -> dict:
    projects = runtime.projects
    filesystem = projects.project_filesystem(project_id)
    for name, read_only in settings["workspaces"]:
        await projects.add_workspace(project_id, name, read_only=read_only)
        await asyncio.to_thread(filesystem.create_folder, name)
    await asyncio.to_thread(_copy_files, archive, bundle.files, filesystem)
    if settings["scan_settings"] is not None:
        await projects.save_document_scan_settings(project_id, settings["scan_settings"])
    if settings["default_run_depth"] is not None:
        await projects.save_default_run_depth(project_id, settings["default_run_depth"])
    links = 0
    async with project_runtime(runtime, project_id) as project:
        if bundle.context_notes:
            await project.project_semantic_processor.add_user_notes(
                user_name=runtime.sessions.user_name, project_id=project_id,
                notes=[(note["section_key"], note["markdown"]) for note in bundle.context_notes],
            )
        # Exports list links newest first; saving oldest first keeps that order.
        for link in reversed(bundle.links):
            try:
                await project.document_service.save_web_link(**link)
                links += 1
            except SavedWebLinkAlreadyExistsError:
                pass
    chunk = runtime.config_manager.config.developer_settings.ingestion.max_import_exchanges
    sessions = turns = 0
    for exported in bundle.sessions:
        if not exported["turns"]:
            continue
        session = await runtime.sessions.create_session(
            project_id=project_id, **_session_preferences(exported)
        )
        for start in range(0, len(exported["turns"]), chunk):
            await session.import_exchanges(exported["turns"][start:start + chunk])
        sessions += 1
        turns += len(exported["turns"])
    await runtime.sessions.unload_idle_sessions(project_id)
    return {
        "sessions": sessions, "turns": turns,
        "context_notes": len(bundle.context_notes),
        "links": links, "files": len(bundle.files),
    }


async def _discard(runtime, project_id: str) -> None:
    try:
        await runtime.sessions.unload_idle_sessions(project_id)
        await runtime.projects.delete_project(project_id)
    except Exception:
        logger.exception("Could not remove partly imported project {}", project_id)


async def import_project(request):
    """Create a new project from an export; its memory is built again from its chats."""
    runtime = request.app.state.runtime
    max_files, max_bytes = _limits(runtime)
    path, error = await _receive(request, max_bytes + bundles.MAX_MANIFEST_BYTES)
    if error is not None:
        return error
    try:
        try:
            archive = zipfile.ZipFile(path)
        except (zipfile.BadZipFile, OSError):
            return _error("invalid_export", "The file is not a Knoggin project export", 422)
        with archive:
            try:
                bundle = bundles.open_bundle(archive, max_files=max_files, max_bytes=max_bytes)
                settings = _project_settings(bundle.project)
            except bundles.BundleError as exc:
                return _error("invalid_export", str(exc), 422)
            try:
                row = await runtime.projects.create_project(
                    name=settings["name"], description=settings["description"],
                    domain_config=settings["domain"], connections=settings["connections"],
                    sandbox_profile=settings["sandbox_profile"],
                )
            except ValueError:
                return _error(
                    "invalid_export", "The export's project settings are not valid here", 422,
                )
            project_id = row["id"]
            try:
                imported = await _fill(runtime, project_id, bundle, archive, settings)
            except BaseException as exc:
                await _discard(runtime, project_id)
                if isinstance(exc, bundles.BundleError):
                    return _error("invalid_export", str(exc), 422)
                if isinstance(exc, ValueError):  # content this install refuses
                    return _error(
                        "invalid_export", "The export's contents are not valid here", 422,
                    )
                raise
    finally:
        os.unlink(path)
    row = await runtime.projects.get_project(project_id)
    return JSONResponse({"project": _public(row), "imported": imported}, status_code=201)


routes = [
    Route("/v1/projects/import", import_project, methods=["POST"]),
    Route("/v1/projects/{project_id}/export", export_project, methods=["GET"]),
]
