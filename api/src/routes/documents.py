"""Project document and saved-link routes."""

import asyncio
import base64
import json
from dataclasses import asdict
from datetime import datetime
from uuid import UUID

from loguru import logger
from pydantic import ValidationError
from starlette.responses import JSONResponse
from starlette.routing import Route

from common.document_limits import MAX_DOCUMENT_UPLOAD_BODY_BYTES
from common.exceptions import DocumentNotReadyError, SavedWebLinkAlreadyExistsError
from common.schema.document import FolderUploadEntry
from core.knowledge.documents.scanning import normalize_relative_path
from core.knowledge.web_page_cache import WebPageCache

from contracts.documents import (
    BatchDocument, BatchSources, FolderIntake, OcrPreflight, PromoteSource, SaveWebLink, StagedFolderCreate, UpdateWebLink,
    UploadDocument,
)
from core.project.project_files import workspace_of
from errors import handle_error
from folder_staging import IntakeConflict, IntakeNotFound, IntakeTooLarge
from project_lease import project_documents, project_runtime, readable_project_documents
from routes.project_settings import _error, _json, _project_error

DOCUMENT_FIELDS = {
    "document_id", "project_id", "original_name", "relative_path", "extension",
    "size_bytes", "content_hash", "extraction_mode", "extraction_strategy",
    "status", "current_snapshot_id", "chunk_count", "created_at", "updated_at",
    "indexed_at", "deleted_at", "next_index_retry_at", "index_attempt_count",
    "last_index_failure_kind", "unreadable_since",
}
CONTENT_FIELDS = DOCUMENT_FIELDS | {
    "document_name", "parse_snapshot_id", "chunk_index", "content", "start_line",
    "end_line", "total_lines", "truncated", "locator", "page_number", "total_pages",
}
LINK_FIELDS = {
    "link_id", "project_id", "url", "title", "summary", "created_at", "updated_at",
    "source_ref_id",
}
SEARCH_FIELDS = {
    "chunk_id", "document_id", "project_id", "original_name", "document_name",
    "relative_path", "extension", "content_hash", "snapshot_id", "chunk_index",
    "content", "language", "chunk_kind", "symbol_name", "page_number",
    "start_line", "end_line", "start_row", "end_row", "section_path",
    "start_paragraph", "end_paragraph", "locator", "score",
}


def _public(row, fields):
    return {
        key: value.isoformat() if isinstance(value, datetime) else str(value) if isinstance(value, UUID) else value
        for key, value in row.items() if key in fields
    }


def _document_limit(request) -> int:
    return request.app.state.runtime.config_manager.config.developer_settings.documents.max_document_upload_bytes


def _base64_limit(size: int) -> int:
    return 4 * ((size + 2) // 3)


async def _bounded_upload_json(request):
    """Bound encoded bytes before JSON decoding or base64 allocation."""
    ceiling = _base64_limit(_document_limit(request)) + 4 * 1024 * 1024
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > ceiling:
            return None, _error("payload_too_large", "Upload is too large", 413)
    try:
        return json.loads(body), None
    except (ValueError, UnicodeDecodeError):
        return None, None


async def _workspaces(request):
    project = await request.app.state.runtime.projects.get_project(
        request.path_params["project_id"]
    )
    return project["workspaces"] if project else []


def _in_workspace(item, workspaces):
    return {**item, "workspace": workspace_of(item["relative_path"], workspaces)}


def _bad_id(request, key, code, message):
    """A non-UUID id cannot exist, and would make PostgreSQL raise on the uuid column."""
    try:
        UUID(request.path_params[key])
    except ValueError:
        return _error(code, message, 404)
    return None


async def _project(request, *, write=True):
    return await _project_error(
        request.app.state.runtime, request.path_params["project_id"], write=write
    )


def _read_cursor(value):
    if value is None:
        return None
    if len(value) > 256:
        raise ValueError("Invalid cursor")
    try:
        timestamp, identifier = json.loads(base64.b64decode(value, altchars=b"-_", validate=True))
        created_at = datetime.fromisoformat(timestamp)
        if created_at.tzinfo is None:
            raise ValueError("Cursor timestamp needs a time zone")
        return created_at, UUID(identifier)
    except (TypeError, ValueError, UnicodeDecodeError):
        raise ValueError("Invalid cursor") from None


def _next_cursor(row, *, time_field, id_field):
    value = row[time_field]
    timestamp = value.isoformat() if isinstance(value, datetime) else value
    payload = json.dumps([timestamp, str(row[id_field])]).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii")


def _page(rows, *, limit, fields, time_field, id_field):
    items = rows[:limit]
    return {
        "items": [_public(row, fields) for row in items],
        "next_cursor": _next_cursor(items[-1], time_field=time_field, id_field=id_field)
        if len(rows) > limit else None,
    }


async def list_documents(request):
    if error := await _project(request, write=False):
        return error
    try:
        limit = int(request.query_params.get("limit", "100"))
        before = _read_cursor(request.query_params.get("cursor"))
    except ValueError:
        return _error("invalid_document_list", "Invalid document list options", 422)
    if not 1 <= limit <= 100:
        return _error("invalid_document_list", "Invalid document list options", 422)
    path_prefix = request.query_params.get("path_prefix")
    if path_prefix is not None and len(path_prefix) > 2048:
        return _error("invalid_document_list", "Invalid document list options", 422)
    async with readable_project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        try:
            rows = await service.list_documents(
                limit=limit + 1, path_prefix=path_prefix, before=before,
            )
        except ValueError:
            return _error("invalid_document_list", "Invalid document list options", 422)
    page = _page(
        rows, limit=limit, fields=DOCUMENT_FIELDS,
        time_field="created_at", id_field="document_id",
    )
    workspaces = await _workspaces(request)
    page["items"] = [_in_workspace(item, workspaces) for item in page["items"]]
    return JSONResponse(page)


async def search_documents(request):
    if error := await _project(request, write=False):
        return error
    query = request.query_params.get("query", "").strip()
    try:
        limit = int(request.query_params.get("limit", "10"))
        document_id = request.query_params.get("document_id")
        if document_id is not None:
            document_id = str(UUID(document_id))
    except ValueError:
        return _error("invalid_document_search", "Invalid document search", 422)
    if not query or len(query) > 500 or not 1 <= limit <= 50:
        return _error("invalid_document_search", "Invalid document search", 422)
    relative_path = request.query_params.get("relative_path")
    path_prefix = request.query_params.get("path_prefix")
    if any(value is not None and len(value) > 2048 for value in (relative_path, path_prefix)):
        return _error("invalid_document_search", "Invalid document search", 422)
    async with readable_project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        try:
            rows = await service.search(
                query, n_results=limit, document_filter=document_id,
                relative_path=relative_path, path_prefix=path_prefix,
            )
        except ValueError:
            return _error("invalid_document_search", "Invalid document search", 422)
    workspaces = await _workspaces(request)
    return JSONResponse({"items": [
        _in_workspace(_public(row, SEARCH_FIELDS), workspaces) for row in rows
    ]})


async def get_document(request):
    if error := await _project(request, write=False):
        return error
    if error := _bad_id(request, "document_id", "document_not_found", "Document not found"):
        return error
    async with readable_project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        try:
            row = await service.get_document_info(document_id=request.path_params["document_id"])
        except FileNotFoundError:
            return _error("document_not_found", "Document not found", 404)
    return JSONResponse(_in_workspace(_public(row, DOCUMENT_FIELDS), await _workspaces(request)))


async def read_document(request):
    if error := await _project(request, write=False):
        return error
    if error := _bad_id(request, "document_id", "document_not_found", "Document not found"):
        return error
    try:
        start = int(request.query_params.get("start_line", "1"))
        end_value = request.query_params.get("end_line")
        end = int(end_value) if end_value is not None else None
        page_value = request.query_params.get("page_number")
        page = int(page_value) if page_value is not None else None
    except ValueError:
        return _error("invalid_lines", "Invalid line range", 422)
    if start < 1 or (end is not None and end < start) or (page is not None and page < 1):
        return _error("invalid_lines", "Invalid line range", 422)
    async with readable_project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        try:
            row = await service.read_document(
                document_id=request.path_params["document_id"],
                page_number=page, start_line=start, end_line=end,
            )
        except FileNotFoundError:
            return _error("document_not_found", "Document not found", 404)
        except ValueError:
            return _error("invalid_read_range", "Invalid document page or line range", 422)
        except DocumentNotReadyError:
            return _error("document_not_ready", "Document text is not ready", 409)
    return JSONResponse(_public(row, CONTENT_FIELDS))


async def upload_document(request):
    if error := await _project(request):
        return error
    body, body_error = await _bounded_upload_json(request)
    if body_error is not None:
        return body_error
    limit = _document_limit(request)
    if isinstance(body, dict) and isinstance(body.get("content_base64"), str):
        if len(body["content_base64"]) > _base64_limit(limit):
            return _error("payload_too_large", "Document is too large", 413)
    try:
        upload = UploadDocument.model_validate(body)
        content = base64.b64decode(upload.content_base64, validate=True)
    except (ValidationError, ValueError):
        return _error("invalid_document", "Invalid document upload", 422)
    if len(content) > limit:
        return _error("payload_too_large", "Document is too large", 413)
    async with project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        try:
            row = await service.submit_document(
                content=content, original_name=upload.original_name,
                relative_path=upload.relative_path, extraction_mode=upload.extraction_mode,
                extraction_strategy=upload.extraction_strategy,
            )
        except ValueError:
            return _error("invalid_document", "Invalid document upload", 422)
    return JSONResponse(_public(row, DOCUMENT_FIELDS), status_code=201)


async def _into_workspace(request, payload):
    """Place an import's paths under its chosen workspace, or explain why not."""
    if payload.workspace is None:
        return payload
    if payload.workspace not in await _workspaces(request):
        return _error("workspace_not_found", "Workspace not found", 404)
    prefix = payload.workspace + "/"
    return payload.model_copy(update={
        "files": [item.model_copy(update={"relative_path": prefix + item.relative_path})
                  for item in payload.files],
        "force_include_paths": [prefix + path for path in payload.force_include_paths],
    })


# The one-shot JSON folder upload is capped like a single document upload;
# larger folders go through the staged intake (/folders/intakes).
_ONE_SHOT_FOLDER_TOO_LARGE = (
    "Folder upload is too large for one request; use the staged folder intake"
)


async def _folder_manifest(request):
    # A bounded JSON upload keeps folder intake comparable to existing document uploads.
    ceiling = min(_base64_limit(_document_limit(request)) + 64 * 1024,
                  MAX_DOCUMENT_UPLOAD_BODY_BYTES) + 2 * 1024 * 1024
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > ceiling:
            return _error("payload_too_large", _ONE_SHOT_FOLDER_TOO_LARGE, 413)
    try:
        payload = FolderIntake.model_validate(json.loads(body))
    except (ValidationError, ValueError, TypeError):
        return _error("invalid_folder", "Invalid folder manifest", 422)
    payload = await _into_workspace(request, payload)
    if isinstance(payload, JSONResponse):
        return payload
    try:
        files = []
        total_bytes = 0
        for item in payload.files:
            content = base64.b64decode(item.content_base64, validate=True)
            total_bytes += len(content)
            if total_bytes > _document_limit(request):
                return _error("payload_too_large", _ONE_SHOT_FOLDER_TOO_LARGE, 413)
            files.append(FolderUploadEntry(relative_path=item.relative_path, content=content))
    except (ValidationError, ValueError, TypeError):
        return _error("invalid_folder", "Invalid folder manifest", 422)
    return payload, files


def _folder_preview(preview):
    return {
        "folder_name": preview.folder_name,
        "settings": preview.settings.model_dump(mode="json"),
        "summary": asdict(preview.summary),
        "force_include_paths": preview.force_include_paths,
        "included": [asdict(entry) for entry in preview.included],
        "excluded": [asdict(entry) for entry in preview.excluded],
    }


async def _check_notice_chat(request, session_id):
    """None when the chat may receive the import notice, else the error."""

    if session_id is None:
        return None
    try:
        await request.app.state.runtime.sessions.document_notices.check_chat(
            project_id=request.path_params["project_id"], session_id=session_id,
        )
    except ValueError:
        return _error("session_not_found", "Session is not an open chat in this project", 422)
    return None


async def _notify_when_indexed(request, session_id, folder_name, document_ids):
    # The documents are admitted either way; a lost notice must not fail the upload.
    try:
        await request.app.state.runtime.sessions.document_notices.watch(
            project_id=request.path_params["project_id"], session_id=session_id,
            label=folder_name, document_ids=document_ids,
        )
    except Exception:
        logger.exception("Folder import notice was not started")


async def folder_intake(request):
    if error := await _project(request):
        return error
    manifest = await _folder_manifest(request)
    if isinstance(manifest, JSONResponse):
        return manifest
    payload, files = manifest
    async with project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        try:
            preview = await service.preview_folder(
                folder_name=payload.folder_name, entries=files,
                force_include_paths=payload.force_include_paths,
            )
        except ValueError:
            return _error("invalid_folder", "Invalid folder manifest", 422)
        result = _folder_preview(preview)
        if request.url.path.endswith("/preview"):
            return JSONResponse(result)
        if error := await _check_notice_chat(request, payload.session_id):
            return error

        content_by_path = {
            normalize_relative_path(entry.relative_path, entry.relative_path): entry.content
            for entry in files
        }
        accepted = []
        failed = []
        for entry in preview.included:
            try:
                row = await service.submit_document(
                    content=content_by_path[entry.relative_path],
                    original_name=entry.original_name,
                    relative_path=entry.relative_path,
                )
                accepted.append(_public(row, DOCUMENT_FIELDS))
            except Exception as exc:
                public_error = await handle_error(request, exc)
                failed.append({
                    "relative_path": entry.relative_path,
                    "error": json.loads(public_error.body)["error"],
                })
        result.update({"accepted": accepted, "failed": failed})
    if payload.session_id and accepted:
        await _notify_when_indexed(
            request, payload.session_id, payload.folder_name,
            [row["document_id"] for row in accepted],
        )
    return JSONResponse(result)


def _staged_public(intake):
    for item in intake["files"]:
        if item["result"] is not None:
            item["result"] = _public(item["result"], DOCUMENT_FIELDS)
    return intake


async def _staged_error(request, operation):
    project_id = request.path_params["project_id"]
    intake_id = request.path_params.get("intake_id")
    try:
        return await operation(request.app.state.folder_staging, project_id, intake_id)
    except IntakeNotFound:
        # Only the staging's own lookups; a KeyError from a bug stays a 500.
        return _error("intake_not_found", "Folder intake not found", 404)
    except IntakeConflict:
        return _error("intake_conflict", "Folder intake state changed", 409)
    except IntakeTooLarge:
        return _error("payload_too_large", "Folder upload is too large", 413)
    except ValueError:
        return _error("invalid_folder", "Invalid folder intake", 422)


async def create_staged_folder(request):
    if error := await _project(request):
        return error
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > 3 * 1024 * 1024:
            return _error("payload_too_large", "Folder manifest is too large", 413)
    try:
        payload = StagedFolderCreate.model_validate(json.loads(body))
    except (ValidationError, ValueError, TypeError):
        return _error("invalid_folder", "Invalid folder manifest", 422)
    payload = await _into_workspace(request, payload)
    if isinstance(payload, JSONResponse):
        return payload
    if error := await _check_notice_chat(request, payload.session_id):
        return error
    result = await _staged_error(
        request, lambda staging, project_id, _intake_id: staging.create(project_id, payload)
    )
    return result if isinstance(result, JSONResponse) else JSONResponse(result, status_code=201)


async def get_staged_folder(request):
    if error := await _project(request, write=False):
        return error
    result = await _staged_error(
        request, lambda staging, project_id, intake_id: staging.get(project_id, intake_id)
    )
    return result if isinstance(result, JSONResponse) else JSONResponse(_staged_public(result))


async def delete_staged_folder(request):
    if error := await _project(request, write=False):
        return error
    result = await _staged_error(
        request, lambda staging, project_id, intake_id: staging.delete(project_id, intake_id)
    )
    return result if isinstance(result, JSONResponse) else JSONResponse({"deleted": True})


async def upload_staged_file(request):
    if error := await _project(request):
        return error
    result = await _staged_error(
        request,
        lambda staging, project_id, intake_id: staging.upload(
            project_id, intake_id, request.path_params["file_id"], request.stream()
        ),
    )
    return result if isinstance(result, JSONResponse) else JSONResponse(result)


async def preview_staged_folder(request):
    if error := await _project(request):
        return error
    async with project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        result = await _staged_error(
            request,
            lambda staging, project_id, intake_id: staging.preview(project_id, intake_id, service),
        )
    return result if isinstance(result, JSONResponse) else JSONResponse(_folder_preview(result))


async def commit_staged_folder(request):
    if error := await _project(request):
        return error
    raw = bytearray()
    async for chunk in request.stream():
        raw.extend(chunk)
        if len(raw) > 1024:
            return _error("payload_too_large", "Commit request is too large", 413)
    try:
        body = json.loads(raw or b"{}")
        if not isinstance(body, dict) or set(body) - {"retry_failed"} or not isinstance(body.get("retry_failed", False), bool):
            raise ValueError
    except (ValueError, TypeError):
        return _error("invalid_folder", "Invalid commit request", 422)
    async with project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        result = await _staged_error(
            request,
            lambda staging, project_id, intake_id: staging.commit(
                project_id, intake_id, service, retry_failed=body.get("retry_failed", False)
            ),
        )
    if isinstance(result, JSONResponse):
        return result
    batch = await request.app.state.folder_staging.take_finished_batch(
        request.path_params["project_id"], request.path_params["intake_id"]
    )
    if batch is not None:
        await _notify_when_indexed(request, *batch)
    return JSONResponse(_staged_public(result))


async def inspect_ocr(request):
    body, body_error = await _bounded_upload_json(request)
    if body_error is not None:
        return body_error
    limit = _document_limit(request)
    if isinstance(body, dict) and isinstance(body.get("content_base64"), str):
        if len(body["content_base64"]) > _base64_limit(limit):
            return _error("payload_too_large", "Document is too large", 413)
    try:
        preflight = OcrPreflight.model_validate(body)
        if not preflight.original_name.lower().endswith(".pdf"):
            raise ValueError("PDF required")
        content = base64.b64decode(preflight.content_base64, validate=True)
    except (ValidationError, ValueError):
        return _error("invalid_document", "Invalid PDF preflight request", 422)
    if len(content) > limit:
        return _error("payload_too_large", "Document is too large", 413)
    from core.knowledge.documents.extraction import inspect_pdf_ocr_need

    result = await asyncio.to_thread(inspect_pdf_ocr_need, content)
    return JSONResponse(result.__dict__)


async def admit_batch(request):
    if error := await _project(request):
        return error
    payload, body_error = await _bounded_upload_json(request)
    if body_error is not None:
        return body_error
    if isinstance(payload, dict) and isinstance(payload.get("items"), list):
        maximum = request.app.state.runtime.config_manager.config.developer_settings.documents.max_source_batch_items
        if len(payload["items"]) > maximum:
            return _error("batch_too_large", "Batch has too many sources", 413)
        encoded_bytes = sum(
            len(item.get("content_base64", ""))
            for item in payload["items"]
            if isinstance(item, dict) and isinstance(item.get("content_base64"), str)
        )
        if encoded_bytes > _base64_limit(_document_limit(request)):
            return _error("payload_too_large", "Batch is too large", 413)
    try:
        batch = BatchSources.model_validate(payload)
    except ValidationError:
        return _error("invalid_batch", "Invalid source batch", 422)
    decoded = {}
    failures = set()
    total_bytes = 0
    for index, item in enumerate(batch.items):
        if isinstance(item, BatchDocument):
            try:
                content = base64.b64decode(item.content_base64, validate=True)
            except ValueError:
                failures.add(index)
                continue
            total_bytes += len(content)
            if total_bytes > _document_limit(request):
                return _error("payload_too_large", "Batch is too large", 413)
            decoded[index] = content
    results = []
    async with project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        for index, item in enumerate(batch.items):
            try:
                if index in failures:
                    raise ValueError("Invalid document")
                if isinstance(item, BatchDocument):
                    row = await service.submit_document(
                        content=decoded[index], original_name=item.original_name,
                        relative_path=item.relative_path,
                        extraction_mode=item.extraction_mode,
                        extraction_strategy=item.extraction_strategy,
                    )
                    results.append({"index": index, "status": "accepted_document",
                                    "document": _public(row, DOCUMENT_FIELDS)})
                else:
                    row = await service.save_web_link(
                        url=item.url, title=item.title, summary=item.summary,
                    )
                    results.append({"index": index, "status": "accepted_web_link",
                                    "link": _public(row, LINK_FIELDS)})
            except Exception as exc:
                public_error = await handle_error(request, exc)
                results.append({"index": index, "status": "failed",
                                "error": json.loads(public_error.body)["error"]})
    return JSONResponse({"results": results})


async def reindex_document(request):
    if error := await _project(request):
        return error
    if error := _bad_id(request, "document_id", "document_not_found", "Document not found"):
        return error
    async with project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        try:
            row = await service.reindex_document(document_id=request.path_params["document_id"])
        except FileNotFoundError:
            return _error("document_not_found", "Document not found", 404)
    return JSONResponse(_public(row, DOCUMENT_FIELDS))


async def delete_document(request):
    if error := await _project(request):
        return error
    if error := _bad_id(request, "document_id", "document_not_found", "Document not found"):
        return error
    async with project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        try:
            row = await service.delete_document(document_id=request.path_params["document_id"])
        except FileNotFoundError:
            return _error("document_not_found", "Document not found", 404)
    return JSONResponse(_public(row, {"document_id", "deleted"}))


async def list_links(request):
    if error := await _project(request, write=False):
        return error
    try:
        limit = int(request.query_params.get("limit", "50"))
        before = _read_cursor(request.query_params.get("cursor"))
    except ValueError:
        return _error("invalid_link_list", "Invalid link list options", 422)
    if not 1 <= limit <= 100:
        return _error("invalid_link_list", "Invalid link list options", 422)
    async with readable_project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        rows = await service.list_saved_web_links(limit=limit + 1, before=before)
    return JSONResponse(_page(
        rows, limit=limit, fields=LINK_FIELDS,
        time_field="updated_at", id_field="link_id",
    ))


async def save_link(request):
    if error := await _project(request):
        return error
    try:
        body = SaveWebLink.model_validate(await _json(request))
    except ValidationError:
        return _error("invalid_link", "Invalid web link", 422)
    async with project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        try:
            row = await service.save_web_link(**body.model_dump())
        except SavedWebLinkAlreadyExistsError:
            return _error("link_exists", "Web link already saved", 409)
        except (ValidationError, ValueError):
            return _error("invalid_link", "Invalid web link", 422)
    return JSONResponse(_public(row, LINK_FIELDS), status_code=201)


async def update_link(request):
    if error := await _project(request):
        return error
    try:
        body = UpdateWebLink.model_validate(await _json(request))
    except ValidationError:
        return _error("invalid_link", "Invalid web link", 422)
    if not body.model_fields_set:
        return _error("invalid_link", "Invalid web link", 422)
    if error := _bad_id(request, "link_id", "link_not_found", "Web link not found"):
        return error
    async with project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        try:
            row = await service.update_saved_web_link(
                link_id=request.path_params["link_id"], **body.model_dump(exclude_unset=True)
            )
        except FileNotFoundError:
            return _error("link_not_found", "Web link not found", 404)
        except ValueError:
            return _error("invalid_link", "Invalid web link", 422)
    return JSONResponse(_public(row, LINK_FIELDS))


async def delete_link(request):
    if error := await _project(request):
        return error
    if error := _bad_id(request, "link_id", "link_not_found", "Web link not found"):
        return error
    async with project_documents(request.app.state.runtime, request.path_params["project_id"]) as service:
        try:
            row = await service.delete_saved_web_link(link_id=request.path_params["link_id"])
        except FileNotFoundError:
            return _error("link_not_found", "Web link not found", 404)
    return JSONResponse(_public(row, {"link_id", "deleted"}))


async def clear_web_cache(request):
    """Forget the web pages this project's agent read and kept for re-reading."""
    if error := await _project(request):
        return error
    runtime = request.app.state.runtime
    cache = WebPageCache(
        runtime.resources.postgres,
        user_name=runtime.sessions.user_name,
        project_id=request.path_params["project_id"],
    )
    return JSONResponse({"deleted": await cache.clear()})


async def promote_source(request):
    if error := await _project(request):
        return error
    try:
        body = PromoteSource.model_validate(await _json(request))
    except ValidationError:
        return _error("invalid_source", "Invalid source", 422)
    runtime = request.app.state.runtime
    project_id = request.path_params["project_id"]
    async with project_runtime(runtime, project_id) as project:
        source = await runtime.resources.knowledge_store.get_source_reference(
            body.source_ref_id, user_name=runtime.sessions.user_name,
            project_id=project_id, session_id=body.session_id,
        )
        if source is None:
            return _error("source_not_found", "Source not found", 404)
        try:
            row = await project.document_service.promote_source(
                source, title=body.title, summary=body.summary,
            )
        except SavedWebLinkAlreadyExistsError:
            return _error("link_exists", "Web link already saved", 409)
        except (ValidationError, ValueError):
            return _error("invalid_source", "Invalid source", 422)
    return JSONResponse(_public(row, LINK_FIELDS), status_code=201)


routes = [
    Route("/v1/documents/ocr-preflight", inspect_ocr, methods=["POST"]),
    Route("/v1/projects/{project_id}/sources/batch", admit_batch, methods=["POST"]),
    Route("/v1/projects/{project_id}/folders/preview", folder_intake, methods=["POST"]),
    Route("/v1/projects/{project_id}/folders/intake", folder_intake, methods=["POST"]),
    Route("/v1/projects/{project_id}/folders/intakes", create_staged_folder, methods=["POST"]),
    Route("/v1/projects/{project_id}/folders/intakes/{intake_id}", get_staged_folder, methods=["GET"]),
    Route("/v1/projects/{project_id}/folders/intakes/{intake_id}", delete_staged_folder, methods=["DELETE"]),
    Route("/v1/projects/{project_id}/folders/intakes/{intake_id}/files/{file_id}", upload_staged_file, methods=["PUT"]),
    Route("/v1/projects/{project_id}/folders/intakes/{intake_id}/preview", preview_staged_folder, methods=["POST"]),
    Route("/v1/projects/{project_id}/folders/intakes/{intake_id}/commit", commit_staged_folder, methods=["POST"]),
    Route("/v1/projects/{project_id}/documents", list_documents, methods=["GET"]),
    Route("/v1/projects/{project_id}/documents", upload_document, methods=["POST"]),
    Route("/v1/projects/{project_id}/documents/search", search_documents, methods=["GET"]),
    Route("/v1/projects/{project_id}/documents/{document_id}", get_document, methods=["GET"]),
    Route("/v1/projects/{project_id}/documents/{document_id}", delete_document, methods=["DELETE"]),
    Route("/v1/projects/{project_id}/documents/{document_id}/content", read_document, methods=["GET"]),
    Route("/v1/projects/{project_id}/documents/{document_id}/reindex", reindex_document, methods=["POST"]),
    Route("/v1/projects/{project_id}/links", list_links, methods=["GET"]),
    Route("/v1/projects/{project_id}/links", save_link, methods=["POST"]),
    Route("/v1/projects/{project_id}/links/{link_id}", update_link, methods=["PATCH"]),
    Route("/v1/projects/{project_id}/links/{link_id}", delete_link, methods=["DELETE"]),
    Route("/v1/projects/{project_id}/sources/promote", promote_source, methods=["POST"]),
    Route("/v1/projects/{project_id}/web-cache", clear_web_cache, methods=["DELETE"]),
]
