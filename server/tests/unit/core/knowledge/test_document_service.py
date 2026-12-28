import asyncio
import hashlib
import json
import math
import os
import threading
import tracemalloc
from contextlib import asynccontextmanager
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID

import pytest

from common.exceptions import DependencyError, ToolExecutionError
from common.schema.document import (
    DocumentSelection,
    FolderScanSettings,
    FolderUploadEntry,
)
from common.utils.time_utils import frozen_time
from core.health.service import RuntimeHealthService
from core.knowledge.documents import (
    DocumentIndexPolicy,
    DocumentService,
    ProjectFilesystemFactory,
)
from core.knowledge.documents import (
    extraction as extraction_module,
)
from core.knowledge.documents import (
    splitting as splitting_module,
)
from core.knowledge.documents.constants import document_extension
from core.knowledge.documents.filesystem import (
    ProjectFilesystem,
    ProjectFilesystemConflictError,
)
from core.knowledge.documents.scanning import normalize_relative_path
from core.project.project_files import CONTEXT_FILE_PATH
from infrastructure.background_work import BackgroundWorkRejected

if os.name == "nt":
    from core.knowledge.documents.io import (
        windows_handle_io as windows_handle_io_module,
    )


@pytest.fixture(autouse=True)
def keep_service_unit_docling_fakes_in_process(monkeypatch):
    """Service tests fake parsers in-process; subprocess behavior has its own tests."""

    from core.knowledge.documents import indexer as indexer_module

    async def extract_in_process(
        content,
        extension,
        extraction_mode="standard",
        extraction_strategy="auto",
    ):
        return extraction_module.extract_and_split_document(
            content,
            extension,
            extraction_mode,
        )

    monkeypatch.setattr(
        indexer_module,
        "extract_and_split_docling_document",
        extract_in_process,
    )


def pause_project_replace(monkeypatch, root, entered, release, *, once):
    if os.name == "nt":
        real_rename = windows_handle_io_module._rename

        def pause(handle, parent, name, *, replace):
            if name == "notes.md" and (not once or not entered.is_set()):
                entered.set()
                assert release.wait(10)
            return real_rename(handle, parent, name, replace=replace)

        monkeypatch.setattr(windows_handle_io_module, "_rename", pause)
        return

    real_replace = os.replace

    def pause(source, destination, *args, **kwargs):
        parent_fd = kwargs.get("dst_dir_fd")
        relative_project_file = (
            destination == "notes.md"
            and parent_fd is not None
            and (os.fstat(parent_fd).st_dev, os.fstat(parent_fd).st_ino)
            == (root.stat().st_dev, root.stat().st_ino)
        )
        if (
            (destination == root / "notes.md" or relative_project_file)
            and (not once or not entered.is_set())
        ):
            entered.set()
            assert release.wait(10)
        return real_replace(source, destination, *args, **kwargs)

    monkeypatch.setattr(os, "replace", pause)


async def run_inline(function, *args, **kwargs):
    return function(*args, **kwargs)


def docling_snapshot(
    text: str,
    *,
    pages: tuple[str, ...] = (),
    structure: dict | None = None,
):
    """Build a deterministic captured parse for document-pipeline tests."""

    return extraction_module.DocumentParseSnapshot(
        text=text,
        structure=structure or {"kind": "docling-test"},
        parser_name="docling",
        parser_version="test",
        parser_fingerprint="a" * 64,
        pages=tuple(
            extraction_module.DocumentSnapshotPage(
                page_number=page_number,
                text=page_text,
                regions=(
                    extraction_module.LayoutRegion(
                        page_number=page_number,
                        element_type="page",
                        extraction_method="native_text",
                    ),
                ),
            )
            for page_number, page_text in enumerate(pages, start=1)
        ),
    )


class MemoryPostgres:
    def __init__(self):
        self.rows = []
        self.scan_settings = {}
        self.chunks = []
        self.parse_snapshots = {}  # snapshot_id -> immutable parse payload
        self.calls = []
        self.write_error = None
        self.transaction_error_at_chunk = None
        self.transaction_commit_error = None
        self.transaction_count = 0
        self.delete_error = None
        self.search_results = []

    @asynccontextmanager
    async def transaction(self):
        self.transaction_count += 1
        async with MemoryTransaction(self):
            async with MemoryCursor(self) as cursor:
                yield cursor

    @staticmethod
    def _visible(row, project_id):
        return row["project_id"] == project_id

    @staticmethod
    def _read_visible(row, readable_project_ids):
        return row["project_id"] in readable_project_ids

    async def execute(self, query, params=None):
        self.calls.append(("execute", query, params))
        if self.write_error:
            raise self.write_error
        if "project_document_scan_settings" in query:
            if "DELETE FROM" in query:
                self.scan_settings.pop(params[0], None)
                return 1
            project_id, settings, created_at, updated_at = params
            existing = self.scan_settings.get(project_id)
            self.scan_settings[project_id] = {
                "project_id": project_id,
                "settings": json.loads(settings),
                "created_at": (existing["created_at"] if existing else created_at),
                "updated_at": updated_at,
            }
            return 1
        return 1

    async def fetch_all(self, query, params=None):
        self.calls.append(("fetch_all", query, params))
        if "pd.relative_path = ANY(%s)" in query:
            project_id, relative_paths = params
            return [
                deepcopy(row)
                for row in sorted(
                    self.rows,
                    key=lambda row: (row["relative_path"], row["document_id"]),
                )
                if row["project_id"] == project_id
                and row["relative_path"] in relative_paths
                and row["status"] != "deleted"
            ]
        if (
            "FROM public.project_documents AS pd" in query
            and "ORDER BY pd.relative_path ASC" in query
        ):
            project_id, limit = params
            return [
                deepcopy(row)
                for row in sorted(
                    self.rows,
                    key=lambda row: (row["relative_path"], row["document_id"]),
                )
                if row["project_id"] == project_id
                and row["status"] != "deleted"
            ][:limit]
        if query.lstrip().startswith("DELETE FROM public.project_documents"):
            if self.delete_error is not None:
                raise self.delete_error
            document_id, project_id = params
            row = next(
                (
                    row
                    for row in self.rows
                    if row["document_id"] == document_id
                    and self._visible(row, project_id)
                ),
                None,
            )
            if row is None:
                return []
            self.rows.remove(row)
            self.chunks = [
                chunk for chunk in self.chunks if chunk["document_id"] != document_id
            ]
            self.parse_snapshots = {
                snapshot_id: snapshot
                for snapshot_id, snapshot in self.parse_snapshots.items()
                if snapshot["document_id"] != document_id
            }
            return [dict(row)]
        if (
            query.lstrip().startswith("UPDATE public.project_documents")
            and "document_id = ANY(%s)" in query
            and "status = 'indexing'" in query
        ):
            updated_at, project_id, document_ids = params
            updated = []
            for row in self.rows:
                if (
                    row["project_id"] == project_id
                    and row["document_id"] in document_ids
                    and row["status"] == "indexing"
                ):
                    row.update(
                        {
                            "status": "queued",
                            "indexed_at": None,
                            "error_message": None,
                            "updated_at": updated_at,
                        }
                    )
                    updated.append({"document_id": row["document_id"]})
            return updated
        if (
            query.lstrip().startswith("UPDATE public.project_documents")
            and "status = 'indexing'" in query
        ):
            updated_at, project_id = params
            updated = []
            for row in self.rows:
                if row["project_id"] == project_id and row["status"] == "indexing":
                    row["status"] = "queued"
                    row["updated_at"] = updated_at
                    updated.append({"document_id": row["document_id"]})
            return updated

        if "COUNT(*)::INTEGER AS count" in query and "status = 'failed'" in query and "next_index_retry_at IS NULL" in query:
            project_id = params[0]
            return [{"count": sum(
                row["project_id"] == project_id
                and row["status"] == "failed"
                and row.get("next_index_retry_at") is None
                for row in self.rows
            )}]

        if "COUNT(*)::INTEGER AS count" in query and "status = 'queued'" in query:
            project_id = params[0]
            return [
                {
                    "count": sum(
                        row["project_id"] == project_id
                        and (
                            row["status"] == "queued"
                            or (
                                row["status"] == "failed"
                                and row.get("next_index_retry_at") is not None
                            )
                        )
                        for row in self.rows
                    )
                }
            ]

        if "MIN(next_index_retry_at) AS next_index_retry_at" in query:
            project_id = params[0]
            candidates = [
                row.get("next_index_retry_at")
                for row in self.rows
                if row["project_id"] == project_id
                and row["status"] in {"queued", "failed"}
                and row.get("next_index_retry_at") is not None
            ]
            return [{"next_index_retry_at": min(candidates) if candidates else None}]

        if (
            "FROM public.project_documents" in query
            and "status = 'queued'" in query
            and "LIMIT %s" in query
            and "pd." not in query
        ):
            project_id, due_at, _failed_due_at, limit = params
            return [
                deepcopy(row)
                for row in self.rows
                if row["project_id"] == project_id
                and (
                    (
                        row["status"] == "queued"
                        and (
                            row.get("next_index_retry_at") is None
                            or row["next_index_retry_at"] <= due_at
                        )
                    )
                    or (
                        row["status"] == "failed"
                        and row.get("next_index_retry_at") is not None
                        and row["next_index_retry_at"] <= due_at
                    )
                )
            ][:limit]
        if "FROM public.project_document_scan_settings" in query:
            row = self.scan_settings.get(params[0])
            return [deepcopy(row)] if row else []
        if "FROM public.document_parse_snapshots AS snapshot" in query:
            document_id, selector, readable_project_ids = params[:3]
            document = next(
                (
                    row
                    for row in self.rows
                    if row["document_id"] == document_id
                    and self._read_visible(
                        row,
                        readable_project_ids,
                    )
                ),
                None,
            )
            if document is None:
                return []
            if "snapshot.snapshot_id = pd.current_snapshot_id" in query:
                snapshot_id = document.get("current_snapshot_id")
                if document["content_hash"] != selector:
                    return []
            else:
                snapshot_id = selector
            snapshot = self.parse_snapshots.get(snapshot_id)
            if snapshot is None or snapshot["document_id"] != document_id:
                return []
            result = deepcopy(snapshot)
            result.update(
                {
                    "project_id": document["project_id"],
                    "document_status": document["status"],
                    "current_snapshot_id": document.get("current_snapshot_id"),
                }
            )
            return [result]
        if (
            "FROM public.document_chunks AS dc" in query
            and "JOIN public.project_documents AS pd" in query
        ):
            return deepcopy(self.search_results)
        if "LIMIT 2" in query and (
            "pd.document_id = %s" in query or "pd.relative_path = %s" in query
        ):
            selector_value, readable_project_ids = params
            selector_key = (
                "document_id" if "pd.document_id = %s" in query else "relative_path"
            )
            results = []
            for row in reversed(self.rows):
                if row[selector_key] == selector_value and self._read_visible(
                    row,
                    readable_project_ids,
                ):
                    result = dict(row)
                    result["chunk_count"] = sum(
                        chunk["document_id"] == row["document_id"]
                        for chunk in self.chunks
                    )
                    results.append(result)
            return results[:2]

        readable_project_ids, *filters = params
        path_prefix = None
        if "pd.relative_path LIKE %s" in query:
            path_prefix = filters.pop(0)
            filters.pop(0)
        rows = [
            row
            for row in self.rows
            if self._read_visible(
                row,
                readable_project_ids,
            )
            and (
                path_prefix is None
                or row["relative_path"] == path_prefix
                or row["relative_path"].startswith(f"{path_prefix}/")
            )
        ]
        results = []
        for row in reversed(rows):
            result = dict(row)
            result["chunk_count"] = sum(
                chunk["document_id"] == row["document_id"] for chunk in self.chunks
            )
            results.append(result)
        return results


class MemoryCopy:
    def __init__(self, postgres):
        self.postgres = postgres

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def write_row(self, row):
        if (
            self.postgres.transaction_error_at_chunk is not None
            and len(self.postgres.chunks) == self.postgres.transaction_error_at_chunk
        ):
            raise RuntimeError("chunk insert failed")
        (
            chunk_id,
            document_id,
            snapshot_id,
            chunk_index,
            content,
            relative_path,
            embedding,
            language,
            chunk_kind,
            symbol_name,
            page_number,
            start_line,
            end_line,
            start_row,
            end_row,
            section_path,
            start_paragraph,
            end_paragraph,
            layout_region,
        ) = row
        self.postgres.chunks.append(
            {
                "chunk_id": chunk_id,
                "document_id": document_id,
                "snapshot_id": snapshot_id,
                "chunk_index": chunk_index,
                "content": content,
                "relative_path": relative_path,
                "embedding": embedding,
                "language": language,
                "chunk_kind": chunk_kind,
                "symbol_name": symbol_name,
                "page_number": page_number,
                "start_line": start_line,
                "end_line": end_line,
                "start_row": start_row,
                "end_row": end_row,
                "section_path": section_path,
                "start_paragraph": start_paragraph,
                "end_paragraph": end_paragraph,
                "layout_region": json.loads(layout_region) if layout_region else None,
            }
        )


class MemoryCursor:
    def __init__(self, postgres):
        self.postgres = postgres
        self.result = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def copy(self, query):
        self.postgres.calls.append(("cursor.copy", query, None))
        return MemoryCopy(self.postgres)

    async def execute(self, query, params=None):
        self.postgres.calls.append(("cursor.execute", query, params))
        if self.postgres.write_error is not None:
            raise self.postgres.write_error
        normalized = " ".join(query.split())

        if normalized.startswith(
            "UPDATE public.project_documents AS pd SET status = 'skipped'"
        ) or normalized.startswith(
            "UPDATE public.project_documents AS pd SET status = 'queued', updated_at"
        ):
            # The workspace index rule: a no-op here, as it was before it ran
            # in one transaction (no fake document sits in a workspace).
            self.rowcount = 0
            self.result = None
            return

        if normalized.startswith("UPDATE public.project_documents AS document") and "snapshot.parser_fingerprint" in normalized:
            (
                project_id,
                ocr_pdf_fingerprint,
                standard_pdf_fingerprint,
                notebook_fingerprint,
                code_fingerprints,
            ) = params
            code_fingerprints = json.loads(code_fingerprints)
            updated = []
            for row in self.postgres.rows:
                snapshot = self.postgres.parse_snapshots.get(row.get("current_snapshot_id"))
                pdf_fingerprint = (
                    ocr_pdf_fingerprint
                    if row.get("extraction_mode") == "ocr"
                    else standard_pdf_fingerprint
                )
                if (
                    row["project_id"] == project_id
                    and row["status"] == "indexed"
                    and snapshot is not None
                    and snapshot["source_content_hash"] == row["content_hash"]
                    and (
                        (row["extension"] == ".pdf" and snapshot["parser_fingerprint"] != pdf_fingerprint)
                        or (row["extension"] == ".ipynb" and snapshot["parser_fingerprint"] != notebook_fingerprint)
                        or snapshot["parser_fingerprint"] != code_fingerprints.get(
                            row["extension"], snapshot["parser_fingerprint"]
                        )
                    )
                ):
                    row.update(status="queued", index_attempt_count=0, next_index_retry_at=None, last_index_failure_kind=None, error_message=None)
                    updated.append({"document_id": row["document_id"]})
            self.result = updated
            return


        if (
            normalized.startswith("SELECT document_id, content_hash")
            and "document_id = ANY(%s)" in normalized
            and "FOR UPDATE" in normalized
        ):
            project_id, document_ids = params
            self.result = [
                {
                    "document_id": row["document_id"],
                    "content_hash": row["content_hash"],
                }
                for row in self.postgres.rows
                if row["project_id"] == project_id
                and row["document_id"] in document_ids
            ]
            return


        if normalized.startswith("SELECT") and "FOR UPDATE" in normalized:
            document_id, project_id = params
            row = next(
                (
                    row
                    for row in self.postgres.rows
                    if row["document_id"] == document_id
                    and self.postgres._visible(row, project_id)
                ),
                None,
            )
            if row is None:
                self.result = None
            elif "SELECT status FROM" in normalized:
                self.result = {"status": row["status"]}
            else:
                self.result = dict(row)
                self.result["chunk_count"] = sum(
                    chunk["document_id"] == document_id
                    for chunk in self.postgres.chunks
                )
            return

        if (
            normalized.startswith("UPDATE public.project_documents")
            and "SET status = %s" in normalized
        ):
            (
                status,
                reset_attempts,
                _clear_failure_kind,
                updated_at,
                document_id,
                project_id,
                allowed,
            ) = params
            row = next(
                (
                    row
                    for row in self.postgres.rows
                    if row["document_id"] == document_id
                    and self.postgres._visible(row, project_id)
                    and row["status"] in allowed
                ),
                None,
            )
            if row is None:
                self.result = None
            else:
                row.update(
                    {
                        "status": status,
                        "indexed_at": None,
                        "error_message": None,
                        "index_attempt_count": (
                            0 if reset_attempts else row.get("index_attempt_count", 0)
                        ),
                        "next_index_retry_at": None,
                        "last_index_failure_kind": (
                            None
                            if reset_attempts
                            else row.get("last_index_failure_kind")
                        ),
                        "updated_at": updated_at,
                    }
                )
                self.result = dict(row)
            return

        if (
            normalized.startswith("UPDATE public.project_documents")
            and "SET original_name = %s" in normalized
        ):
            (
                original_name,
                extension,
                size_bytes,
                content_hash,
                updated_at,
                document_id,
                project_id,
            ) = params
            row = next(
                row
                for row in self.postgres.rows
                if row["document_id"] == document_id
                and row["project_id"] == project_id
                and row["status"] != "deleted"
            )
            row.update(
                {
                    "original_name": original_name,
                    "extension": extension,
                    "size_bytes": size_bytes,
                    "content_hash": content_hash,
                    "current_snapshot_id": None,
                    "status": "queued",
                    "deleted_at": None,
                    "indexed_at": None,
                    "error_message": None,
                    "index_attempt_count": 0,
                    "next_index_retry_at": None,
                    "last_index_failure_kind": None,
                    "updated_at": updated_at,
                }
            )
            self.result = None
            return

        if (
            normalized.startswith("UPDATE public.project_documents")
            and "document_id = ANY(%s)" in normalized
            and "SET status = 'deleted'" in normalized
        ):
            deleted_at, updated_at, project_id, document_ids = params
            for row in self.postgres.rows:
                if (
                    row["project_id"] == project_id
                    and row["document_id"] in document_ids
                    and row["status"] != "deleted"
                ):
                    row.update(
                        {
                            "status": "deleted",
                            "deleted_at": row.get("deleted_at") or deleted_at,
                            "current_snapshot_id": None,
                            "indexed_at": None,
                            "error_message": None,
                            "index_attempt_count": 0,
                            "next_index_retry_at": None,
                            "last_index_failure_kind": None,
                            "updated_at": updated_at,
                        }
                    )
            self.result = None
            return

        if (
            normalized.startswith("UPDATE public.project_documents")
            and "SET status = 'deleted'" in normalized
        ):
            if self.postgres.delete_error is not None:
                raise self.postgres.delete_error
            document_id, project_id = params
            row = next(
                (
                    row
                    for row in self.postgres.rows
                    if row["document_id"] == document_id
                    and row["project_id"] == project_id
                    and row["status"] != "deleted"
                    and self.postgres._visible(row, project_id)
                ),
                None,
            )
            if row is None:
                self.result = None
                return
            row.update(
                {
                    "status": "deleted",
                    "deleted_at": row.get("deleted_at") or "deleted-now",
                    "indexed_at": None,
                    "error_message": None,
                    "updated_at": "deleted-now",
                }
            )
            self.result = dict(row)
            return

        if normalized.startswith("DELETE FROM public.document_chunks"):
            document_ids = params[-1]
            if not isinstance(document_ids, list):
                document_ids = [document_ids]
            self.postgres.chunks = [
                chunk
                for chunk in self.postgres.chunks
                if chunk["document_id"] not in document_ids
            ]
            self.result = None
            return

        if normalized.startswith("DELETE FROM public.project_documents"):
            if self.postgres.delete_error is not None:
                raise self.postgres.delete_error
            document_id, project_id = params
            row = next(
                (
                    row
                    for row in self.postgres.rows
                    if row["document_id"] == document_id
                    and row["project_id"] == project_id
                    and self.postgres._visible(row, project_id)
                ),
                None,
            )
            if row is None:
                self.result = None
                return
            self.postgres.rows.remove(row)
            self.postgres.chunks = [
                chunk
                for chunk in self.postgres.chunks
                if chunk["document_id"] != document_id
            ]
            self.postgres.parse_snapshots = {
                snapshot_id: snapshot
                for snapshot_id, snapshot in self.postgres.parse_snapshots.items()
                if snapshot["document_id"] != document_id
            }
            self.result = dict(row)
            return

        if normalized.startswith("INSERT INTO public.document_parse_snapshots"):
            (
                snapshot_id,
                document_id,
                source_content_hash,
                parser_name,
                parser_version,
                parser_fingerprint,
                snapshot,
            ) = params
            self.postgres.parse_snapshots[snapshot_id] = {
                "snapshot_id": snapshot_id,
                "document_id": document_id,
                "source_content_hash": source_content_hash,
                "parser_name": parser_name,
                "parser_version": parser_version,
                "parser_fingerprint": parser_fingerprint,
                "snapshot": json.loads(snapshot),
            }
            self.result = None
            return


        if normalized.startswith("INSERT INTO public.project_documents"):
            if "'queued'" in normalized:
                if len(params) == 11:
                    (
                        document_id,
                        project_id,
                        original_name,
                        relative_path,
                        extension,
                        size_bytes,
                        content_hash,
                        extraction_mode,
                        extraction_strategy,
                        created_at,
                        updated_at,
                    ) = params
                else:
                    (
                        document_id,
                        project_id,
                        original_name,
                        relative_path,
                        extension,
                        size_bytes,
                        content_hash,
                        created_at,
                        updated_at,
                    ) = params
                    extraction_mode = "standard"
                    extraction_strategy = "auto"
                self.postgres.rows.append(
                    {
                        "document_id": document_id,
                        "project_id": project_id,
                        "original_name": original_name,
                        "relative_path": relative_path,
                        "extension": extension,
                        "size_bytes": size_bytes,
                        "content_hash": content_hash,
                        "extraction_mode": extraction_mode,
                        "extraction_strategy": extraction_strategy,
                        "scan_managed": "true, 'queued'" in normalized.lower(),
                        "current_snapshot_id": None,
                        "status": "queued",
                        "index_attempt_count": 0,
                        "next_index_retry_at": None,
                        "last_index_failure_kind": None,
                        "deleted_at": None,
                        "indexed_at": None,
                        "error_message": None,
                        "created_at": created_at,
                        "updated_at": updated_at,
                        "chunk_count": 0,
                    }
                )
                self.result = None
                return

        if "SET status = 'indexed'" in normalized and "ANY(%s)" in normalized:
            indexed_at, updated_at, document_ids = params
            updated = []
            for row in self.postgres.rows:
                if row["document_id"] in document_ids:
                    row.update(
                        {
                            "status": "indexed",
                            "indexed_at": indexed_at,
                            "error_message": None,
                            "updated_at": updated_at,
                        }
                    )
                    updated.append({"document_id": row["document_id"]})
            self.result = updated
            return

        if "SET current_snapshot_id = %s" in normalized:
            snapshot_id, indexed_at, updated_at, document_id = params
            row = next(
                row for row in self.postgres.rows if row["document_id"] == document_id
            )
            row.update(
                {
                    "current_snapshot_id": snapshot_id,
                    "status": "indexed",
                    "indexed_at": indexed_at,
                    "error_message": None,
                    "index_attempt_count": 0,
                    "next_index_retry_at": None,
                    "last_index_failure_kind": None,
                    "updated_at": updated_at,
                }
            )
            self.result = dict(row)
            return

        if "SET status = CASE WHEN %s THEN 'queued' ELSE 'failed' END" in normalized:
            (
                should_retry,
                error_message,
                attempt_count,
                retry_at,
                failure_kind,
                updated_at,
                document_id,
                project_id,
            ) = params
            row = next(
                (
                    row
                    for row in self.postgres.rows
                    if row["document_id"] == document_id
                    and row["project_id"] == project_id
                    and row["status"] == "indexing"
                ),
                None,
            )
            if row is None:
                self.result = None
                return
            row.update(
                {
                    "status": "queued" if should_retry else "failed",
                    "indexed_at": (
                        row["indexed_at"]
                        if row.get("current_snapshot_id") is not None
                        else None
                    ),
                    "error_message": error_message,
                    "index_attempt_count": attempt_count,
                    "next_index_retry_at": retry_at,
                    "last_index_failure_kind": failure_kind,
                    "updated_at": updated_at,
                }
            )
            self.result = dict(row)
            return

        if "SET status = 'failed'" in normalized:
            error_message, updated_at, document_id = params
            row = next(
                row for row in self.postgres.rows if row["document_id"] == document_id
            )
            if row["status"] != "indexed":
                row.update(
                    {
                        "status": "failed",
                        "indexed_at": None,
                        "error_message": error_message,
                        "updated_at": updated_at,
                    }
                )
            self.result = None
            return

        raise AssertionError(f"Unexpected transaction query: {normalized}")

    async def fetchone(self):
        return self.result

    async def fetchall(self):
        return self.result or []


class MemoryTransaction:
    def __init__(self, postgres):
        self.postgres = postgres

    async def __aenter__(self):
        self.rows = deepcopy(self.postgres.rows)
        self.chunks = deepcopy(self.postgres.chunks)
        self.parse_snapshots = deepcopy(self.postgres.parse_snapshots)
        return self

    async def __aexit__(self, exc_type, exc, tb):
        if exc_type is not None or self.postgres.transaction_commit_error:
            self.postgres.rows = self.rows
            self.postgres.chunks = self.chunks
            self.postgres.parse_snapshots = self.parse_snapshots
        if exc_type is None and self.postgres.transaction_commit_error:
            raise self.postgres.transaction_commit_error
        return False


class FakeEmbeddingService:
    def __init__(self):
        self.calls = []
        self.single_calls = []
        self.embeddings = None
        self.single_embedding = [0.1] * 768
        self.rerank_calls = []

    async def encode(self, values):
        self.calls.append(list(values))
        if self.embeddings is not None:
            return self.embeddings
        return [[0.1] * 768 for _ in values]

    async def encode_single(self, value):
        self.single_calls.append(value)
        return self.single_embedding

    async def encode_query(self, value):
        return await self.encode_single(value)

    async def rerank(self, query, candidates):
        self.rerank_calls.append((query, list(candidates)))
        return list(range(len(candidates)))


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("extension", "source", "expected_symbols", "expected_ranges"),
    [
        (
            ".py",
            "@tracked\ndef build_index():\n    return 1\n",
            ["build_index"],
            [(1, 3)],
        ),
        (
            ".ts",
            "export interface SearchResult {}\n\nexport function search() {}\n",
            ["SearchResult", "search"],
            [(1, 2), (3, 3)],
        ),
        (
            ".rs",
            "pub struct SearchIndex;\n\npub fn rebuild() {}\n",
            ["SearchIndex", "rebuild"],
            [(1, 2), (3, 3)],
        ),
        (
            ".go",
            "type Index struct {}\n\nfunc Build() {}\n",
            ["Index", "Build"],
            [(1, 2), (3, 3)],
        ),
        (
            ".java",
            "public class Index {}\n\ninterface Searchable {}\n",
            ["Index", "Searchable"],
            [(1, 2), (3, 3)],
        ),
        (
            ".c",
            "struct Index {};\n\nvoid build(void) {}\n",
            ["Index", "build"],
            [(1, 2), (3, 3)],
        ),
        (
            ".cpp",
            "class Index {};\n\nvoid build() {}\n",
            ["Index", "build"],
            [(1, 2), (3, 3)],
        ),
        (
            ".cs",
            "public class Index {}\n\npublic interface Searchable {}\n",
            ["Index", "Searchable"],
            [(1, 2), (3, 3)],
        ),
        (
            ".sh",
            "build() { echo ok; }\n",
            ["build"],
            [(1, 1)],
        ),
        (
            ".sql",
            "CREATE TABLE indexes (id INT);\n\nSELECT * FROM indexes;\n",
            ["indexes", "indexes"],
            [(1, 2), (3, 3)],
        ),
        (
            ".yaml",
            "services:\n  api:\n    image: x\nversion: '3'\n",
            ["services", "version"],
            [(1, 3), (4, 4)],
        ),
        (
            ".dockerfile",
            "FROM python:3.12\nRUN echo ok\n",
            ["FROM", "RUN"],
            [(1, 1), (2, 2)],
        ),
    ],
)
def test_tree_sitter_preserves_top_level_code_symbols(
    extension,
    source,
    expected_symbols,
    expected_ranges,
):
    chunks = extraction_module.split_document(source, extension=extension)

    assert [chunk.symbol_name for chunk in chunks] == expected_symbols
    assert [(chunk.start_line, chunk.end_line) for chunk in chunks] == expected_ranges


@pytest.mark.unit
@pytest.mark.no_network
def test_tree_sitter_falls_back_to_regex_for_incomplete_python():
    chunks = extraction_module.split_document("def unfinished(", extension=".py")

    assert len(chunks) == 1
    assert chunks[0].symbol_name == "unfinished"


@pytest.mark.unit
@pytest.mark.no_network
def test_pdf_extraction_splits_each_page_without_cross_page_chunks(monkeypatch):
    monkeypatch.setattr(
        extraction_module,
        "_extract_docling_snapshot",
        lambda *_: docling_snapshot(
            "Page one only.\n\nPage two only.",
            pages=("Page one only.", "Page two only."),
        ),
    )

    extraction = extraction_module.extract_and_split_document(b"pdf", ".pdf")

    assert extraction.text == "Page one only.\n\nPage two only."
    assert [(chunk.page_number, chunk.content) for chunk in extraction.chunks] == [
        (1, "Page one only."),
        (2, "Page two only."),
    ]


@pytest.mark.unit
@pytest.mark.no_network
def test_text_markdown_and_csv_chunks_have_reliable_locators():
    text_chunks = extraction_module.split_document(
        "\nFirst line\nSecond line\n",
        extension=".txt",
    )
    markdown_chunks = extraction_module.split_document(
        "# Overview\nIntroduction\n\n## Risks\nMitigation\n",
        extension=".md",
    )
    csv_chunks = extraction_module.split_document(
        "name,value\nalpha,1\nbeta,2\n",
        extension=".csv",
    )

    assert [(chunk.start_line, chunk.end_line) for chunk in text_chunks] == [(2, 3)]
    assert [chunk.section_path for chunk in markdown_chunks] == [
        ("Overview",),
        ("Overview", "Risks"),
    ]
    assert [(chunk.start_line, chunk.end_line) for chunk in markdown_chunks] == [
        (1, 2),
        (4, 5),
    ]
    assert [(chunk.start_row, chunk.end_row) for chunk in csv_chunks] == [(1, 2)]
    assert csv_chunks[0].content == "name,value\nalpha,1\nbeta,2"


@pytest.mark.unit
@pytest.mark.no_network
def test_docx_chunks_derive_from_the_captured_structured_markdown(monkeypatch):
    monkeypatch.setattr(
        extraction_module,
        "_extract_docling_snapshot",
        lambda *_: docling_snapshot(
            "# Overview\nThe introduction.\n\n## Risks\nMitigate dependency risk.",
            structure={"texts": [{"label": "section_header"}]},
        ),
    )

    extraction = extraction_module.extract_and_split_document(b"docx", ".docx")

    assert [
        (chunk.start_line, chunk.end_line, chunk.section_path)
        for chunk in extraction.chunks
    ] == [
        (1, 2, ("Overview",)),
        (4, 5, ("Overview", "Risks")),
    ]
    assert extraction.snapshot.structure == {"texts": [{"label": "section_header"}]}


@pytest.mark.unit
def test_document_extension_recognizes_extensionless_container_files():
    assert document_extension("Dockerfile") == ".dockerfile"
    assert document_extension("containers/Containerfile") == ".dockerfile"
    assert document_extension("src/index.py") == ".py"


@pytest.mark.unit
@pytest.mark.no_network
def test_notebook_cells_become_retrievable_chunks():
    notebook = {
        "cells": [
            {"cell_type": "markdown", "source": ["# Overview\n", "Notes"]},
            {"cell_type": "code", "source": "print('hello')\n"},
            {"cell_type": "raw", "source": "ignored"},
        ]
    }

    text = extraction_module.extract_text(
        json.dumps(notebook).encode(),
        ".ipynb",
    )
    chunks = extraction_module.split_document(text, extension=".ipynb")

    assert [
        (chunk.chunk_kind, chunk.symbol_name, chunk.content) for chunk in chunks
    ] == [
        ("notebook_markdown", "cell 1", "# Overview\nNotes"),
        ("notebook_code", "cell 2", "print('hello')"),
    ]


@pytest.fixture
def document_harness(tmp_path):
    postgres = MemoryPostgres()
    embedding = FakeEmbeddingService()

    service = DocumentService(
        project_id="project-1",
        postgres_client=postgres,
        embedding_service=embedding,
        blocking_runner=run_inline,
        document_rerank_enabled=False,
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
    )
    return service, postgres


@pytest.mark.storage
@pytest.mark.no_network
async def test_notebook_second_cell_search_lines_read_the_same_cell(document_harness):
    service, postgres = document_harness
    notebook = {
        "cells": [
            {"cell_type": "markdown", "source": ["# Launch notes\n", "First cell"]},
            {"cell_type": "code", "source": ["def launch():\n", "    return 'ready'"]},
        ]
    }
    uploaded = await service.add_document(
        content=json.dumps(notebook).encode(), original_name="launch.ipynb"
    )
    await service.index_document(document_id=uploaded["document_id"])
    second_cell = next(
        chunk for chunk in postgres.chunks if chunk["symbol_name"] == "cell 2"
    )

    read = await service.read_document(
        document_id=uploaded["document_id"],
        start_line=second_cell["start_line"],
        end_line=second_cell["end_line"],
    )

    assert (second_cell["start_line"], second_cell["end_line"]) == (6, 7)
    assert "def launch():" in read["content"]
    assert "return 'ready'" in read["content"]
    assert "First cell" not in read["content"]
    assert "KNOGGIN_NOTEBOOK_CELL" not in read["content"]


@pytest.mark.storage
@pytest.mark.no_network
async def test_add_document_writes_project_file_and_persists_metadata(document_harness):
    service, postgres = document_harness
    content = b"alpha beta gamma"

    metadata = await service.add_document(
        content=content,
        original_name="Notes.MD",
        relative_path=r"docs\Notes.MD",
    )

    assert metadata["project_id"] == "project-1"
    assert metadata["relative_path"] == "docs/Notes.MD"
    assert metadata["extension"] == ".md"
    assert metadata["size_bytes"] == len(content)
    assert metadata["content_hash"] == hashlib.sha256(content).hexdigest()
    assert metadata["status"] == "queued"
    assert metadata["chunk_count"] == 0
    assert "storage_key" not in metadata

    assert service._filesystem.read_bytes("docs/Notes.MD") == content
    assert postgres.rows[0]["original_name"] == "Notes.MD"
    assert postgres.transaction_count == 1


@pytest.mark.storage
@pytest.mark.no_network
async def test_pdf_upload_persists_requested_extraction_mode(document_harness):
    service, postgres = document_harness

    metadata = await service.add_document(
        content=b"pdf",
        original_name="scan.pdf",
        extraction_mode="ocr",
    )

    assert metadata["extraction_mode"] == "ocr"
    assert postgres.rows[0]["extraction_mode"] == "ocr"


@pytest.mark.storage
@pytest.mark.no_network
async def test_pdf_upload_persists_requested_extraction_strategy(document_harness):
    service, postgres = document_harness

    metadata = await service.add_document(
        content=b"pdf",
        original_name="book.pdf",
        extraction_strategy="full",
    )

    assert metadata["extraction_strategy"] == "full"
    assert postgres.rows[0]["extraction_strategy"] == "full"


@pytest.mark.storage
@pytest.mark.no_network
async def test_ocr_mode_rejects_non_pdf_documents(document_harness):
    service, postgres = document_harness

    with pytest.raises(ValueError, match="only supported for PDF"):
        await service.add_document(
            content=b"notes",
            original_name="notes.md",
            extraction_mode="ocr",
        )

    assert postgres.rows == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_add_document_rejects_a_path_with_a_different_file_type(document_harness):
    service, postgres = document_harness

    with pytest.raises(ValueError, match="same file type"):
        await service.add_document(
            content=b"plain text",
            original_name="report.pdf",
            relative_path="report.md",
        )

    assert postgres.rows == []
    assert not (service._filesystem.root / "report.md").exists()


@pytest.mark.storage
@pytest.mark.no_network
async def test_saved_queued_document_is_unhealthy_when_only_unrelated_work_runs(
    document_harness,
):
    service, _postgres = document_harness
    await service.add_document(content=b"waiting for index", original_name="waiting.md")
    health = RuntimeHealthService(
        resources=SimpleNamespace(
            background_work=SimpleNamespace(
                snapshot_for_health=lambda **_kwargs: {
                    "active_for_project": True,
                    "active_operation_categories": ["episode-generation"],
                }
            )
        ),
        projects=SimpleNamespace(
            active_projects={
                "project-1": SimpleNamespace(
                    document_service=service,
                    scheduler=SimpleNamespace(
                        snapshot_for_health=lambda: {
                            "state": "running",
                            "running_jobs": 1,
                        }
                    ),
                )
            }
        ),
        sessions=SimpleNamespace(),
    )

    background = await health.get_background_health(project_id="project-1")
    assert background.status.value == "degraded"
    assert background.activity.value == "delayed"
    assert background.details["document_indexing"]["pending_document_count"] == 1


@pytest.mark.storage
@pytest.mark.no_network
async def test_database_failure_leaves_no_content_or_metadata(document_harness):
    service, postgres = document_harness
    postgres.write_error = RuntimeError("insert failed")

    with pytest.raises(RuntimeError, match="insert failed"):
        await service.add_document(content=b"alpha", original_name="notes.md")

    assert postgres.rows == []
    assert list(service._filesystem.iter_files()) == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_failed_upload_cleanup_cannot_be_reconciled_as_a_new_document(
    document_harness, monkeypatch
):
    service, postgres = document_harness
    postgres.write_error = RuntimeError("catalog insert failed")
    original_delete = ProjectFilesystem.delete_file

    def fail_orphan_cleanup(self, relative_path, **kwargs):
        if relative_path == "orphan.md":
            raise PermissionError("temporary file lock")
        return original_delete(self, relative_path, **kwargs)

    monkeypatch.setattr(ProjectFilesystem, "delete_file", fail_orphan_cleanup)
    with pytest.raises(RuntimeError, match="catalog insert failed"):
        await service.add_document(content=b"failed upload", original_name="orphan.md")

    filesystem = service._filesystem
    assert filesystem.read_bytes("orphan.md") == b"failed upload"
    assert filesystem.pending_admission_hash("orphan.md") == hashlib.sha256(
        b"failed upload"
    ).hexdigest()
    assert postgres.rows == []

    postgres.write_error = None
    restarted = DocumentService(
        project_id="project-1",
        postgres_client=postgres,
        embedding_service=FakeEmbeddingService(),
        blocking_runner=run_inline,
        document_rerank_enabled=False,
        filesystem_factory=service._filesystem_factory,
    )
    with pytest.raises(FileExistsError):
        await restarted.add_document(
            content=b"second attempt", original_name="orphan.md"
        )
    assert filesystem.pending_admission_hash("orphan.md") == hashlib.sha256(
        b"failed upload"
    ).hexdigest()
    assert (await restarted.reconcile_project_files())["created"] == 0
    assert postgres.rows == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_reconciliation_keeps_file_bytes_bounded_before_total_quota(
    document_harness,
):
    service, postgres = document_harness
    payload = b"x" * (512 * 1024)
    filesystem = service._filesystem
    for index in range(24):
        filesystem.write_bytes(f"source-{index:02}.md", payload)
    await service.save_scan_settings(
        FolderScanSettings(
            max_document_size_bytes=len(payload),
            max_total_size_bytes=4 * len(payload),
        )
    )

    tracemalloc.start()
    try:
        result = await service.reconcile_project_files()
        _, peak_bytes = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert result["created"] == 4
    assert len(postgres.rows) == 4
    assert peak_bytes < 8 * 1024 * 1024


@pytest.mark.storage
@pytest.mark.no_network
async def test_concurrent_same_path_upload_keeps_winning_catalog_and_file(
    document_harness, monkeypatch
):
    service, postgres = document_harness
    service._run_blocking = asyncio.to_thread
    insert_started = asyncio.Event()
    release_insert = asyncio.Event()
    real_insert = service._writer.insert_document

    async def delayed_insert(**kwargs):
        insert_started.set()
        await release_insert.wait()
        return await real_insert(**kwargs)

    monkeypatch.setattr(service._writer, "insert_document", delayed_insert)
    first_upload = asyncio.create_task(
        service.add_document(content=b"first version", original_name="same.md")
    )
    await asyncio.wait_for(insert_started.wait(), 10)
    second_upload = asyncio.create_task(
        service.add_document(content=b"second version", original_name="same.md")
    )
    await asyncio.sleep(0.1)
    assert not second_upload.done()
    release_insert.set()
    accepted = await first_upload
    with pytest.raises(FileExistsError):
        await second_upload

    assert len(postgres.rows) == 1
    assert postgres.rows[0]["document_id"] == accepted["document_id"]
    content = service._filesystem.read_bytes("same.md")
    assert hashlib.sha256(content).hexdigest() == accepted["content_hash"]
    assert content == b"first version"
    assert not list(service._filesystem.root.rglob(".knoggin-*.tmp"))


@pytest.mark.storage
@pytest.mark.no_network
async def test_project_file_edit_waits_for_upload_catalog_insert(
    document_harness, monkeypatch
):
    service, postgres = document_harness
    insert_started = asyncio.Event()
    release_insert = asyncio.Event()
    real_insert = service._writer.insert_document

    async def delayed_insert(**kwargs):
        insert_started.set()
        await release_insert.wait()
        return await real_insert(**kwargs)

    monkeypatch.setattr(service._writer, "insert_document", delayed_insert)
    uploading = asyncio.create_task(
        service.add_document(content=b"original", original_name="notes.md")
    )
    await asyncio.wait_for(insert_started.wait(), 10)
    editing = asyncio.create_task(
        service.update_project_file(
            "notes.md", "edited",
            expected_content_hash=hashlib.sha256(b"original").hexdigest(),
        )
    )
    await asyncio.sleep(0.1)
    assert not editing.done()
    release_insert.set()
    uploaded = await uploading
    edited = await editing

    active = [
        row for row in postgres.rows
        if row["relative_path"] == "notes.md" and row["status"] != "deleted"
    ]
    assert len(active) == 1
    assert active[0]["document_id"] == uploaded["document_id"]
    assert active[0]["content_hash"] == edited["content_hash"]
    assert service._filesystem.read_bytes("notes.md") == b"edited"


@pytest.mark.storage
@pytest.mark.no_network
async def test_cancelled_upload_waits_for_file_worker_then_removes_orphan(
    document_harness
):
    service, postgres = document_harness
    started = threading.Event()
    release = threading.Event()

    async def delayed_file_worker(function, *args, **kwargs):
        def run():
            if function.__name__ == "write_bytes":
                started.set()
                assert release.wait(timeout=5)
            return function(*args, **kwargs)

        return await asyncio.to_thread(run)

    service._run_blocking = delayed_file_worker
    upload = asyncio.create_task(
        service.add_document(content=b"cancelled bytes", original_name="cancel.md")
    )
    assert await asyncio.to_thread(started.wait, 5)
    upload.cancel()
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await upload

    assert postgres.rows == []
    assert list(service._filesystem.iter_files()) == []
    await service.reconcile_project_files()
    assert postgres.rows == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_cancelled_upload_tombstones_completed_catalog_insert(
    document_harness, monkeypatch
):
    service, postgres = document_harness
    entered = asyncio.Event()
    release = asyncio.Event()
    insert_document = service._writer.insert_document

    async def delayed_insert(**kwargs):
        entered.set()
        await release.wait()
        return await insert_document(**kwargs)

    monkeypatch.setattr(service._writer, "insert_document", delayed_insert)
    upload = asyncio.create_task(
        service.add_document(content=b"cancelled bytes", original_name="cancel.md")
    )
    await asyncio.wait_for(entered.wait(), 5)
    upload.cancel()
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await upload

    assert len(postgres.rows) == 1
    assert postgres.rows[0]["status"] == "deleted"
    assert list(service._filesystem.iter_files()) == []
    await service.reconcile_project_files()
    assert len(postgres.rows) == 1
    assert postgres.rows[0]["status"] == "deleted"


@pytest.mark.storage
@pytest.mark.no_network
async def test_cancelled_admission_keeps_source_when_catalog_tombstone_fails(
    document_harness, monkeypatch
):
    service, _ = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    created = filesystem.write_bytes("pending.md", b"keep until catalog is repaired")

    async def unavailable_tombstone(*, document_id):
        raise RuntimeError(f"catalog unavailable for {document_id}")

    monkeypatch.setattr(service._writer, "delete_document", unavailable_tombstone)
    await service._rollback_document_admission(
        filesystem=filesystem,
        relative_path="pending.md",
        content_hash=created.content_hash,
        document_id="pending-document",
    )

    assert filesystem.read_bytes("pending.md") == b"keep until catalog is repaired"


@pytest.mark.storage
@pytest.mark.no_network
async def test_cancelled_admission_clears_marker_when_source_is_already_absent(
    document_harness
):
    service, _ = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    with filesystem._mutation_lock() as lease:
        filesystem.mark_pending_admission("missing.md", "a" * 64, _lease=lease)

    await service._rollback_document_admission(
        filesystem=filesystem,
        relative_path="missing.md",
        content_hash="a" * 64,
    )

    assert filesystem.pending_admission_hash("missing.md") is None


@pytest.mark.storage
@pytest.mark.no_network
@pytest.mark.parametrize("marker_fails", [False, True])
async def test_cancelled_upload_settles_pending_marker_before_returning(
    document_harness, marker_fails
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    entered = asyncio.Event()
    release = asyncio.Event()
    original_run = service._run_blocking

    async def delayed_marker(function, *args, **kwargs):
        if function.__name__ == "mark_pending_admission":
            entered.set()
            await release.wait()
            if marker_fails:
                raise OSError("marker unavailable")
        return await original_run(function, *args, **kwargs)

    service._run_blocking = delayed_marker
    upload = asyncio.create_task(
        service.add_document(content=b"cancelled", original_name="pending.md")
    )
    await asyncio.wait_for(entered.wait(), 5)
    upload.cancel()
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await upload
    assert filesystem.pending_admission_hash("pending.md") is None
    assert not filesystem.root.joinpath("pending.md").exists()
    assert postgres.rows == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_accepted_upload_survives_marker_cleanup_failure(
    document_harness, monkeypatch
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None

    def unavailable_marker_cleanup(*_args, **_kwargs):
        raise OSError("marker cleanup unavailable")

    monkeypatch.setattr(filesystem, "clear_pending_admission", unavailable_marker_cleanup)
    uploaded = await service.add_document(content=b"accepted", original_name="notes.md")

    assert uploaded["status"] == "queued"
    assert filesystem.read_bytes("notes.md") == b"accepted"
    assert postgres.rows[0]["document_id"] == uploaded["document_id"]


@pytest.mark.storage
@pytest.mark.no_network
async def test_manual_project_documents_read_and_index_from_the_local_file(
    document_harness,
):
    service, postgres = document_harness

    document = await service.add_document(
        content=b"current local text",
        original_name="notes.md",
    )
    indexed = await service.index_document(document_id=document["document_id"])
    read = await service.read_document(document_id=document["document_id"])

    assert read["content"] == "1: current local text"
    assert indexed["status"] == "indexed"
    assert postgres.chunks[0]["content"] == "current local text"


@pytest.mark.storage
@pytest.mark.no_network
async def test_reconciliation_catalogs_local_changes_and_tombstones_missing_files(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.write_bytes("external.md", b"first external version")

    created = await service.reconcile_project_files()
    current = next(row for row in postgres.rows if row["relative_path"] == "external.md")

    filesystem.write_bytes("external.md", b"second external version", overwrite=True)
    changed = await service.reconcile_project_files()
    changed_row = next(
        row
        for row in postgres.rows
        if row["relative_path"] == "external.md" and row["status"] != "deleted"
    )
    filesystem.delete_file("external.md")
    deleted = await service.reconcile_project_files()

    assert created["created"] == 1
    assert changed["changed"] == 1
    assert deleted["deleted"] == 1
    assert changed_row["document_id"] == current["document_id"]
    assert changed_row["content_hash"] != hashlib.sha256(b"first external version").hexdigest()
    assert current["status"] == "deleted"


@pytest.mark.storage
@pytest.mark.no_network
async def test_reconciliation_applies_unchanged_ignore_rules_and_cumulative_limits(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    await service.save_scan_settings(
        FolderScanSettings(
            max_document_size_bytes=100,
            max_total_size_bytes=100,
            max_file_count=1,
        )
    )
    filesystem.write_bytes(".gitignore", b"private.md\n")
    filesystem.write_bytes("a.md", b"first")
    await service.reconcile_project_files()
    filesystem.write_bytes("private.md", b"private")
    filesystem.write_bytes("b.md", b"second")
    await service.reconcile_project_files()

    live = {row["relative_path"]: row for row in postgres.rows if row["status"] != "deleted"}
    assert set(live) == {"a.md"}
    assert live["a.md"]["scan_managed"] is True


@pytest.mark.storage
@pytest.mark.no_network
async def test_reconciliation_tombstones_scan_managed_file_when_ignore_rule_changes(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.write_bytes("a.md", b"admitted")
    await service.reconcile_project_files()
    filesystem.write_bytes(".gitignore", b"a.md\n")

    result = await service.reconcile_project_files()

    assert result["deleted"] == 1
    assert next(row for row in postgres.rows if row["relative_path"] == "a.md")["status"] == "deleted"


@pytest.mark.storage
@pytest.mark.no_network
async def test_reconciliation_notices_scan_settings_changed_by_another_runtime(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.write_bytes("a.md", b"admitted")
    await service.reconcile_project_files()
    other_runtime = DocumentService(
        project_id=service.project_id,
        postgres_client=postgres,
        embedding_service=FakeEmbeddingService(),
        blocking_runner=run_inline,
        document_rerank_enabled=False,
        filesystem_factory=service._filesystem_factory,
    )
    await other_runtime.save_scan_settings(FolderScanSettings(ignored_patterns=("a.md",)))

    result = await service.reconcile_project_files()

    assert result["deleted"] == 1
    assert next(row for row in postgres.rows if row["relative_path"] == "a.md")["status"] == "deleted"


@pytest.mark.storage
@pytest.mark.no_network
async def test_direct_uploads_bypass_folder_scan_rules_but_track_source_changes(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    image = await service.add_document(content=b"image bytes", original_name="image.png")
    ignored = await service.add_document(
        content=b"explicit note", original_name="note.md", relative_path=".hidden/note.md"
    )
    await service.index_document(document_id=ignored["document_id"])
    assert any(chunk["document_id"] == ignored["document_id"] for chunk in postgres.chunks)
    filesystem.write_bytes("unsubmitted.png", b"other image")
    await service.reconcile_project_files()
    filesystem.write_bytes("image.png", b"new image bytes", overwrite=True)
    changed = await service.reconcile_project_files()

    live = {row["document_id"]: row for row in postgres.rows if row["status"] != "deleted"}
    assert {image["document_id"], ignored["document_id"]} <= live.keys()
    assert all(not row["scan_managed"] for row in live.values())
    assert live[ignored["document_id"]]["status"] == "indexed"
    assert any(chunk["document_id"] == ignored["document_id"] for chunk in postgres.chunks)
    assert changed["changed"] == 1
    assert live[image["document_id"]]["content_hash"] == hashlib.sha256(b"new image bytes").hexdigest()
    assert not any(row["relative_path"] == "unsubmitted.png" for row in postgres.rows)

    filesystem.write_bytes(".hidden/note.md", b"updated note", overwrite=True)
    await service.reconcile_project_files()
    assert live[ignored["document_id"]]["status"] == "queued"
    assert not any(chunk["document_id"] == ignored["document_id"] for chunk in postgres.chunks)

    filesystem.delete_file("image.png")
    await service.reconcile_project_files()
    assert live[image["document_id"]]["status"] == "deleted"


@pytest.mark.storage
@pytest.mark.no_network
async def test_reconciliation_rolls_back_all_catalog_changes_when_commit_fails(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    existing = await service.add_document(
        content=b"old content",
        original_name="existing.md",
    )
    filesystem.write_bytes("existing.md", b"new content", overwrite=True)
    filesystem.write_bytes("created.md", b"created content")
    original_rows = deepcopy(postgres.rows)
    postgres.transaction_commit_error = RuntimeError("commit failed")

    with pytest.raises(RuntimeError, match="commit failed"):
        await service.reconcile_project_files()

    assert postgres.rows == original_rows
    assert next(
        row for row in postgres.rows if row["document_id"] == existing["document_id"]
    )["content_hash"] == hashlib.sha256(b"old content").hexdigest()


@pytest.mark.storage
@pytest.mark.no_network
async def test_failed_reconciliation_retries_when_source_metadata_is_unchanged(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.write_bytes("a.md", b"old")
    await service.reconcile_project_files()
    source = filesystem.root / "a.md"
    stat = source.stat()
    filesystem.write_bytes("a.md", b"new", overwrite=True)
    os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    from core.knowledge.documents import file_operations as service_module

    service._reconciliation_run_count = service_module._RECONCILIATION_FULL_HASH_INTERVAL - 1
    postgres.transaction_commit_error = RuntimeError("commit failed")
    with pytest.raises(RuntimeError, match="commit failed"):
        await service.reconcile_project_files()
    postgres.transaction_commit_error = None

    result = await service.reconcile_project_files()

    assert result["changed"] == 1
    assert next(row for row in postgres.rows if row["relative_path"] == "a.md")["content_hash"] == hashlib.sha256(b"new").hexdigest()


@pytest.mark.storage
@pytest.mark.no_network
async def test_periodic_reconciliation_does_not_revert_newer_owned_edit(
    document_harness, monkeypatch
):
    service, postgres = document_harness
    created = await service.create_project_file("notes.md", "original")
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.write_bytes("notes.md", b"external", overwrite=True)
    external_hash = hashlib.sha256(b"external").hexdigest()
    reconcile_started = asyncio.Event()
    release_reconcile = asyncio.Event()
    real_blocking = service._run_blocking
    from core.knowledge.documents import file_operations as service_module

    async def delayed_preview(function, *args, **kwargs):
        result = await real_blocking(function, *args, **kwargs)
        if function is service_module.build_folder_preview and any(
            entry.relative_path == "notes.md" and entry.content_hash == external_hash
            for entry in result.included
        ):
            reconcile_started.set()
            await release_reconcile.wait()
        return result

    monkeypatch.setattr(service, "_run_blocking", delayed_preview)
    reconciling = asyncio.create_task(service.reconcile_project_files())
    await asyncio.wait_for(reconcile_started.wait(), 10)
    edited = await service.update_project_file(
        "notes.md", "owned", expected_content_hash=external_hash
    )
    release_reconcile.set()
    await reconciling

    catalog = next(
        row for row in postgres.rows
        if row["relative_path"] == "notes.md" and row["status"] != "deleted"
    )
    assert created["content_hash"] != edited["content_hash"]
    assert catalog["content_hash"] == edited["content_hash"]


@pytest.mark.storage
@pytest.mark.no_network
async def test_reconciliation_skips_unchanged_bytes_but_keeps_a_full_hash_sweep(
    document_harness,
    monkeypatch,
):
    service, _postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.write_bytes("external.md", b"unchanged")
    reads: list[str] = []
    original_read_bytes = type(filesystem).read_bytes

    def count_read_bytes(instance, relative_path, **kwargs):
        reads.append(relative_path)
        return original_read_bytes(instance, relative_path, **kwargs)

    monkeypatch.setattr(type(filesystem), "read_bytes", count_read_bytes)
    from core.knowledge.documents import file_operations as service_module

    monkeypatch.setattr(service_module, "_RECONCILIATION_FULL_HASH_INTERVAL", 3)

    await service.reconcile_project_files()
    await service.reconcile_project_files()
    await service.reconcile_project_files()

    assert reads == ["external.md", "external.md"]


@pytest.mark.storage
@pytest.mark.no_network
async def test_native_project_file_operations_reconcile_the_document_catalog(
    document_harness,
):
    service, postgres = document_harness

    created = await service.create_project_file("notes/draft.md", "one\n")
    listed = await service.list_project_files(path_prefix="notes")
    updated = await service.update_project_file(
        "notes/draft.md",
        "two\n",
        expected_content_hash=created["content_hash"],
    )
    appended = await service.append_project_file(
        "notes/draft.md",
        "three\n",
        expected_content_hash=updated["content_hash"],
    )
    moved = await service.move_project_file(
        "notes/draft.md",
        "notes/archive.md",
        expected_content_hash=appended["content_hash"],
    )

    assert [entry["relative_path"] for entry in listed] == ["notes/draft.md"]
    assert moved["relative_path"] == "notes/archive.md"
    assert moved["content"] == "two\nthree\n"
    assert await service.create_project_folder("notes/empty") == {
        "relative_path": "notes/empty"
    }

    deleted = await service.delete_project_file(
        "notes/archive.md",
        expected_content_hash=moved["content_hash"],
    )
    assert deleted["deleted"] is True
    assert any(
        row["relative_path"] == "notes/draft.md" and row["status"] == "deleted"
        for row in postgres.rows
    )


@pytest.mark.storage
@pytest.mark.no_network
async def test_move_rejects_an_oversized_source_before_changing_its_path(
    document_harness, monkeypatch
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.write_bytes("source.md", b"12345")
    from core.knowledge.documents import file_operations as service_module

    monkeypatch.setattr(service_module, "MAX_DOCUMENT_SIZE", 4)

    with pytest.raises(ValueError, match="read limit"):
        await service.move_project_file(
            "source.md",
            "moved.md",
            expected_content_hash=hashlib.sha256(b"12345").hexdigest(),
        )

    assert filesystem.read_bytes("source.md") == b"12345"
    with pytest.raises(FileNotFoundError):
        filesystem.read_bytes("moved.md")
    assert postgres.rows == []


@pytest.mark.storage
@pytest.mark.no_network
@pytest.mark.parametrize("operation", ["create", "update", "append", "move", "delete"])
async def test_native_file_mutation_restores_source_when_catalog_commit_fails(
    document_harness, operation
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    existing = None
    if operation != "create":
        existing = await service.create_project_file("source.md", "before")
    original_rows = deepcopy(postgres.rows)
    postgres.transaction_commit_error = RuntimeError("catalog commit failed")

    with pytest.raises(RuntimeError, match="catalog commit failed"):
        if operation == "create":
            await service.create_project_file("new.md", "new")
        elif operation == "update":
            await service.update_project_file(
                "source.md", "after", expected_content_hash=existing["content_hash"]
            )
        elif operation == "append":
            await service.append_project_file(
                "source.md", " after", expected_content_hash=existing["content_hash"]
            )
        elif operation == "move":
            await service.move_project_file(
                "source.md", "moved.md", expected_content_hash=existing["content_hash"]
            )
        else:
            await service.delete_project_file(
                "source.md", expected_content_hash=existing["content_hash"]
            )

    assert postgres.rows == original_rows
    if operation == "create":
        with pytest.raises(FileNotFoundError):
            filesystem.read_bytes("new.md")
    else:
        assert filesystem.read_bytes("source.md") == b"before"
    if operation == "move":
        with pytest.raises(FileNotFoundError):
            filesystem.read_bytes("moved.md")


@pytest.mark.storage
@pytest.mark.no_network
async def test_native_edit_restores_source_when_catalog_work_is_cancelled(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    created = await service.create_project_file("source.md", "before")
    original_rows = deepcopy(postgres.rows)
    postgres.transaction_commit_error = asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await service.update_project_file(
            "source.md", "after", expected_content_hash=created["content_hash"]
        )

    assert filesystem.read_bytes("source.md") == b"before"
    assert postgres.rows == original_rows


@pytest.mark.storage
@pytest.mark.no_network
@pytest.mark.parametrize("operation", ["update", "append", "delete"])
async def test_failed_native_mutation_restores_an_existing_empty_source(
    document_harness, operation
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.ensure_root()
    (filesystem.root / "empty.md").write_bytes(b"")
    postgres.transaction_commit_error = RuntimeError("catalog commit failed")
    empty_hash = hashlib.sha256(b"").hexdigest()

    with pytest.raises(RuntimeError, match="catalog commit failed"):
        if operation == "update":
            await service.update_project_file(
                "empty.md", "replacement", expected_content_hash=empty_hash
            )
        elif operation == "append":
            await service.append_project_file(
                "empty.md", "extra", expected_content_hash=empty_hash
            )
        else:
            await service.delete_project_file(
                "empty.md", expected_content_hash=empty_hash
            )

    assert filesystem.read_bytes("empty.md") == b""
    assert postgres.rows == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_document_delete_restores_source_when_catalog_commit_fails(document_harness):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    document = await service.add_document(content=b"original", original_name="source.md")
    original_rows = deepcopy(postgres.rows)
    postgres.transaction_commit_error = RuntimeError("catalog commit failed")

    with pytest.raises(RuntimeError, match="catalog commit failed"):
        await service.delete_document(document_id=document["document_id"])

    assert filesystem.read_bytes("source.md") == b"original"
    assert postgres.rows == original_rows


@pytest.mark.storage
@pytest.mark.no_network
async def test_document_delete_restores_empty_scanned_source_on_catalog_failure(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.ensure_root()
    (filesystem.root / "empty.md").write_bytes(b"")
    await service.reconcile_project_files()
    document = next(row for row in postgres.rows if row["relative_path"] == "empty.md")
    postgres.transaction_commit_error = RuntimeError("catalog commit failed")

    with pytest.raises(RuntimeError, match="catalog commit failed"):
        await service.delete_document(document_id=document["document_id"])

    assert filesystem.read_bytes("empty.md") == b""
    assert next(row for row in postgres.rows if row["document_id"] == document["document_id"])["status"] == "queued"


@pytest.mark.storage
@pytest.mark.no_network
async def test_concurrent_project_file_edits_reject_stale_hash_and_preserve_catalog(
    document_harness, monkeypatch
):
    service, postgres = document_harness
    created = await service.create_project_file("notes.md", "original")
    filesystem = service._filesystem
    assert filesystem is not None
    service._run_blocking = asyncio.to_thread
    entered_replace = threading.Event()
    release_replace = threading.Event()
    pause_project_replace(
        monkeypatch, filesystem.root, entered_replace, release_replace, once=True
    )
    winner = asyncio.create_task(
        service.update_project_file(
            "notes.md", "winner", expected_content_hash=created["content_hash"]
        )
    )
    try:
        assert await asyncio.to_thread(entered_replace.wait, 10)
        loser = asyncio.create_task(
            service.update_project_file(
                "notes.md", "other", expected_content_hash=created["content_hash"]
            )
        )
        await asyncio.sleep(0.1)
    finally:
        release_replace.set()

    accepted = await winner
    with pytest.raises(ProjectFilesystemConflictError):
        await loser
    catalog = next(
        row for row in postgres.rows
        if row["relative_path"] == "notes.md" and row["status"] != "deleted"
    )
    assert accepted["content"] == "winner"
    assert catalog["content_hash"] == accepted["content_hash"]
    assert filesystem.read_bytes("notes.md") == b"winner"


@pytest.mark.storage
@pytest.mark.no_network
async def test_chained_project_file_edits_do_not_regress_catalog_hash(
    document_harness, monkeypatch
):
    service, postgres = document_harness
    created = await service.create_project_file("notes.md", "original")
    filesystem = service._filesystem
    assert filesystem is not None
    first_reconcile_started = asyncio.Event()
    release_first_reconcile = asyncio.Event()
    real_reconcile = service._reconcile_owned_file_changes

    async def delayed_reconcile(*, upserts, removed_paths=(), lease):
        if upserts.get("notes.md") == b"first edit":
            first_reconcile_started.set()
            await release_first_reconcile.wait()
        await real_reconcile(upserts=upserts, removed_paths=removed_paths, lease=lease)

    monkeypatch.setattr(service, "_reconcile_owned_file_changes", delayed_reconcile)
    first_edit = asyncio.create_task(
        service.update_project_file(
            "notes.md", "first edit", expected_content_hash=created["content_hash"]
        )
    )
    await asyncio.wait_for(first_reconcile_started.wait(), 10)
    second_task = asyncio.create_task(
        service.update_project_file(
            "notes.md", "second edit",
            expected_content_hash=hashlib.sha256(b"first edit").hexdigest(),
        )
    )
    await asyncio.sleep(0.1)
    assert not second_task.done()
    release_first_reconcile.set()
    await first_edit
    second_edit = await second_task

    catalog = next(
        row for row in postgres.rows
        if row["relative_path"] == "notes.md" and row["status"] != "deleted"
    )
    assert second_edit["content_hash"] == catalog["content_hash"]
    assert filesystem.read_bytes("notes.md") == b"second edit"


@pytest.mark.storage
@pytest.mark.no_network
async def test_cancelled_project_file_edit_finishes_file_and_catalog(
    document_harness, monkeypatch
):
    service, postgres = document_harness
    created = await service.create_project_file("notes.md", "original")
    filesystem = service._filesystem
    assert filesystem is not None
    service._run_blocking = asyncio.to_thread
    entered_replace = threading.Event()
    release_replace = threading.Event()
    pause_project_replace(
        monkeypatch, filesystem.root, entered_replace, release_replace, once=False
    )
    operation = asyncio.create_task(
        service.update_project_file(
            "notes.md", "edited", expected_content_hash=created["content_hash"]
        )
    )
    try:
        assert await asyncio.to_thread(entered_replace.wait, 10)
        operation.cancel()
        await asyncio.sleep(0.1)
        assert not operation.done()
    finally:
        release_replace.set()
    with pytest.raises(asyncio.CancelledError):
        await operation

    catalog = next(
        row for row in postgres.rows
        if row["relative_path"] == "notes.md" and row["status"] != "deleted"
    )
    expected_hash = hashlib.sha256(b"edited").hexdigest()
    assert filesystem.read_bytes("notes.md") == b"edited"
    assert catalog["content_hash"] == expected_hash
    followup = await service.update_project_file(
        "notes.md", "next", expected_content_hash=expected_hash
    )
    assert followup["content"] == "next"


@pytest.mark.storage
@pytest.mark.no_network
async def test_document_delete_and_same_path_create_preserve_new_catalog_row(
    document_harness, monkeypatch
):
    service, postgres = document_harness
    original = await service.add_document(content=b"original", original_name="notes.md")
    delete_started = asyncio.Event()
    release_delete = asyncio.Event()
    real_delete = service._writer.delete_document

    async def delayed_delete(*, document_id):
        delete_started.set()
        await release_delete.wait()
        return await real_delete(document_id=document_id)

    monkeypatch.setattr(service._writer, "delete_document", delayed_delete)
    deleting = asyncio.create_task(
        service.delete_document(document_id=original["document_id"])
    )
    await asyncio.wait_for(delete_started.wait(), 10)
    creating = asyncio.create_task(service.create_project_file("notes.md", "replacement"))
    await asyncio.sleep(0.1)
    assert not creating.done()
    release_delete.set()
    await deleting
    created = await creating

    active = [
        row for row in postgres.rows
        if row["relative_path"] == "notes.md" and row["status"] != "deleted"
    ]
    assert created["content"] == "replacement"
    assert len(active) == 1
    assert active[0]["content_hash"] == created["content_hash"]


@pytest.mark.storage
@pytest.mark.no_network
async def test_native_project_file_mutations_do_not_scan_the_project_tree(
    document_harness,
    monkeypatch,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None

    def reject_full_scan(*_args, **_kwargs):
        raise AssertionError("workspace mutation must not scan the project tree")

    monkeypatch.setattr(type(filesystem), "iter_paths", reject_full_scan)

    created = await service.create_project_file("notes.md", "one")
    updated = await service.update_project_file(
        "notes.md",
        "two",
        expected_content_hash=created["content_hash"],
    )
    appended = await service.append_project_file(
        "notes.md",
        " three",
        expected_content_hash=updated["content_hash"],
    )
    await service.move_project_file(
        "notes.md",
        "archive.md",
        expected_content_hash=appended["content_hash"],
    )
    archived = next(
        row
        for row in postgres.rows
        if row["relative_path"] == "archive.md" and row["status"] != "deleted"
    )
    await service.delete_project_file(
        "archive.md",
        expected_content_hash=hashlib.sha256(b"two three").hexdigest(),
    )

    assert archived["status"] == "deleted"


@pytest.mark.storage
@pytest.mark.no_network
async def test_native_file_edits_apply_ancestor_ignore_rules_and_catalog_limits(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    await service.save_scan_settings(
        FolderScanSettings(
            max_document_size_bytes=100,
            max_total_size_bytes=100,
            max_file_count=1,
        )
    )
    filesystem.write_bytes(".gitignore", b"private.md\n")
    accepted = await service.create_project_file("a.md", "accepted")
    ignored = await service.create_project_file("private.md", "ignored")
    over_count = await service.create_project_file("b.md", "over limit")
    too_large = await service.create_project_file("big.md", "x" * 101)

    live_paths = {row["relative_path"] for row in postgres.rows if row["status"] != "deleted"}
    assert live_paths == {"a.md"}
    assert filesystem.read_bytes("private.md") == b"ignored"
    assert filesystem.read_bytes("b.md") == b"over limit"
    # The writer is told what search will not find, and why.
    assert "index_warning" not in accepted
    assert "scan rules" in ignored["index_warning"]
    assert "scan rules" in over_count["index_warning"]
    assert "over the project's 0.0 MB limit" in too_large["index_warning"]


@pytest.mark.storage
@pytest.mark.no_network
async def test_native_edit_uses_same_lexical_quota_winner_as_full_scan(document_harness):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    await service.save_scan_settings(
        FolderScanSettings(
            max_document_size_bytes=10,
            max_total_size_bytes=10,
            max_file_count=5,
        )
    )
    filesystem.write_bytes("a.md", b"aaaaa")
    filesystem.write_bytes("b.md", b"bbbbb")
    await service.reconcile_project_files()
    await service.update_project_file(
        "a.md", "aaaaaa", expected_content_hash=hashlib.sha256(b"aaaaa").hexdigest()
    )

    live = {row["relative_path"] for row in postgres.rows if row["status"] != "deleted"}
    assert live == {"a.md"}
    assert (await service.reconcile_project_files())["changed"] == 0


@pytest.mark.storage
@pytest.mark.no_network
async def test_native_create_uses_same_lexical_count_winner_as_full_scan(document_harness):
    service, postgres = document_harness
    await service.save_scan_settings(
        FolderScanSettings(
            max_document_size_bytes=10,
            max_total_size_bytes=20,
            max_file_count=1,
        )
    )
    await service.create_project_file("b.md", "second")
    await service.create_project_file("a.md", "first")

    live = {row["relative_path"] for row in postgres.rows if row["status"] != "deleted"}
    assert live == {"a.md"}
    assert (await service.reconcile_project_files())["created"] == 0


@pytest.mark.storage
@pytest.mark.no_network
async def test_native_ignore_rule_removal_reconciles_old_catalog_rows(document_harness):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.write_bytes(".gitignore", b"a.md\n")
    filesystem.write_bytes("a.md", b"previously ignored")
    await service.reconcile_project_files()
    assert not any(row["relative_path"] == "a.md" for row in postgres.rows)
    await service.delete_project_file(
        ".gitignore", expected_content_hash=hashlib.sha256(b"a.md\n").hexdigest()
    )
    assert filesystem.read_bytes("a.md") == b"previously ignored"
    assert next(row for row in postgres.rows if row["relative_path"] == "a.md")["status"] == "queued"


@pytest.mark.storage
@pytest.mark.no_network
async def test_list_project_files_only_reads_the_bounded_result_set(
    document_harness,
    monkeypatch,
):
    service, _postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.write_bytes("a.md", b"alpha")
    filesystem.write_bytes("b.md", b"beta")
    filesystem.write_bytes("c.md", b"gamma")
    reads: list[str] = []
    original_read_file = type(filesystem).read_file

    def count_read_file(instance, relative_path, **kwargs):
        reads.append(relative_path)
        return original_read_file(instance, relative_path, **kwargs)

    monkeypatch.setattr(type(filesystem), "read_file", count_read_file)

    listed = await service.list_project_files(limit=1)

    assert [item["relative_path"] for item in listed] == ["a.md"]
    assert reads == ["a.md"]


@pytest.mark.storage
@pytest.mark.no_network
async def test_controlled_context_file_is_hidden_from_workspace_and_document_discovery(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.write_bytes(CONTEXT_FILE_PATH, b"# Project Context\n")

    reconciled = await service.reconcile_project_files()

    assert reconciled == {"created": 0, "changed": 0, "deleted": 0, "excluded": 1}
    assert all(row["relative_path"] != CONTEXT_FILE_PATH for row in postgres.rows)
    assert CONTEXT_FILE_PATH not in {
        row["relative_path"] for row in await service.list_project_files()
    }
    with pytest.raises(PermissionError, match="controlled Context importer"):
        await service.read_project_file(CONTEXT_FILE_PATH)
    with pytest.raises(PermissionError, match="controlled Context importer"):
        await service.add_document(
            content=b"# Project Context\n",
            original_name=CONTEXT_FILE_PATH,
        )


@pytest.mark.storage
@pytest.mark.no_network
async def test_indexer_reconciles_project_files_when_the_runtime_starts(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.write_bytes("startup.md", b"discover this at startup")

    await service.indexer.start()
    try:
        assert any(row["relative_path"] == "startup.md" for row in postgres.rows)
        assert service.indexer._reconciliation_task is not None
    finally:
        await service.indexer.shutdown()


@pytest.mark.storage
@pytest.mark.no_network
async def test_document_listing_is_scoped_to_the_active_project(tmp_path):
    postgres = MemoryPostgres()
    embedding = FakeEmbeddingService()
    filesystem_factory = ProjectFilesystemFactory(tmp_path / "projects")
    project_one = DocumentService(
        "project-1",
        postgres,
        embedding,
        filesystem_factory=filesystem_factory,
        blocking_runner=run_inline,
    )
    project_two = DocumentService(
        "project-2",
        postgres,
        embedding,
        readable_project_ids=["project-1", "project-2"],
        filesystem_factory=filesystem_factory,
        blocking_runner=run_inline,
    )

    project_file = await project_one.add_document(
        content=b"project",
        original_name="project.md",
    )
    second_project_one_file = await project_one.add_document(
        content=b"one",
        original_name="one.md",
    )
    await project_one.add_document(
        content=b"two",
        original_name="two.md",
    )
    await project_two.add_document(
        content=b"other project",
        original_name="other.md",
    )

    visible = await project_one.list_documents()

    assert {row["document_id"] for row in visible} == {
        project_file["document_id"],
        second_project_one_file["document_id"],
        next(row["document_id"] for row in postgres.rows if row["original_name"] == "two.md"),
    }
    assert all(row["project_id"] == "project-1" for row in visible)
    assert all("storage_key" not in row for row in visible)


@pytest.mark.storage
@pytest.mark.no_network
async def test_repeated_uploads_reject_a_live_path_collision(document_harness):
    service, postgres = document_harness

    first = await service.add_document(
        content=b"same",
        original_name="notes.md",
        relative_path="docs/notes.md",
    )
    with pytest.raises(FileExistsError, match="already exists"):
        await service.add_document(
            content=b"same",
            original_name="notes.md",
            relative_path="docs/notes.md",
        )

    assert first["content_hash"] == hashlib.sha256(b"same").hexdigest()
    assert len(postgres.rows) == 1


@pytest.mark.storage
@pytest.mark.no_network
@pytest.mark.parametrize(
    "relative_path",
    [
        "../secret.txt",
        "docs/../../secret.txt",
        "/absolute/path.txt",
        r"C:\absolute\path.txt",
        "\x00bad.txt",
    ],
)
async def test_add_document_rejects_unsafe_relative_paths(
    document_harness, relative_path
):
    service, postgres = document_harness

    with pytest.raises(ValueError):
        await service.add_document(
            content=b"alpha",
            original_name="notes.md",
            relative_path=relative_path,
        )

    assert postgres.rows == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_add_document_rejects_invalid_content_scope_and_size(
    monkeypatch, document_harness
):
    service, postgres = document_harness

    with pytest.raises(ValueError, match="must not be empty"):
        await service.add_document(content=b"", original_name="notes.md")
    with pytest.raises(ValueError, match="Unsupported file type"):
        await service.add_document(content=b"data", original_name="video.mp4")
    with pytest.raises(ValueError, match="Unsupported file type"):
        await service.add_document(content=b"data", original_name="archive.zip")

    monkeypatch.setattr(service, "_document_upload_limit", 3)
    with pytest.raises(ValueError, match="configured upload size limit"):
        await service.add_document(content=b"four", original_name="notes.md")

    assert postgres.rows == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_list_documents_normalizes_database_timestamps(document_harness):
    service, postgres = document_harness
    timestamp = datetime(2026, 1, 2, 3, 4, tzinfo=timezone.utc)
    postgres.rows.append(
        {
            "document_id": "a785ecfe-b738-4a43-9e6d-bbdc3f831b20",
            "project_id": "project-1",
            "original_name": "notes.md",
            "relative_path": "notes.md",
            "extension": ".md",
            "size_bytes": 5,
            "content_hash": "hash",
            "status": "queued",
            "created_at": timestamp,
            "updated_at": timestamp,
            "chunk_count": 0,
        }
    )

    files = await service.list_documents()

    assert files[0]["created_at"] == timestamp.isoformat()
    assert files[0]["updated_at"] == timestamp.isoformat()
    assert "storage_key" not in files[0]


@pytest.mark.storage
@pytest.mark.no_network
async def test_get_document_info_resolves_visible_document_without_storage_key(
    document_harness,
):
    service, _ = document_harness
    uploaded = await service.add_document(
        content=b"alpha\nbeta",
        original_name="notes.txt",
        relative_path="docs/notes.txt",
    )

    info = await service.get_document_info(document_id=uploaded["document_id"])

    assert info["document_id"] == uploaded["document_id"]
    assert info["relative_path"] == "docs/notes.txt"
    assert info["status"] == "queued"
    assert "storage_key" not in info


@pytest.mark.storage
@pytest.mark.no_network
async def test_get_document_info_enforces_reference_rules(tmp_path):
    postgres = MemoryPostgres()
    embedding = FakeEmbeddingService()
    service = DocumentService(
        "project-1",
        postgres,
        embedding,
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
        blocking_runner=run_inline,
    )
    uploaded = await service.add_document(
        content=b"private",
        original_name="private.txt",
    )

    with pytest.raises(ValueError, match="exactly one"):
        await service.get_document_info()
    with pytest.raises(ValueError, match="exactly one"):
        await service.get_document_info(
            document_id=uploaded["document_id"],
            relative_path="private.txt",
        )
    info = await service.get_document_info(
        document_id=uploaded["document_id"],
    )
    assert info["document_id"] == uploaded["document_id"]


@pytest.mark.storage
@pytest.mark.no_network
async def test_relative_path_lookup_is_unambiguous_within_the_project_tree(
    document_harness,
):
    service, _ = document_harness
    first = await service.add_document(
        content=b"first",
        original_name="notes.txt",
        relative_path="docs/notes.txt",
    )
    second = await service.add_document(
        content=b"second",
        original_name="notes.txt",
        relative_path="archive/notes.txt",
    )

    assert (await service.get_document_info(relative_path="docs/notes.txt"))["document_id"] == first["document_id"]
    assert (await service.get_document_info(relative_path="archive/notes.txt"))["document_id"] == second["document_id"]


@pytest.mark.storage
@pytest.mark.no_network
async def test_read_document_returns_bounded_numbered_lines(document_harness):
    service, _ = document_harness
    uploaded = await service.add_document(
        content=b"first\nsecond\nthird\nfourth",
        original_name="notes.txt",
    )
    await service.index_document(document_id=uploaded["document_id"])

    result = await service.read_document(
        document_id=uploaded["document_id"],
        start_line=2,
        end_line=3,
    )

    assert result["content"] == "2: second\n3: third"
    assert result["document_name"] == "notes.txt"
    assert result["chunk_index"] == "lines:2-3"
    assert result["start_line"] == 2
    assert result["end_line"] == 3
    assert result["total_lines"] == 4
    assert result["truncated"] is True
    assert "storage_key" not in result


@pytest.mark.storage
@pytest.mark.no_network
async def test_document_selection_resolves_current_server_canonical_code_passage(
    document_harness,
):
    service, _ = document_harness
    uploaded = await service.add_document(
        content=b"one\ndef useful():\n    return 42\n",
        original_name="notes.py",
    )
    indexed = await service.index_document(document_id=uploaded["document_id"])

    selection = await service.resolve_document_selection(
        document_id=uploaded["document_id"],
        selection=DocumentSelection(
            content_hash=uploaded["content_hash"],
            parse_snapshot_id=indexed["current_snapshot_id"],
            locator={
                "kind": "code_lines",
                "start_line": 2,
                "end_line": 3,
                "symbol_name": "client-must-not-control-this",
            },
        ),
    )

    assert selection["content"] == "2: def useful():\n3:     return 42"
    assert selection["locator"] == {
        "kind": "code_lines",
        "start_line": 2,
        "end_line": 3,
    }


@pytest.mark.storage
@pytest.mark.no_network
async def test_document_selection_rejects_stale_or_incompatible_coordinates(
    document_harness,
):
    service, _ = document_harness
    uploaded = await service.add_document(
        content=b"first\nsecond\nthird",
        original_name="notes.txt",
    )
    indexed = await service.index_document(document_id=uploaded["document_id"])

    with pytest.raises(ValueError, match="stale"):
        await service.resolve_document_selection(
            document_id=uploaded["document_id"],
            selection=DocumentSelection(
                content_hash="a" * 64,
                parse_snapshot_id=indexed["current_snapshot_id"],
                locator={"kind": "text_lines", "start_line": 1, "end_line": 1},
            ),
        )
    with pytest.raises(ValueError, match="Code line selections"):
        await service.resolve_document_selection(
            document_id=uploaded["document_id"],
            selection=DocumentSelection(
                content_hash=uploaded["content_hash"],
                parse_snapshot_id=indexed["current_snapshot_id"],
                locator={"kind": "code_lines", "start_line": 1, "end_line": 1},
            ),
        )
    with pytest.raises(ValueError, match="outside the current document range"):
        await service.resolve_document_selection(
            document_id=uploaded["document_id"],
            selection=DocumentSelection(
                content_hash=uploaded["content_hash"],
                parse_snapshot_id=indexed["current_snapshot_id"],
                locator={"kind": "text_lines", "start_line": 2, "end_line": 4},
            ),
        )


@pytest.mark.storage
@pytest.mark.no_network
async def test_read_document_uses_persisted_parse_snapshot_after_index(
    monkeypatch,
    document_harness,
):
    service, postgres = document_harness

    uploaded = await service.add_document(
        content=b"first\nsecond\nthird",
        original_name="notes.txt",
    )
    await service.index_document(document_id=uploaded["document_id"])

    snapshot_id = postgres.rows[0]["current_snapshot_id"]
    assert (
        postgres.parse_snapshots[snapshot_id]["snapshot"]["text"]
        == "first\nsecond\nthird"
    )

    def fail_if_source_is_read(*args, **kwargs):
        raise AssertionError("read_document read or reparsed the original document")

    monkeypatch.setattr(
        service._filesystem,
        "read_bytes",
        fail_if_source_is_read,
    )
    result = await service.read_document(
        document_id=uploaded["document_id"],
        start_line=2,
        end_line=2,
    )

    assert result["content"] == "2: second"


@pytest.mark.storage
@pytest.mark.no_network
async def test_read_document_validates_ranges_and_character_limit(
    monkeypatch, document_harness
):
    service, _ = document_harness
    uploaded = await service.add_document(
        content=b"0123456789\nsecond",
        original_name="notes.txt",
    )
    await service.index_document(document_id=uploaded["document_id"])

    with pytest.raises(ValueError, match="positive integer"):
        await service.read_document(document_id=uploaded["document_id"], start_line=0)
    with pytest.raises(ValueError, match="at least start_line"):
        await service.read_document(
            document_id=uploaded["document_id"],
            start_line=2,
            end_line=1,
        )
    with pytest.raises(ValueError, match="limited to 200 lines"):
        await service.read_document(
            document_id=uploaded["document_id"],
            start_line=1,
            end_line=201,
        )
    with pytest.raises(ValueError, match="exceeds document length"):
        await service.read_document(document_id=uploaded["document_id"], start_line=3)

    monkeypatch.setattr(
        "core.knowledge.documents.service.MAX_READ_CHARACTERS",
        8,
    )
    result = await service.read_document(
        document_id=uploaded["document_id"], end_line=1
    )
    assert result["content"] == "1: 01234"
    assert result["truncated"] is True

    # Line 1 fits but line 2 does not: only line 1 is claimed.
    monkeypatch.setattr(
        "core.knowledge.documents.service.MAX_READ_CHARACTERS",
        20,
    )
    result = await service.read_document(document_id=uploaded["document_id"])
    assert result["content"] == "1: 0123456789"
    assert result["end_line"] == 1 and result["locator"]["end_line"] == 1
    assert result["chunk_index"] == "lines:1-1"
    assert result["truncated"] is True


@pytest.mark.storage
@pytest.mark.no_network
async def test_delete_document_tombstones_metadata_and_removes_chunks_and_bytes(
    monkeypatch, document_harness
):
    service, postgres = document_harness

    class OneChunkSplitter:
        def __init__(self, **kwargs):
            pass

        def split_text(self, text):
            return [text]

    monkeypatch.setattr(splitting_module, "SentenceSplitter", OneChunkSplitter)
    first = await service.add_document(
        content=b"same content",
        original_name="notes.txt",
    )
    second = await service.add_document(
        content=b"same content",
        original_name="copy.txt",
        relative_path="archive/copy.txt",
    )
    await service.index_document(document_id=first["document_id"])

    deleted = await service.delete_document(document_id=first["document_id"])

    assert deleted["document_id"] == first["document_id"]
    assert deleted["deleted"] is True
    assert "storage_key" not in deleted
    assert not service._filesystem.root.joinpath("notes.txt").exists()
    assert service._filesystem.read_bytes("archive/copy.txt") == b"same content"
    tombstone = next(
        row for row in postgres.rows if row["document_id"] == first["document_id"]
    )
    assert tombstone["status"] == "deleted"
    assert tombstone["deleted_at"]
    assert tombstone["content_hash"] == first["content_hash"]
    assert second["document_id"] in [row["document_id"] for row in postgres.rows]
    assert all(
        chunk["document_id"] != first["document_id"] for chunk in postgres.chunks
    )


@pytest.mark.storage
@pytest.mark.no_network
async def test_delete_document_enforces_project_ownership(tmp_path):
    postgres = MemoryPostgres()
    embedding = FakeEmbeddingService()
    filesystem_factory = ProjectFilesystemFactory(tmp_path / "projects")
    project_one = DocumentService(
        "project-1",
        postgres,
        embedding,
        filesystem_factory=filesystem_factory,
        blocking_runner=run_inline,
    )
    project_two = DocumentService(
        "project-2",
        postgres,
        embedding,
        filesystem_factory=filesystem_factory,
        blocking_runner=run_inline,
    )
    uploaded = await project_one.add_document(
        content=b"private",
        original_name="private.txt",
    )

    with pytest.raises(FileNotFoundError, match="Document not found"):
        await project_two.delete_document(
            document_id=uploaded["document_id"],
        )

    assert len(postgres.rows) == 1
    assert project_one._filesystem.read_bytes("private.txt") == b"private"
    assert postgres.rows[0]["status"] != "deleted"
    deleted = await project_one.delete_document(
        document_id=uploaded["document_id"],
    )
    assert deleted["deleted"] is True
    assert postgres.rows[0]["status"] == "deleted"


@pytest.mark.storage
@pytest.mark.no_network
async def test_reupload_after_delete_creates_a_new_independent_document(
    document_harness,
):
    service, postgres = document_harness
    original = await service.add_document(
        content=b"first version",
        original_name="notes.txt",
    )
    await service.delete_document(document_id=original["document_id"])

    replacement = await service.add_document(
        content=b"second version",
        original_name="notes.txt",
    )
    assert replacement["document_id"] != original["document_id"]
    assert replacement["status"] == "queued"
    assert len(postgres.rows) == 2


@pytest.mark.storage
@pytest.mark.no_network
async def test_indexer_recovery_requeues_interrupted_document_indexing(document_harness):
    service, postgres = document_harness
    await service.add_document(
        content=b"alpha beta gamma",
        original_name="notes.md",
    )
    postgres.rows[0]["status"] = "indexing"

    recovered = await service.indexer.recover_pending_indexes()

    assert recovered == 1
    assert postgres.rows[0]["status"] == "indexed"
    assert service.indexer.indexing_snapshot()["last_recovery_requeued"] == 1


@pytest.mark.storage
@pytest.mark.no_network
async def test_indexer_drain_recovers_after_one_database_read_failure(
    document_harness, monkeypatch,
):
    service, postgres = document_harness
    uploaded = await service.add_document(content=b"recover me", original_name="notes.md")
    reader = service.indexer._reader
    original_list = reader.list_documents_for_index_recovery
    failed_once = asyncio.Event()

    async def list_after_outage(*, due_at, limit):
        if not failed_once.is_set():
            failed_once.set()
            raise ConnectionError("temporary database outage")
        return await original_list(due_at=due_at, limit=limit)

    monkeypatch.setattr(reader, "list_documents_for_index_recovery", list_after_outage)
    service.indexer._started = True
    try:
        service.indexer.wake_pending_indexes()
        await asyncio.wait_for(failed_once.wait(), timeout=1)
        for _ in range(200):
            if postgres.rows[0]["status"] == "indexed":
                break
            await asyncio.sleep(0.01)
        assert postgres.rows[0]["document_id"] == uploaded["document_id"]
        assert postgres.rows[0]["status"] == "indexed"
    finally:
        await service.indexer.shutdown()


@pytest.mark.storage
@pytest.mark.no_network
async def test_indexer_admission_continues_after_one_document_fails(
    document_harness, monkeypatch
):
    service, _ = document_harness
    attempted = []

    async def pending_documents(*, due_at, limit):
        assert due_at
        assert limit == 2
        return [{"document_id": "failed"}, {"document_id": "accepted"}]

    async def schedule(*, document_id):
        attempted.append(document_id)
        if document_id == "failed":
            raise RuntimeError("durable failure already recorded")

    monkeypatch.setattr(
        service.indexer._reader,
        "list_documents_for_index_recovery",
        pending_documents,
    )
    monkeypatch.setattr(service.indexer, "schedule_document_index", schedule)

    submitted = await service.indexer._admit_durable_work(2)

    assert submitted == 2
    assert attempted == ["failed", "accepted"]


@pytest.mark.storage
@pytest.mark.no_network
async def test_reindex_document_publishes_a_fresh_snapshot(document_harness):
    service, postgres = document_harness
    uploaded = await service.add_document(
        content=b"alpha beta gamma",
        original_name="notes.md",
    )
    first = await service.index_document(document_id=uploaded["document_id"])

    second = await service.reindex_document(document_id=uploaded["document_id"])

    assert second["status"] == "indexed"
    assert second["current_snapshot_id"] != first["current_snapshot_id"]
    assert len(postgres.parse_snapshots) == 2


@pytest.mark.storage
@pytest.mark.no_network
async def test_linked_readable_document_cannot_be_indexed_by_another_project(tmp_path):
    postgres = MemoryPostgres()
    embedding = FakeEmbeddingService()
    filesystem_factory = ProjectFilesystemFactory(tmp_path / "projects")
    owner = DocumentService(
        "project-2", postgres, embedding,
        filesystem_factory=filesystem_factory,
        blocking_runner=run_inline,
    )
    reader = DocumentService(
        "project-1", postgres, embedding,
        readable_project_ids=["project-1", "project-2"],
        filesystem_factory=filesystem_factory,
        blocking_runner=run_inline,
    )
    foreign = await owner.add_document(content=b"source", original_name="source.md")
    assert (await reader.get_document_info(document_id=foreign["document_id"]))["project_id"] == "project-2"
    transactions = postgres.transaction_count

    with pytest.raises(FileNotFoundError, match="Document not found"):
        await reader.reindex_document(document_id=foreign["document_id"])
    with pytest.raises(FileNotFoundError, match="Document not found"):
        await reader.schedule_document_index(document_id=foreign["document_id"])

    assert postgres.transaction_count == transactions
    assert next(row for row in postgres.rows if row["document_id"] == foreign["document_id"])["status"] == "queued"


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (ToolExecutionError("document", "temporary", retryable=True), ("transient_dependency", True)),
        (ToolExecutionError("document", "invalid", retryable=False), ("invalid_content", False)),
        (TimeoutError(), ("transient_dependency", True)),
        # A file missing mid-move or locked by another program is retried.
        (FileNotFoundError("Document content is missing"), ("transient_dependency", True)),
        (PermissionError("in use"), ("transient_dependency", True)),
        (ValueError("bad document"), ("invalid_content", False)),
    ],
)
def test_index_failure_classification_controls_durable_retry(error, expected):
    from core.knowledge.documents.indexer import DocumentIndexer

    assert DocumentIndexer._classify_index_failure(error) == expected


@pytest.mark.storage
@pytest.mark.no_network
async def test_read_document_rejects_missing_or_invalid_parse_snapshots(document_harness):
    service, postgres = document_harness
    uploaded = await service.add_document(content=b"alpha", original_name="notes.txt")

    with pytest.raises(RuntimeError, match="has not been indexed"):
        await service.read_document(document_id=uploaded["document_id"])

    indexed = await service.index_document(document_id=uploaded["document_id"])
    postgres.parse_snapshots[indexed["current_snapshot_id"]]["snapshot"] = {"text": 7}
    with pytest.raises(RuntimeError, match="snapshot is invalid"):
        await service.read_document(document_id=uploaded["document_id"])


@pytest.mark.storage
@pytest.mark.no_network
async def test_read_document_rejects_page_selection_for_text_files(document_harness):
    service, _ = document_harness
    uploaded = await service.add_document(content=b"alpha", original_name="notes.txt")
    await service.index_document(document_id=uploaded["document_id"])

    with pytest.raises(ValueError, match="only supported for PDF"):
        await service.read_document(document_id=uploaded["document_id"], page_number=1)


@pytest.mark.unit
@pytest.mark.no_network
def test_snapshot_page_requires_page_data_and_a_readable_requested_page():
    with pytest.raises(ValueError, match="no page data"):
        DocumentService._snapshot_page({}, 1)
    with pytest.raises(ValueError, match="exceeds document page count"):
        DocumentService._snapshot_page(
            {"pages": [{"page_number": 1, "text": "first"}]},
            2,
        )


@pytest.mark.storage
@pytest.mark.no_network
async def test_indexer_start_drains_more_than_one_recovery_batch(document_harness):
    service, postgres = document_harness
    for index in range(17):
        await service.add_document(
            content=f"document {index}".encode(),
            original_name=f"notes-{index}.md",
        )

    await service.indexer.start()
    for _ in range(100):
        if {row["status"] for row in postgres.rows} == {"indexed"}:
            break
        await asyncio.sleep(0.01)

    assert {row["status"] for row in postgres.rows} == {"indexed"}
    await service.indexer.shutdown()


@pytest.mark.storage
@pytest.mark.no_network
async def test_indexer_retries_document_admission_after_temporary_rejection(
    document_harness,
):
    class RejectOnceBackgroundWork:
        def __init__(self):
            self.calls = 0
            self.admitted = asyncio.Event()

        async def submit(self, project_id, operation, *, name, coalesce_key):
            self.calls += 1
            if self.calls == 1:
                raise BackgroundWorkRejected(
                    project_id=project_id,
                    name=name,
                    reason="global_queue_full",
                    limit=1,
                    queued=1,
                )
            self.admitted.set()
            return await operation()

    service, postgres = document_harness
    background_work = RejectOnceBackgroundWork()
    service.indexer._background_work = background_work
    service.indexer.update_policy(DocumentIndexPolicy.capture(inline_index_max_bytes=1))
    await service.indexer.start()
    document = await service.add_document(
        content=b"this document must be admitted in the background",
        original_name="notes.md",
    )

    await service.schedule_document_index(document_id=document["document_id"])
    await asyncio.wait_for(background_work.admitted.wait(), timeout=5)
    for _ in range(100):
        if postgres.rows[0]["status"] == "indexed":
            break
        await asyncio.sleep(0.01)

    assert background_work.calls >= 2
    assert postgres.rows[0]["status"] == "indexed"
    await service.indexer.shutdown()


@pytest.mark.storage
@pytest.mark.no_network
async def test_delete_document_rejects_empty_or_inaccessible_ids(document_harness):
    service, postgres = document_harness

    with pytest.raises(ValueError, match="must not be empty"):
        await service.delete_document(document_id=" ")
    with pytest.raises(FileNotFoundError, match="Document not found"):
        await service.delete_document(
            document_id="a785ecfe-b738-4a43-9e6d-bbdc3f831b20"
        )

    assert postgres.rows == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_document_service_search_remains_empty(document_harness):
    service, _ = document_harness

    assert await service.search("alpha") == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_document_service_search_embeds_query_with_project_scope(
    document_harness,
):
    service, postgres = document_harness
    document_id = UUID("a785ecfe-b738-4a43-9e6d-bbdc3f831b20")
    postgres.search_results = [
        {
            "document_id": document_id,
            "original_name": "notes.md",
            "relative_path": "docs/notes.md",
            "chunk_index": 2,
            "content": "Relevant content",
            "score": Decimal("0.875"),
        }
    ]

    results = await service.search(
        "  alpha question  ",
        n_results=3,
    )

    assert service._embedding.single_calls == ["alpha question"]
    assert results == [
        {
            "document_id": str(document_id),
            "document_name": "notes.md",
            "original_name": "notes.md",
            "relative_path": "docs/notes.md",
            "chunk_index": 2,
            "content": "Relevant content",
            "score": 0.875,
        }
    ]
    _, sql, params = postgres.calls[-1]
    assert "pd.project_id = ANY(%s)" in sql
    assert "pd.status <> 'deleted'" in sql
    assert "pd.current_snapshot_id IS NOT NULL" in sql
    assert "dc.snapshot_id = pd.current_snapshot_id" in sql
    assert "websearch_to_tsquery('simple', %s)" in sql
    assert "ts_rank_cd(vc.search_vector, sq.terms)" in sql
    assert "1.0 / (60 + sc.semantic_rank)" in sql
    assert params[0:3] == (
        "alpha question",
        json.dumps([0.1] * 768),
        ["project-1"],
    )
    assert params[-1] == 3


@pytest.mark.storage
@pytest.mark.no_network
async def test_document_search_exposes_stored_layout_region_as_locator(document_harness):
    service, postgres = document_harness
    locator = {
        "kind": "layout_region",
        "page": 2,
        "element_type": "table",
    }
    postgres.search_results = [
        {
            "document_id": UUID("a785ecfe-b738-4a43-9e6d-bbdc3f831b20"),
            "snapshot_id": UUID("b785ecfe-b738-4a43-9e6d-bbdc3f831b20"),
            "original_name": "report.pdf",
            "content": "table contents",
            "score": Decimal("0.9"),
            "layout_region": json.dumps(locator),
        }
    ]

    results = await service.search("table")

    assert results[0]["locator"] == locator
    assert results[0]["snapshot_id"] == "b785ecfe-b738-4a43-9e6d-bbdc3f831b20"


@pytest.mark.storage
@pytest.mark.no_network
async def test_document_service_optionally_reranks_hybrid_candidates():
    postgres = MemoryPostgres()
    embedding = FakeEmbeddingService()

    async def run_inline(function, *args, **kwargs):
        return function(*args, **kwargs)

    service = DocumentService(
        project_id="project-1",
        postgres_client=postgres,
        embedding_service=embedding,
        blocking_runner=run_inline,
        document_rerank_enabled=True,
        document_rerank_candidates=3,
    )
    postgres.search_results = [
        {
            "document_id": UUID(f"a785ecfe-b738-4a43-9e6d-bbdc3f831b2{index}"),
            "original_name": f"file-{index}.py",
            "relative_path": f"src/file-{index}.py",
            "chunk_index": 0,
            "content": f"candidate {index}",
            "symbol_name": "target" if index == 1 else None,
            "score": Decimal("0.5"),
        }
        for index in range(3)
    ]

    results = await service.search("target", n_results=2)

    assert [result["content"] for result in results] == [
        "candidate 2",
        "candidate 1",
    ]
    assert embedding.rerank_calls == [
        (
            "target",
            [
                "File: src/file-0.py\ncandidate 0",
                "File: src/file-1.py\nSymbol: target\ncandidate 1",
                "File: src/file-2.py\ncandidate 2",
            ],
        )
    ]
    assert postgres.calls[-1][2][-1] == 3


@pytest.mark.storage
@pytest.mark.no_network
async def test_document_service_search_applies_document_filter(document_harness):
    service, postgres = document_harness

    await service.search(
        "alpha",
        document_filter="a785ecfe-b738-4a43-9e6d-bbdc3f831b20",
    )

    _, sql, params = postgres.calls[-1]
    assert "AND pd.document_id = %s" in sql
    assert params[3] == "a785ecfe-b738-4a43-9e6d-bbdc3f831b20"


@pytest.mark.storage
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("query", "n_results", "error"),
    [
        ("", 5, "query must not be empty"),
        ("   ", 5, "query must not be empty"),
        ("alpha", 0, "between 1 and 50"),
        ("alpha", 51, "between 1 and 50"),
        ("alpha", True, "between 1 and 50"),
    ],
)
async def test_document_service_search_validates_inputs(
    document_harness, query, n_results, error
):
    service, postgres = document_harness

    with pytest.raises(ValueError, match=error):
        await service.search(query, n_results=n_results)

    assert service._embedding.single_calls == []
    assert not any(
        method == "fetch_all"
        and "FROM public.document_chunks AS dc" in sql
        and "JOIN public.project_documents AS pd" in sql
        for method, sql, _ in postgres.calls
    )


@pytest.mark.storage
@pytest.mark.no_network
async def test_document_service_search_validates_embedding_dimension(document_harness):
    service, postgres = document_harness
    service._embedding.single_embedding = [0.1] * 3

    with pytest.raises(ValueError, match="exactly 768 dimensions"):
        await service.search("alpha")

    assert not any(
        method == "fetch_all"
        and "FROM public.document_chunks AS dc" in sql
        and "JOIN public.project_documents AS pd" in sql
        for method, sql, _ in postgres.calls
    )


@pytest.mark.storage
@pytest.mark.no_network
async def test_index_document_extracts_utf8_bom_and_persists_chunks(document_harness):
    service, postgres = document_harness
    uploaded = await service.add_document(
        content=b"\xef\xbb\xbfAlpha beta gamma.",
        original_name="notes.md",
    )

    indexed = await service.index_document(document_id=uploaded["document_id"])

    assert indexed["status"] == "indexed"
    assert indexed["indexed_at"] is not None
    assert indexed["error_message"] is None
    assert indexed["chunk_count"] == 1
    assert postgres.chunks[0]["chunk_index"] == 0
    assert postgres.chunks[0]["content"] == "Alpha beta gamma."
    assert service._embedding.calls == [["Alpha beta gamma."]]


@pytest.mark.storage
@pytest.mark.no_network
async def test_index_document_embeds_every_part_of_an_overlong_chunk(document_harness):
    service, postgres = document_harness
    source = ("dense source " * 30).encode("utf-8")
    uploaded = await service.add_document(content=source, original_name="dense.md")
    encoded_parts = []

    def split_for_embedding(value):
        return [value[index : index + 80] for index in range(0, len(value), 80)]

    async def encode_parts(values):
        assert all(len(value) <= 80 for value in values)
        encoded_parts.extend(values)
        return [
            [float(index + 1), 1.0] + [0.0] * 766
            for index, _ in enumerate(values)
        ]

    service._embedding.split_for_embedding = split_for_embedding
    service._embedding.encode = encode_parts
    indexed = await service.index_document(document_id=uploaded["document_id"])

    assert indexed["status"] == "indexed"
    assert indexed["chunk_count"] == 1
    assert "".join(encoded_parts) == postgres.chunks[0]["content"]
    vector = json.loads(postgres.chunks[0]["embedding"])
    assert len(vector) == 768
    assert math.isclose(math.sqrt(sum(value * value for value in vector)), 1.0)


@pytest.mark.storage
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("parts", "message"),
    [
        ([], "part budget"),
        (["s"] * 65, "part budget"),
        (["different"], "lost source text"),
    ],
)
async def test_document_embedding_rejects_invalid_text_parts(
    document_harness, parts, message
):
    service, _ = document_harness
    service._embedding.split_for_embedding = lambda _value: parts

    with pytest.raises(ValueError, match=message):
        await service.indexer._encode_embeddings(
            ["source"], policy=DocumentIndexPolicy.capture()
        )
    assert service._embedding.calls == []


@pytest.mark.storage
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("vectors", "message"),
    [
        ([[1.0], [1.0, 2.0]], "inconsistent dimensions"),
        ([[0.0, 0.0], [1.0, 0.0]], "require finite vectors"),
        ([[1.0, 0.0], [-1.0, 0.0]], "cannot be pooled"),
    ],
)
async def test_document_embedding_rejects_unusable_part_vectors(
    document_harness, vectors, message
):
    service, _ = document_harness
    service._embedding.split_for_embedding = lambda _value: ["a", "b"]
    service._embedding.embeddings = vectors

    with pytest.raises(DependencyError, match=message):
        await service.indexer._encode_embeddings(
            ["ab"], policy=DocumentIndexPolicy.capture()
        )


@pytest.mark.storage
@pytest.mark.no_network
async def test_index_document_preserves_code_location_metadata(document_harness):
    service, postgres = document_harness
    uploaded = await service.add_document(
        content=(
            b"import os\n\n"
            b"def build_index(path):\n"
            b"    return path\n\n"
            b"class Searcher:\n"
            b"    pass\n"
        ),
        original_name="indexer.py",
        relative_path="src/indexer.py",
    )

    indexed = await service.index_document(document_id=uploaded["document_id"])

    assert indexed["chunk_count"] == 3
    assert [
        (
            chunk["relative_path"],
            chunk["language"],
            chunk["chunk_kind"],
            chunk["symbol_name"],
            chunk["start_line"],
            chunk["end_line"],
        )
        for chunk in postgres.chunks
    ] == [
        ("src/indexer.py", "python", "code", None, 1, 2),
        ("src/indexer.py", "python", "code", "build_index", 3, 5),
        ("src/indexer.py", "python", "code", "Searcher", 6, 7),
    ]
    assert service._embedding.calls == [
        [
            "File: src/indexer.py\nLanguage: python\n\nimport os",
            "File: src/indexer.py\nLanguage: python\nSymbol: build_index\n\ndef build_index(path):\n    return path",
            "File: src/indexer.py\nLanguage: python\nSymbol: Searcher\n\nclass Searcher:\n    pass",
        ]
    ]


@pytest.mark.storage
@pytest.mark.no_network
async def test_index_document_uses_its_captured_embedding_batch_policy(
    document_harness,
):
    service, _ = document_harness
    uploaded = await service.add_document(
        content=(
            b"import os\n\n"
            b"def build_index(path):\n"
            b"    return path\n\n"
            b"class Searcher:\n"
            b"    pass\n"
        ),
        original_name="indexer.py",
    )
    policy = DocumentIndexPolicy.capture(embedding_chunk_batch_size=1)

    await service.index_document(
        document_id=uploaded["document_id"],
        policy=policy,
    )

    assert len(service._embedding.calls) == 3
    assert all(len(call) == 1 for call in service._embedding.calls)


@pytest.mark.storage
@pytest.mark.no_network
async def test_malformed_later_embedding_batch_does_not_publish_partial_index(
    document_harness,
):
    service, postgres = document_harness
    uploaded = await service.add_document(
        content=(
            b"import os\n\n"
            b"def build_index(path):\n"
            b"    return path\n\n"
            b"class Searcher:\n"
            b"    pass\n"
        ),
        original_name="indexer.py",
    )
    policy = DocumentIndexPolicy.capture(
        embedding_chunk_batch_size=1, max_attempts=1
    )
    calls = 0

    async def encode(values):
        nonlocal calls
        calls += 1
        return [[0.1] * 768] if calls == 1 else None

    service._embedding.encode = encode

    with pytest.raises(RuntimeError, match="malformed batch"):
        await service.index_document(document_id=uploaded["document_id"], policy=policy)

    assert calls == 2
    assert postgres.rows[0]["last_index_failure_kind"] == "transient_dependency"
    assert postgres.rows[0]["next_index_retry_at"] is None
    assert postgres.parse_snapshots == {}
    assert postgres.chunks == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_cancelled_document_index_releases_its_durable_claim(document_harness):
    service, postgres = document_harness
    uploaded = await service.add_document(content=b"alpha", original_name="notes.md")
    started = asyncio.Event()

    async def wait_for_cancellation(*_args, **_kwargs):
        started.set()
        await asyncio.Event().wait()

    service.indexer._run_blocking = wait_for_cancellation
    task = asyncio.create_task(
        service.index_document(document_id=uploaded["document_id"])
    )
    await started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert postgres.rows[0]["status"] == "queued"
    assert postgres.rows[0]["error_message"] is None


@pytest.mark.storage
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("original_name", "content", "error"),
    [
        ("empty.txt", b" \n\t", "no extractable text"),
        ("binary.txt", b"alpha\x00beta", "binary content"),
        ("invalid.txt", b"\xff\xfe\xfa", "valid UTF-8"),
    ],
)
async def test_index_document_records_text_extraction_failures(
    document_harness, original_name, content, error
):
    service, postgres = document_harness
    uploaded = await service.add_document(content=content, original_name=original_name)

    with pytest.raises(RuntimeError, match=error):
        await service.index_document(document_id=uploaded["document_id"])

    row = postgres.rows[0]
    assert row["status"] == "failed"
    assert error in row["error_message"]
    assert row["indexed_at"] is None
    assert postgres.chunks == []


@pytest.mark.storage
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("extension", "expected_chunks"),
    [
        (".pdf", ["First page", "Second page"]),
        (".docx", ["Document text"]),
    ],
)
async def test_index_document_extracts_supported_documents(
    monkeypatch, document_harness, extension, expected_chunks
):
    service, postgres = document_harness
    if extension == ".pdf":
        monkeypatch.setattr(
            extraction_module,
            "_extract_docling_snapshot",
            lambda *_: docling_snapshot(
                "First page\n\nSecond page",
                pages=("First page", "Second page"),
            ),
        )
    else:
        monkeypatch.setattr(
            extraction_module,
            "_extract_docling_snapshot",
            lambda *_: docling_snapshot("Document text"),
        )

    uploaded = await service.add_document(
        content=b"managed document bytes",
        original_name=f"notes{extension}",
    )
    await service.index_document(document_id=uploaded["document_id"])

    assert [chunk["content"] for chunk in postgres.chunks] == expected_chunks
    if extension == ".pdf":
        assert [chunk["page_number"] for chunk in postgres.chunks] == [1, 2]
    else:
        assert postgres.chunks[0]["start_line"] == 1
        assert postgres.chunks[0]["end_line"] == 1


@pytest.mark.storage
@pytest.mark.no_network
async def test_read_document_keeps_pdf_line_ranges_page_local(
    monkeypatch, document_harness
):
    monkeypatch.setattr(
        extraction_module,
        "_extract_docling_snapshot",
        lambda *_: docling_snapshot(
            "First page line\n\nSecond page first\nSecond page last",
            pages=("First page line", "Second page first\nSecond page last"),
        ),
    )
    service, _ = document_harness
    uploaded = await service.add_document(content=b"pdf", original_name="report.pdf")
    indexed = await service.index_document(document_id=uploaded["document_id"])

    result = await service.read_document(
        document_id=uploaded["document_id"],
        page_number=2,
        start_line=2,
    )

    assert result["page_number"] == 2
    assert result["locator"] == {
        "kind": "layout_region",
        "page": 2,
        "element_type": "page",
        "extraction_method": "native_text",
        "coordinate_unit": "pdf_points",
        "coordinate_origin": "bottom_left",
    }
    assert result["start_line"] == result["end_line"] == 2
    assert result["content"] == "2: Second page last"
    selection = await service.resolve_document_selection(
        document_id=uploaded["document_id"],
        selection=DocumentSelection(
            content_hash=uploaded["content_hash"],
            parse_snapshot_id=indexed["current_snapshot_id"],
            locator=result["locator"],
        ),
    )
    assert selection["locator"] == result["locator"]
    assert selection["content"] == "1: Second page first\n2: Second page last"


@pytest.mark.storage
@pytest.mark.no_network
async def test_pdf_page_read_keeps_a_mixed_index_region_locator(
    monkeypatch, document_harness
):
    monkeypatch.setattr(
        extraction_module,
        "_extract_docling_snapshot",
        lambda *_: docling_snapshot("Native and OCR", pages=("Native and OCR",)),
    )
    service, postgres = document_harness
    uploaded = await service.add_document(content=b"pdf", original_name="index.pdf")
    indexed = await service.index_document(document_id=uploaded["document_id"])
    snapshot = postgres.parse_snapshots[indexed["current_snapshot_id"]]["snapshot"]
    snapshot["pages"][0]["regions"][0]["extraction_method"] = "mixed"

    result = await service.read_document(
        document_id=uploaded["document_id"], page_number=1
    )

    assert result["locator"]["extraction_method"] == "mixed"


@pytest.mark.storage
@pytest.mark.no_network
async def test_document_selection_reads_docx_from_its_captured_snapshot(
    monkeypatch,
    document_harness,
):
    monkeypatch.setattr(
        extraction_module,
        "_extract_docling_snapshot",
        lambda *_: docling_snapshot("# Overview\n\nCurrent selection"),
    )
    service, _ = document_harness
    uploaded = await service.add_document(content=b"docx", original_name="notes.docx")
    indexed = await service.index_document(document_id=uploaded["document_id"])

    selection = await service.resolve_document_selection(
        document_id=uploaded["document_id"],
        selection=DocumentSelection(
            content_hash=uploaded["content_hash"],
            parse_snapshot_id=indexed["current_snapshot_id"],
            locator={
                "kind": "text_lines",
                "start_line": 3,
                "end_line": 3,
            },
        ),
    )

    assert selection["content"] == "3: Current selection"
    assert selection["locator"] == {
        "kind": "text_lines",
        "start_line": 3,
        "end_line": 3,
    }


@pytest.mark.storage
@pytest.mark.no_network
async def test_read_document_reports_csv_data_rows_not_physical_file_lines(
    document_harness,
):
    service, postgres = document_harness
    uploaded = await service.add_document(
        content=b"name,value\nalpha,1\nbeta,2\n",
        original_name="metrics.csv",
    )
    await service.index_document(document_id=uploaded["document_id"])
    snapshot_id = postgres.rows[0]["current_snapshot_id"]

    result = await service.read_document(
        document_id=uploaded["document_id"],
        start_line=2,
    )

    assert result["locator"] == {
        "kind": "csv_rows",
        "start_row": 2,
        "end_row": 2,
    }
    assert result["chunk_index"] == "rows:2-2"
    assert result["content"] == "2: beta,2"
    selection = await service.resolve_document_selection(
        document_id=uploaded["document_id"],
        selection=DocumentSelection(
            content_hash=uploaded["content_hash"],
            parse_snapshot_id=snapshot_id,
            locator={"kind": "csv_rows", "start_row": 1, "end_row": 2},
        ),
    )
    assert selection["locator"] == {
        "kind": "csv_rows",
        "start_row": 1,
        "end_row": 2,
    }
    assert selection["content"] == "1: alpha,1\n2: beta,2"


@pytest.mark.storage
@pytest.mark.no_network
async def test_excerpt_still_present_checks_the_current_text(document_harness):
    service, _ = document_harness
    uploaded = await service.add_document(
        content=b"first line\nsecond   line\nthird", original_name="notes.txt"
    )
    document_id = uploaded["document_id"]

    async def present(excerpt, *, document=document_id):
        return await service.excerpt_still_present(document_id=document, excerpt=excerpt)

    assert await present("first line") is None  # not indexed yet
    await service.index_document(document_id=document_id)
    read = await service.read_document(document_id=document_id, start_line=1, end_line=2)

    assert await present(read["content"]) is True
    assert await present("second line\nthird") is True
    assert await present("fourth line") is False
    assert await present("first line", document=str(UUID(int=7))) is None

    table = await service.add_document(
        content=b"name,value\nalpha,1\n", original_name="metrics.csv"
    )
    await service.index_document(document_id=table["document_id"])
    assert await present("alpha,1", document=table["document_id"]) is None


@pytest.mark.storage
@pytest.mark.no_network
async def test_recovery_reindexes_legacy_notebook_locator_snapshot(document_harness):
    service, postgres = document_harness
    notebook = b'{"cells":[{"cell_type":"markdown","source":["first cell"]}],"metadata":{},"nbformat":4,"nbformat_minor":5}'
    uploaded = await service.add_document(content=notebook, original_name="notes.ipynb")
    indexed = await service.index_document(document_id=uploaded["document_id"])
    old_snapshot_id = indexed["current_snapshot_id"]
    postgres.parse_snapshots[old_snapshot_id]["parser_fingerprint"] = "0" * 64

    assert await service.indexer.recover_pending_indexes() == 1
    refreshed = postgres.rows[0]
    assert refreshed["status"] == "indexed"
    assert refreshed["current_snapshot_id"] != old_snapshot_id
    assert old_snapshot_id in postgres.parse_snapshots
    assert postgres.parse_snapshots[refreshed["current_snapshot_id"]]["parser_fingerprint"] == extraction_module.locator_repair_fingerprints()[".ipynb"]
    assert await service.indexer.recover_pending_indexes() == 0


@pytest.mark.storage
@pytest.mark.no_network
async def test_index_document_records_document_parser_errors(
    monkeypatch, document_harness
):
    service, postgres = document_harness

    def fail_pdf_parse(*_):
        raise ValueError("damaged PDF")

    monkeypatch.setattr(extraction_module, "_extract_docling_snapshot", fail_pdf_parse)
    uploaded = await service.add_document(
        content=b"not a valid PDF",
        original_name="notes.pdf",
    )

    with pytest.raises(RuntimeError, match="damaged PDF"):
        await service.index_document(document_id=uploaded["document_id"])

    assert postgres.rows[0]["status"] == "failed"
    assert postgres.rows[0]["error_message"] == "damaged PDF"
    assert postgres.rows[0]["index_attempt_count"] == 1
    assert postgres.rows[0]["last_index_failure_kind"] == "invalid_content"
    assert postgres.rows[0]["next_index_retry_at"] is None
    assert await service.terminal_index_failure_count() == 1
    health = RuntimeHealthService(
        resources=SimpleNamespace(),
        projects=SimpleNamespace(
            active_projects={
                "project-1": SimpleNamespace(
                    document_service=service,
                    scheduler=SimpleNamespace(
                        snapshot_for_health=lambda: {"state": "running"}
                    ),
                )
            }
        ),
        sessions=SimpleNamespace(),
    )
    background = await health.get_background_health(project_id="project-1")
    assert background.status.value == "degraded"
    assert background.details["document_indexing"]["terminal_failure_count"] == 1
    assert "damaged PDF" not in str(background.model_dump())
    assert await service.indexer.recover_pending_indexes() == 0
    assert (
        await service.schedule_document_index(document_id=uploaded["document_id"])
    )["status"] == "failed"


@pytest.mark.storage
@pytest.mark.no_network
async def test_submit_document_returns_saved_identity_after_inline_index_failure(
    monkeypatch, document_harness
):
    service, postgres = document_harness

    def fail_pdf_parse(*_args):
        raise ValueError("private damaged PDF detail")

    monkeypatch.setattr(extraction_module, "_extract_docling_snapshot", fail_pdf_parse)
    uploaded = await service.submit_document(
        original_name="invalid.pdf", content=b"invalid PDF",
    )
    second = await service.submit_document(
        original_name="invalid-batch.pdf", content=b"another invalid PDF",
    )

    assert uploaded["status"] == "failed"
    assert uploaded["document_id"] == postgres.rows[0]["document_id"]
    assert service._filesystem.read_bytes("invalid.pdf") == b"invalid PDF"
    assert second["status"] == "failed"
    assert second["document_id"] == postgres.rows[1]["document_id"]
    # The engine keeps the parser detail for diagnostics; the API field
    # allowlist owns redaction (api/tests/test_document_batch.py).
    assert uploaded["last_index_failure_kind"] is not None


@pytest.mark.storage
@pytest.mark.no_network
async def test_transient_embedding_failure_retries_from_durable_due_state(
    document_harness,
):
    service, postgres = document_harness
    uploaded = await service.add_document(content=b"alpha", original_name="notes.txt")
    policy = DocumentIndexPolicy.capture(max_attempts=2, retry_backoff_seconds=1)
    original_encode = service._embedding.encode
    attempts = 0

    async def fail_once(values):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ConnectionError("embedding provider unavailable")
        return await original_encode(values)

    service._embedding.encode = fail_once
    with pytest.raises(RuntimeError, match="embedding provider unavailable"):
        await service.index_document(document_id=uploaded["document_id"], policy=policy)

    failed = postgres.rows[0]
    assert failed["status"] == "queued"
    assert failed["index_attempt_count"] == 1
    assert failed["last_index_failure_kind"] == "transient_dependency"
    assert failed["next_index_retry_at"] is not None
    assert postgres.chunks == []

    with frozen_time(failed["next_index_retry_at"]):
        assert await service.indexer.recover_pending_indexes() == 1

    recovered = postgres.rows[0]
    assert recovered["status"] == "indexed"
    assert recovered["index_attempt_count"] == 0
    assert recovered["next_index_retry_at"] is None
    assert recovered["last_index_failure_kind"] is None
    assert len(postgres.chunks) == 1
    assert attempts == 2


@pytest.mark.storage
@pytest.mark.no_network
async def test_exhausted_pdf_dependency_recovers_by_explicit_reindex(
    monkeypatch, document_harness
):
    service, postgres = document_harness
    uploaded = await service.add_document(
        content=b"captured PDF source", original_name="notes.pdf"
    )
    policy = DocumentIndexPolicy.capture(max_attempts=1, retry_backoff_seconds=1)

    def missing_models(*_args):
        raise DependencyError("Docling PDF models are not installed")

    monkeypatch.setattr(extraction_module, "_extract_docling_snapshot", missing_models)
    with pytest.raises(RuntimeError, match="Docling PDF models are not installed"):
        await service.index_document(document_id=uploaded["document_id"], policy=policy)

    failed = postgres.rows[0]
    assert failed["status"] == "failed"
    assert failed["index_attempt_count"] == 1
    assert failed["last_index_failure_kind"] == "transient_dependency"
    assert failed["next_index_retry_at"] is None
    assert await service.terminal_index_failure_count() == 1
    assert await service.indexer.recover_pending_indexes() == 0

    monkeypatch.setattr(
        extraction_module,
        "_extract_docling_snapshot",
        lambda *_args: docling_snapshot(
            "Recovered PDF text", pages=("Recovered PDF text",)
        ),
    )
    recovered = await service.reindex_document(
        document_id=uploaded["document_id"], policy=policy
    )

    assert recovered["status"] == "indexed"
    assert postgres.rows[0]["index_attempt_count"] == 0
    assert postgres.rows[0]["last_index_failure_kind"] is None
    assert await service.terminal_index_failure_count() == 0
    assert await service.read_document(document_id=uploaded["document_id"])


@pytest.mark.storage
@pytest.mark.no_network
async def test_index_document_enforces_project_ownership(tmp_path):
    postgres = MemoryPostgres()
    embedding = FakeEmbeddingService()
    filesystem_factory = ProjectFilesystemFactory(tmp_path / "projects")
    project_one = DocumentService(
        "project-1",
        postgres,
        embedding,
        filesystem_factory=filesystem_factory,
        blocking_runner=run_inline,
    )
    project_two = DocumentService(
        "project-2",
        postgres,
        embedding,
        filesystem_factory=filesystem_factory,
        blocking_runner=run_inline,
    )
    uploaded = await project_one.add_document(
        content=b"session content",
        original_name="private.txt",
    )

    with pytest.raises(FileNotFoundError, match="Document not found"):
        await project_two.index_document(
            document_id=uploaded["document_id"],
        )

    indexed = await project_one.index_document(
        document_id=uploaded["document_id"],
    )
    assert indexed["status"] == "indexed"


@pytest.mark.storage
@pytest.mark.no_network
async def test_index_document_is_idempotent_after_success(document_harness):
    service, postgres = document_harness
    uploaded = await service.add_document(content=b"alpha", original_name="notes.txt")
    first = await service.index_document(document_id=uploaded["document_id"])
    calls_after_first = list(service._embedding.calls)
    chunks_after_first = deepcopy(postgres.chunks)

    second = await service.index_document(document_id=uploaded["document_id"])

    assert second["status"] == "indexed"
    assert second["chunk_count"] == first["chunk_count"]
    assert service._embedding.calls == calls_after_first
    assert postgres.chunks == chunks_after_first


@pytest.mark.storage
@pytest.mark.no_network
async def test_index_document_reconciles_before_extraction_when_source_bytes_change(
    document_harness,
    monkeypatch,
):
    service, postgres = document_harness
    uploaded = await service.add_document(content=b"alpha", original_name="notes.txt")
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.write_bytes("notes.txt", b"beta", overwrite=True)
    from core.knowledge.documents import indexer as indexer_module

    extraction_calls = 0
    original_extract = indexer_module.extract_and_split_document

    def count_extractions(*args, **kwargs):
        nonlocal extraction_calls
        extraction_calls += 1
        return original_extract(*args, **kwargs)

    monkeypatch.setattr(indexer_module, "extract_and_split_document", count_extractions)

    reconciled = await service.index_document(document_id=uploaded["document_id"])

    assert extraction_calls == 0
    assert reconciled["status"] == "queued"
    assert reconciled["document_id"] == uploaded["document_id"]
    assert reconciled["content_hash"] == hashlib.sha256(b"beta").hexdigest()
    assert postgres.chunks == []
    assert postgres.parse_snapshots == {}
    assert next(
        row for row in postgres.rows if row["document_id"] == uploaded["document_id"]
    )["status"] == "queued"

    indexed = await service.index_document(document_id=reconciled["document_id"])

    assert indexed["status"] == "indexed"
    assert extraction_calls == 1
    assert postgres.chunks[0]["content"] == "beta"
    assert (
        postgres.parse_snapshots[indexed["current_snapshot_id"]]["source_content_hash"]
        == indexed["content_hash"]
    )


@pytest.mark.storage
@pytest.mark.no_network
async def test_index_document_does_not_publish_after_catalog_changes_during_derivation(
    document_harness,
):
    service, postgres = document_harness
    uploaded = await service.add_document(content=b"alpha", original_name="notes.txt")
    filesystem = service._filesystem
    assert filesystem is not None
    original_encode = service._embedding.encode

    async def change_catalog_version(values):
        filesystem.write_bytes("notes.txt", b"beta", overwrite=True)
        await service.reconcile_project_files()
        embeddings = await original_encode(values)
        return embeddings

    service._embedding.encode = change_catalog_version

    result = await service.index_document(document_id=uploaded["document_id"])

    assert result["status"] == "queued"
    assert result["document_id"] == uploaded["document_id"]
    assert result["content_hash"] == hashlib.sha256(b"beta").hexdigest()
    assert postgres.chunks == []
    assert postgres.parse_snapshots == {}
    assert next(
        row for row in postgres.rows if row["document_id"] == uploaded["document_id"]
    )["status"] == "queued"


@pytest.mark.storage
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("embeddings", "detail"),
    [
        ([], "Embedding count"),
        ([[0.1] * 3], "exactly 768 dimensions"),
        ([[float("nan")] + [0.1] * 767], "non-finite"),
        ([[Decimal("0.1")] + [0.1] * 767], "non-JSON-native"),
        (None, "malformed batch"),
        ("not-vectors", "malformed batch"),
        ([None], "malformed vector"),
        ([3], "malformed vector"),
    ],
)
async def test_malformed_embedding_response_exhausts_bounded_dependency_retry(
    document_harness, embeddings, detail
):
    service, postgres = document_harness
    uploaded = await service.add_document(content=b"alpha", original_name="notes.txt")
    if embeddings is None:
        async def malformed_batch(_values):
            return None

        service._embedding.encode = malformed_batch
    else:
        service._embedding.embeddings = embeddings
    policy = DocumentIndexPolicy.capture(max_attempts=2, retry_backoff_seconds=1)

    with pytest.raises(RuntimeError, match=detail):
        await service.index_document(document_id=uploaded["document_id"], policy=policy)

    pending = postgres.rows[0]
    assert pending["status"] == "queued"
    assert pending["index_attempt_count"] == 1
    assert pending["last_index_failure_kind"] == "transient_dependency"
    assert pending["next_index_retry_at"] is not None
    assert postgres.parse_snapshots == {}
    assert postgres.chunks == []

    with pytest.raises(RuntimeError, match=detail):
        await service.index_document(document_id=uploaded["document_id"], policy=policy)

    terminal = postgres.rows[0]
    assert terminal["status"] == "failed"
    assert terminal["index_attempt_count"] == 2
    assert terminal["last_index_failure_kind"] == "transient_dependency"
    assert terminal["next_index_retry_at"] is None
    assert await service.terminal_index_failure_count() == 1
    assert postgres.parse_snapshots == {}
    assert postgres.chunks == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_index_transaction_locks_parent_and_rechecks_indexed_state(
    document_harness,
):
    service, postgres = document_harness
    uploaded = await service.add_document(content=b"alpha", original_name="notes.txt")

    await service.index_document(document_id=uploaded["document_id"])

    locking_queries = [
        query
        for method, query, _ in postgres.calls
        if method == "cursor.execute" and "FOR UPDATE" in query
    ]
    assert locking_queries


@pytest.mark.storage
@pytest.mark.no_network
async def test_project_scan_settings_round_trip_defaults_reset_and_isolation():
    postgres = MemoryPostgres()
    embedding = FakeEmbeddingService()
    project_one = DocumentService("project-1", postgres, embedding)
    project_two = DocumentService("project-2", postgres, embedding)

    defaults = await project_one.get_scan_settings()
    saved = await project_one.save_scan_settings(
        FolderScanSettings(
            include_hidden=True,
            blocked_extensions={".rst"},
        )
    )

    assert defaults == FolderScanSettings()
    assert saved.include_hidden is True
    assert (await project_one.get_scan_settings()).blocked_extensions == {".rst"}
    assert await project_two.get_scan_settings() == FolderScanSettings()
    assert postgres.scan_settings["project-1"]["created_at"]
    assert postgres.scan_settings["project-1"]["updated_at"]
    with pytest.raises(ValueError):
        await project_one.save_scan_settings({"max_file_count": 0})

    reset = await project_one.reset_scan_settings()

    assert reset == FolderScanSettings()
    assert await project_one.get_scan_settings() == FolderScanSettings()


@pytest.mark.storage
@pytest.mark.no_network
async def test_preview_uses_saved_settings_and_explicit_settings_do_not_persist(
    document_harness,
):
    service, _ = document_harness
    await service.save_scan_settings(FolderScanSettings(blocked_extensions={".rst"}))
    entries = [
        FolderUploadEntry(relative_path="notes.txt", content=b"notes"),
        FolderUploadEntry(relative_path="debug.rst", content=b"debug"),
    ]

    saved_preview = await service.preview_folder(
        folder_name="repo",
        entries=entries,
    )
    explicit_preview = await service.preview_folder(
        folder_name="repo",
        entries=entries,
        settings=FolderScanSettings(blocked_extensions=set()),
    )

    assert [entry.relative_path for entry in saved_preview.included] == ["notes.txt"]
    assert {entry.relative_path for entry in explicit_preview.included} == {
        "debug.rst",
        "notes.txt",
    }
    assert (await service.get_scan_settings()).blocked_extensions == {".rst"}


@pytest.mark.storage
@pytest.mark.no_network
async def test_discovered_folder_keeps_nested_files_separate_through_indexing(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    files = {
        "sample/.gitignore": b"scratch/\n",
        "sample/README.md": b"# Sample\nProject overview.\n",
        "sample/src/notes.md": b"# Implementation\nSource-specific detail.\n",
        "sample/tests/notes.md": b"# Verification\nTest-specific detail.\n",
        "sample/scratch/draft.md": b"Should be ignored.\n",
        "sample/.private.md": b"Should stay hidden.\n",
    }
    preview = await service.preview_folder(
        folder_name="sample",
        entries=[
            FolderUploadEntry(relative_path=path, content=content)
            for path, content in files.items()
        ],
    )
    included_paths = {entry.relative_path for entry in preview.included}
    assert included_paths == {
        "sample/README.md",
        "sample/src/notes.md",
        "sample/tests/notes.md",
    }
    assert {entry.relative_path for entry in preview.excluded} == set(files) - included_paths

    # Simulate a folder arriving on disk; reconciliation is the server's
    # folder admission path, distinct from explicit single-file uploads.
    for path, content in files.items():
        filesystem.write_bytes(path, content)
    assert (await service.reconcile_project_files())["created"] == 3
    live = {row["relative_path"]: row for row in postgres.rows if row["status"] != "deleted"}
    assert set(live) == included_paths
    assert all(row["scan_managed"] for row in live.values())
    assert len({row["document_id"] for row in live.values()}) == 3

    for path in sorted(included_paths):
        row = live[path]
        assert (await service.get_document_info(relative_path=path))["document_id"] == row["document_id"]
        indexed = await service.index_document(document_id=row["document_id"])
        assert indexed["status"] == "indexed"
        read = await service.read_document(relative_path=path)
        assert all(line in read["content"] for line in files[path].decode().splitlines())
        if path == "sample/src/notes.md":
            assert "Test-specific detail" not in read["content"]
        if path == "sample/tests/notes.md":
            assert "Source-specific detail" not in read["content"]
        chunks = [chunk for chunk in postgres.chunks if chunk["document_id"] == row["document_id"]]
        assert chunks
        assert all(chunk["relative_path"] == path for chunk in chunks)

    assert live["sample/src/notes.md"]["document_id"] != live["sample/tests/notes.md"]["document_id"]
    assert (await service.reconcile_project_files())["created"] == 0
    assert len([row for row in postgres.rows if row["status"] != "deleted"]) == 3


@pytest.mark.storage
@pytest.mark.no_network
async def test_virtual_folder_preview_then_upload_preserves_each_relative_path(
    document_harness,
):
    service, postgres = document_harness
    entries = [
        FolderUploadEntry(relative_path=r"repo\src\config.md", content=b"Source configuration"),
        FolderUploadEntry(relative_path="repo/tests/config.md", content=b"Test configuration"),
        FolderUploadEntry(relative_path="repo/.secret.md", content=b"Do not upload"),
    ]
    preview = await service.preview_folder(folder_name="repo", entries=entries)
    included = {item.relative_path for item in preview.included}
    assert included == {"repo/src/config.md", "repo/tests/config.md"}
    assert [item.relative_path for item in preview.excluded] == ["repo/.secret.md"]

    contents_by_path = {
        normalize_relative_path(entry.relative_path, entry.relative_path): entry.content
        for entry in entries
    }
    accepted = {}
    for item in preview.included:
        accepted[item.relative_path] = await service.submit_document(
            content=contents_by_path[item.relative_path],
            original_name=item.original_name,
            relative_path=item.relative_path,
        )

    assert len({document["document_id"] for document in accepted.values()}) == 2
    assert {row["relative_path"] for row in postgres.rows} == included
    assert all(not row["scan_managed"] for row in postgres.rows)
    for item in preview.included:
        document = accepted[item.relative_path]
        assert document["status"] == "indexed"
        assert (
            await service.get_document_info(relative_path=item.relative_path)
        )["document_id"] == document["document_id"]
        assert contents_by_path[item.relative_path].decode() in (
            await service.read_document(document_id=document["document_id"])
        )["content"]
    with pytest.raises(FileNotFoundError):
        service._filesystem.read_bytes("repo/.secret.md")



@pytest.mark.storage
@pytest.mark.no_network
async def test_project_brief_is_not_cut_at_the_file_read_line_window(document_harness):
    service, _postgres = document_harness
    lines = [f"Goal {index}: keep this.\n" for index in range(1, 301)]
    service._filesystem.write_bytes("PROJECT.md", "".join(lines).encode(), overwrite=True)

    brief = await service.read_project_brief()

    assert "Goal 300: keep this." in brief


@pytest.mark.storage
@pytest.mark.no_network
async def test_oversized_project_brief_tells_the_agent_it_was_truncated(document_harness):
    service, _postgres = document_harness
    service._filesystem.write_bytes("PROJECT.md", b"x" * 30_000, overwrite=True)

    brief = await service.read_project_brief()

    assert brief.startswith("x" * 1_000)
    assert "PROJECT.md was truncated" in brief
    assert len(brief) < 21_000


@pytest.mark.storage
@pytest.mark.no_network
async def test_a_package_install_does_not_push_reconciliation_past_its_file_limit(
    document_harness,
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    # A document uploaded into a normally excluded folder must stay visible.
    kept = await service.add_document(
        content=b"release notes", original_name="notes.md", relative_path="build/notes.md"
    )
    filesystem.write_bytes("app/main.md", b"the app")
    packages = filesystem._root / "app" / "node_modules" / "pkg"
    packages.mkdir(parents=True)
    for index in range(10_001):
        (packages / f"f{index}.js").write_text("x")

    result = await service.reconcile_project_files()

    assert result["created"] == 1  # app/main.md; node_modules was never walked
    live = {row["relative_path"]: row for row in postgres.rows if row["status"] != "deleted"}
    assert "build/notes.md" in live and live["build/notes.md"]["document_id"] == kept["document_id"]
    assert not any("node_modules" in path for path in live)


@pytest.mark.storage
@pytest.mark.no_network
async def test_only_writes_flagged_as_web_derived_mark_their_document(document_harness):
    service, postgres = document_harness

    await service.create_project_file("notes/plan.md", "my plan")
    await service.create_project_file(
        "research/findings.md", "quoted from a page", derived_from_web=True
    )

    marks = [
        params for kind, query, params in postgres.calls
        if kind == "execute" and "derived_from_web = true" in query
    ]
    assert marks == [("project-1", ["research/findings.md"])]


@pytest.mark.storage
@pytest.mark.no_network
async def test_the_scan_file_limit_is_a_live_setting(tmp_path):
    limit = {"files": 5}
    service = DocumentService(
        project_id="project-1",
        postgres_client=MemoryPostgres(),
        embedding_service=FakeEmbeddingService(),
        blocking_runner=run_inline,
        document_rerank_enabled=False,
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
        max_reconciled_files=lambda: limit["files"],
    )
    for index in range(8):
        service._filesystem.write_bytes(f"notes/{index}.md", b"note")

    with pytest.raises(RuntimeError, match="max_reconciled_files"):
        await service.reconcile_project_files()
    limit["files"] = 100
    assert (await service.reconcile_project_files())["created"] == 8


@pytest.mark.storage
@pytest.mark.no_network
async def test_a_code_file_deleted_while_its_rule_applies_is_not_found(
    monkeypatch, document_harness
):
    service, _postgres = document_harness
    uploaded = await service.add_document(content=b"print('hi')\n", original_name="tool.py")
    reader = service.indexer._reader
    real_fetch = reader.fetch_documents_by_reference
    calls = []

    async def deleted_after_first_read(**kwargs):
        calls.append(kwargs)
        return await real_fetch(**kwargs) if len(calls) == 1 else []

    monkeypatch.setattr(reader, "fetch_documents_by_reference", deleted_after_first_read)

    with pytest.raises(FileNotFoundError, match="Document not found"):
        await service.indexer.index_document(document_id=uploaded["document_id"])


@pytest.mark.storage
@pytest.mark.no_network
async def test_the_first_reconcile_removes_scratch_left_by_a_crashed_write(
    document_harness, tmp_path
):
    import os as _os
    import time as _time

    service, _postgres = document_harness
    root = tmp_path / "projects" / "project-1"
    (root / "notes").mkdir(parents=True)
    stale = root / "notes" / ".knoggin-0123abcd.tmp"
    fresh = root / ".knoggin-move-4567.tmp"
    stale.write_bytes(b"half written")
    fresh.write_bytes(b"in progress")
    two_hours_ago = _time.time() - 2 * 3600
    _os.utime(stale, (two_hours_ago, two_hours_ago))

    await service.reconcile_project_files()

    assert not stale.exists()
    assert fresh.exists()  # young enough that a live write may own it


@pytest.mark.storage
@pytest.mark.no_network
def test_write_bytes_raises_when_content_exceeds_size_limit(tmp_path, monkeypatch):
    from core.knowledge.documents import filesystem as filesystem_module

    monkeypatch.setattr(filesystem_module, "MAX_DOCUMENT_SIZE", 4)
    fs = ProjectFilesystem(tmp_path)
    with pytest.raises(ValueError, match="size limit"):
        fs.write_bytes("doc.txt", b"12345")


@pytest.mark.storage
@pytest.mark.no_network
async def test_read_project_file_reports_the_last_line_it_returned(document_harness):
    service, _ = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem.write_bytes("long.txt", b"".join(b"line %02d\n" % n for n in range(1, 21)))

    read = await service.read_project_file("long.txt", max_characters=25)

    assert read["content"] == "line 01\nline 02\nline 03\n"
    assert read["end_line"] == 3
    assert read["truncated"] is True


@pytest.mark.storage
@pytest.mark.no_network
async def test_failed_upload_write_clears_marker_and_allows_retry(
    document_harness, monkeypatch
):
    service, postgres = document_harness
    filesystem = service._filesystem
    assert filesystem is not None
    filesystem_type = type(filesystem)
    original_write = filesystem_type.write_bytes
    failing = True

    def flaky_write(self, *args, **kwargs):
        if failing:
            raise OSError("disk unavailable")
        return original_write(self, *args, **kwargs)

    monkeypatch.setattr(filesystem_type, "write_bytes", flaky_write)
    with pytest.raises(OSError, match="disk unavailable"):
        await service.add_document(content=b"first", original_name="again.md")
    assert filesystem.pending_admission_hash("again.md") is None

    failing = False
    uploaded = await service.add_document(content=b"second", original_name="again.md")

    assert uploaded["status"] == "queued"
    assert postgres.rows[0]["document_id"] == uploaded["document_id"]


@pytest.mark.storage
@pytest.mark.no_network
async def test_indexer_drain_does_not_poll_while_a_task_runs(
    document_harness, monkeypatch
):
    service, _ = document_harness
    indexer = service.indexer
    calls = 0

    async def pending_count():
        nonlocal calls
        calls += 1
        return 1

    async def admit(_limit):
        return 0

    async def no_retry():
        return None

    running = asyncio.get_running_loop().create_future()
    monkeypatch.setattr(indexer, "pending_index_count", pending_count)
    monkeypatch.setattr(indexer, "_admit_durable_work", admit)
    monkeypatch.setattr(indexer._reader, "next_index_retry_at", no_retry)
    indexer._document_tasks["busy"] = running
    indexer._started = True
    try:
        indexer.wake_pending_indexes()
        await asyncio.sleep(0.5)
        assert calls <= 2
    finally:
        indexer._document_tasks.clear()
        await indexer.shutdown()


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("extension", "source", "expected"),
    [
        (
            ".ts",
            "export class Indexer {\n  private stopping = false;\n\n"
            "  // Requeue unfinished work.\n  async recover(): Promise<number> {\n"
            "    return 1;\n  }\n\n  @traced\n  drain(): void {}\n}\n",
            [("Indexer", 1, 3), ("Indexer.recover", 4, 8), ("Indexer.drain", 9, 11)],
        ),
        (
            ".js",
            "class Indexer {\n  recover() {\n    return 1;\n  }\n\n  drain() {}\n}\n",
            [("Indexer", 1, 1), ("Indexer.recover", 2, 5), ("Indexer.drain", 6, 7)],
        ),
        (
            ".java",
            "public class Indexer {\n    private int total;\n\n"
            "    interface Reader {}\n\n    /** Requeue unfinished work. */\n"
            "    @Override\n    public int recover() {\n        return 1;\n    }\n}\n",
            [("Indexer", 1, 3), ("Indexer.Reader", 4, 5), ("Indexer.recover", 6, 11)],
        ),
        (
            ".cs",
            "namespace Fixtures {\n    public class Indexer {\n"
            "        public Indexer() {}\n\n        /// <summary>Requeue.</summary>\n"
            "        public int Recover() { return 1; }\n    }\n}\n",
            [
                (None, 1, 1), ("Indexer", 2, 2), ("Indexer.Indexer", 3, 4),
                ("Indexer.Recover", 5, 8),
            ],
        ),
        (
            ".cpp",
            "namespace fixtures {\nclass Indexer {\n public:\n"
            "  std::size_t recover() { return 1; }\n};\n\n"
            "std::size_t helper() { return 2; }\n}\n",
            [
                ("fixtures", 1, 1), ("Indexer", 2, 3), ("Indexer.recover", 4, 6),
                ("helper", 7, 8),
            ],
        ),
        (
            ".rs",
            "pub struct Indexer;\n\nimpl<T> Indexer<T> {\n    /// Requeue.\n"
            "    #[inline]\n    pub fn recover(&self) -> usize {\n        1\n    }\n}\n",
            [("Indexer", 1, 2), ("Indexer", 3, 3), ("Indexer.recover", 4, 9)],
        ),
    ],
)
def test_class_methods_get_their_own_chunks_with_qualified_names(
    extension, source, expected
):
    chunks = extraction_module.split_document(source, extension=extension)

    assert [
        (chunk.symbol_name, chunk.start_line, chunk.end_line) for chunk in chunks
    ] == expected
    # A method's chunk starts with its doc comment or decorator, if any.
    method = next(chunk for chunk in chunks if chunk.symbol_name == expected[-1][0])
    assert method.content.lstrip().startswith(
        source.splitlines()[expected[-1][1] - 1].strip()
    )


@pytest.mark.unit
@pytest.mark.no_network
def test_a_long_comment_block_stays_out_of_the_method_below_it():
    notes = "".join(f"  // note {n}\n" for n in range(25))
    source = (
        "class Indexer {\n  stop() {}\n" + notes
        + "  @traced\n  recover() {\n    return 1;\n  }\n}\n"
    )

    chunks = extraction_module.split_document(source, extension=".ts")

    recover = next(chunk for chunk in chunks if chunk.symbol_name == "Indexer.recover")
    # The decorator still leads the method; the 25 comment lines do not.
    assert recover.content.lstrip().startswith("@traced")
    assert recover.start_line == 28


def test_code_snapshots_carry_the_chunking_revision_only_where_it_applies():
    fingerprints = splitting_module.code_chunking_fingerprints()
    assert {".ts", ".tsx", ".js", ".jsx", ".java", ".cs", ".cpp", ".hpp", ".rs"} <= set(fingerprints)
    assert not {".py", ".go", ".c", ".h", ".zig", ".md"} & set(fingerprints)
    ts = extraction_module._exact_text_snapshot("class A {}\n", ".ts")
    assert ts.structure["knoggin_chunking_revision"] == 2
    assert ts.parser_fingerprint == fingerprints[".ts"]
    go = extraction_module._exact_text_snapshot("package a\n", ".go")
    assert "knoggin_chunking_revision" not in go.structure
