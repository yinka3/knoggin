import asyncio
import fnmatch
import hashlib
import json
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from functools import wraps
from pathlib import PurePosixPath
from typing import (
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Dict,
    Iterable,
    List,
    Optional,
)

from loguru import logger
from pydantic import TypeAdapter

from common.document_limits import DEFAULT_DOCUMENT_SIZE
from common.exceptions import DocumentNotReadyError
from common.schema.document import (
    DocumentExtractionMode,
    DocumentExtractionStrategy,
    DocumentSelection,
    FolderPreview,
    FolderScanSettings,
    FolderUploadEntry,
    SavedWebLink,
    UserAttachedFile,
    UserAttachedSource,
    UserAttachedUrl,
)
from common.schema.source.locators import (
    CodeLineLocator,
    CsvRowLocator,
    LayoutRegionLocator,
    TextLineLocator,
)
from common.utils.lifecycle import settle_owned_task
from common.utils.time_utils import get_now_iso
from core.knowledge.db.readers.document_reader import DocumentReader
from core.knowledge.db.writers.document_writer import DocumentWriter
from core.knowledge.documents.lines import split_lines
from core.knowledge.documents.passages import excerpt_in_texts
from core.knowledge.embedding_service import EmbeddingService
from core.project.project_files import (
    CONTEXT_FILE_PATH,
    PROJECT_FILE_PATH,
    is_controlled_context_file,
)
from infrastructure.background_work import BackgroundWorkCoordinator
from infrastructure.postgres_client import PostgresClient

from .constants import (
    ACCEPTED_EXTENSIONS,
    DEFAULT_IGNORED_DIRECTORIES,
    DOCUMENT_RERANK_DEFAULT_CANDIDATES,
    EXPECTED_EMBEDDING_DIMENSION,
    HYBRID_SEARCH_CANDIDATE_MULTIPLIER,
    HYBRID_SEARCH_MAX_CANDIDATES,
    HYBRID_SEARCH_MIN_CANDIDATES,
    IMAGE_EXTENSIONS,
    INLINE_INDEX_MAX_BYTES,
    MAX_DOCUMENT_SIZE,
    MAX_READ_CHARACTERS,
    MAX_READ_LINES,
    SENSITIVE_FILE_PATTERNS,
    document_extension,
)
from .extraction import is_code_extension
from .filesystem import ProjectFilesystem, ProjectFilesystemFactory, _MutationLease
from .indexer import DocumentIndexer
from .policy import DocumentIndexPolicy
from .scanning import (
    FolderScanPathEntry,
    build_folder_preview,
    matches_pattern,
    normalize_relative_path,
)
from .splitting import csv_data_rows

BlockingRunner = Callable[..., Awaitable[Any]]
_RECONCILIATION_MAX_FILES = 10_000
_GREP_MAX_FILE_BYTES = 2 * 1024 * 1024
_RECONCILIATION_FULL_HASH_INTERVAL = 10


def _excluded_directory_check(settings, documents) -> Callable[[str], bool]:
    """Keep the walk out of folders whose files the scan would exclude by
    name anyway (``node_modules``, ``.venv``, hidden folders), so an install
    cannot push a project past the file limit. A folder holding a registered
    document is still walked, or that document would look deleted."""

    occupied = {
        PurePosixPath(*PurePosixPath(path).parts[:index]).as_posix()
        for path in documents
        for index in range(1, len(PurePosixPath(path).parts))
    }

    def skip(directory: str) -> bool:
        if directory in occupied:
            return False
        name = PurePosixPath(directory).name.lower()
        return (
            name in DEFAULT_IGNORED_DIRECTORIES
            or name in settings.blocked_directory_names
            or (not settings.include_hidden and name.startswith("."))
        )

    return skip


class _UnsetSavedWebLinkField:
    """Distinguish an omitted bookmark update field from an explicit null."""


_UNSET_SAVED_WEB_LINK_FIELD = _UnsetSavedWebLinkField()
_USER_ATTACHED_SOURCE_ADAPTER = TypeAdapter(UserAttachedSource)


async def _run_in_worker(
    function: Callable[..., Any], *args: Any, **kwargs: Any
) -> Any:
    """Run CPU- or blocking-I/O work without blocking the event loop."""
    return await asyncio.to_thread(function, *args, **kwargs)


def _settle_file_operation(method: Callable[..., Awaitable[Any]]):
    """Finish owned file and catalog work before returning caller cancellation."""

    @wraps(method)
    async def wrapped(self, *args, **kwargs):
        owned = asyncio.create_task(method(self, *args, **kwargs))
        try:
            return await asyncio.shield(owned)
        except asyncio.CancelledError:
            if not owned.cancelled():
                try:
                    await settle_owned_task(owned)
                except Exception:
                    logger.exception("Project file operation failed after cancellation")
            raise

    return wrapped


# Hidden temp files of atomic writes and moves (".knoggin-<hex>.tmp",
# ".knoggin-move-<hex>.tmp"). They live for milliseconds, so an hour-old one
# was left by a crash. Scans skip hidden files, so nothing else removes them.
_WRITE_SCRATCH_PATTERN = ".knoggin-*.tmp"
_WRITE_SCRATCH_STALE_NS = 60 * 60 * 1_000_000_000


def _megabytes(size_bytes: int) -> str:
    return f"{size_bytes / (1024 * 1024):.1f} MB"


def _unreadable_catalog_rows(
    current: Dict[str, Dict], unreadable, readable_paths: set[str]
) -> Dict[str, Dict]:
    """Catalog rows for files the scan saw but may not read, or that sit in
    a folder it may not list in full (whose paths end in "/")."""
    files = {path.relative_path for path in unreadable if path.access == "unreadable_file"}
    folders = tuple(
        path.relative_path for path in unreadable if path.access == "unreadable_folder"
    )
    return {
        relative_path: row for relative_path, row in current.items()
        if relative_path not in readable_paths
        and (relative_path in files or relative_path.startswith(folders))
    }


def _remove_stale_write_scratch(filesystem, lease) -> int:
    cutoff = time.time_ns() - _WRITE_SCRATCH_STALE_NS
    stale = [
        path.relative_path for path in filesystem.iter_paths()
        if fnmatch.fnmatchcase(PurePosixPath(path.relative_path).name, _WRITE_SCRATCH_PATTERN)
        and path.modified_ns < cutoff
    ]
    removed = 0
    for relative_path in stale:
        try:
            filesystem.delete_file(relative_path, _lease=lease)
            removed += 1
        except (OSError, ValueError):
            logger.warning("Could not remove stale write scratch {}", relative_path)
    if removed:
        logger.info("Removed {} stale write scratch file(s)", removed)
    return removed


class DocumentService:
    """Project-scoped storage and retrieval boundary for documents."""

    def __init__(
        self,
        project_id: str,
        postgres_client: PostgresClient,
        embedding_service: EmbeddingService,
        background_work: Optional[BackgroundWorkCoordinator] = None,
        readable_project_ids: Optional[Iterable[str]] = None,
        reader: Optional[DocumentReader] = None,
        writer: Optional[DocumentWriter] = None,
        indexer: Optional[DocumentIndexer] = None,
        inline_index_max_bytes: int = INLINE_INDEX_MAX_BYTES,
        blocking_runner: BlockingRunner = _run_in_worker,
        document_rerank_enabled: bool = True,
        document_rerank_candidates: int = DOCUMENT_RERANK_DEFAULT_CANDIDATES,
        filesystem_factory: ProjectFilesystemFactory | None = None,
        reconciliation_interval_seconds: int = 60,
        max_document_upload_bytes: int | Callable[[], int] = DEFAULT_DOCUMENT_SIZE,
        max_reconciled_files: int | Callable[[], int] = _RECONCILIATION_MAX_FILES,
    ):
        self.project_id = project_id
        initial_upload_limit = (
            max_document_upload_bytes()
            if callable(max_document_upload_bytes) else max_document_upload_bytes
        )
        if not 1 <= initial_upload_limit <= MAX_DOCUMENT_SIZE:
            raise ValueError("max_document_upload_bytes is outside the supported range")
        self._document_upload_limit = max_document_upload_bytes
        self._reconciled_file_limit = max_reconciled_files
        self._embedding = embedding_service
        self._reader = reader or DocumentReader(
            postgres_client,
            project_id,
            readable_project_ids=readable_project_ids,
        )
        self._writer = writer or DocumentWriter(postgres_client, project_id)
        self._run_blocking = blocking_runner
        self._filesystem_factory = filesystem_factory
        self._reconciliation_fingerprints: dict[
            str, tuple[int, int, str | None]
        ] = {}
        self._reconciliation_settings: FolderScanSettings | None = None
        self._reconciliation_run_count = 0
        self._scratch_swept = False
        if indexer is None:
            indexing_policy = DocumentIndexPolicy.capture(
                inline_index_max_bytes=inline_index_max_bytes,
            )
            indexer = DocumentIndexer(
                project_id=project_id,
                reader=self._reader,
                writer=self._writer,
                embedding_service=embedding_service,
                policy=indexing_policy,
                blocking_runner=blocking_runner,
                background_work=background_work,
                filesystem=self._filesystem,
            )
        self._indexer = indexer
        if not isinstance(document_rerank_enabled, bool):
            raise ValueError("document_rerank_enabled must be a boolean")
        if (
            not isinstance(document_rerank_candidates, int)
            or isinstance(document_rerank_candidates, bool)
            or not 1 <= document_rerank_candidates <= 50
        ):
            raise ValueError("document_rerank_candidates must be between 1 and 50")
        self._document_rerank_enabled = document_rerank_enabled
        self._document_rerank_candidates = document_rerank_candidates
        if (
            not isinstance(reconciliation_interval_seconds, int)
            or isinstance(reconciliation_interval_seconds, bool)
            or reconciliation_interval_seconds < 10
        ):
            raise ValueError("reconciliation_interval_seconds must be at least 10")
        if self._filesystem_factory is not None:
            self._indexer.set_reconciliation_callback(
                self.reconcile_project_files,
                interval_seconds=reconciliation_interval_seconds,
            )

    def _max_reconciled_files(self) -> int:
        value = self._reconciled_file_limit
        return value() if callable(value) else value

    def _max_document_upload_bytes(self) -> int:
        value = self._document_upload_limit
        return value() if callable(value) else value

    @property
    def _filesystem(self) -> ProjectFilesystem | None:
        if self._filesystem_factory is None:
            return None
        return self._filesystem_factory.for_project(self.project_id)

    @asynccontextmanager
    async def _owned_file_mutation(
        self, filesystem: ProjectFilesystem
    ) -> AsyncIterator[_MutationLease]:
        """Keep filesystem and catalog changes in one project mutation order."""
        acquire = asyncio.create_task(
            asyncio.to_thread(filesystem.acquire_mutation_lease)
        )
        try:
            lease = await asyncio.shield(acquire)
        except asyncio.CancelledError:
            try:
                lease = await settle_owned_task(acquire)
            except Exception:
                pass
            else:
                await settle_owned_task(
                    asyncio.create_task(
                        asyncio.to_thread(filesystem.release_mutation_lease, lease)
                    )
                )
            raise
        try:
            yield lease
        finally:
            await settle_owned_task(
                asyncio.create_task(
                    asyncio.to_thread(filesystem.release_mutation_lease, lease)
                )
            )

    async def reconcile_project_files(self) -> Dict[str, int]:
        """Bring the manual-document catalog into line with the local project tree.

        Reconciliation deliberately uses the existing folder admission policy so
        ignored, generated, sensitive, binary, and oversized files do not enter
        the document catalog merely because an editor created them locally.
        """
        return await self._reconcile_project_files()

    async def _reconcile_project_files(
        self, *, lease: _MutationLease | None = None
    ) -> Dict[str, int]:
        filesystem = self._filesystem
        if filesystem is None:
            return {"created": 0, "changed": 0, "deleted": 0, "excluded": 0}
        if not self._scratch_swept:
            # Once per process, before the scan's generation is read: only an
            # earlier, crashed process leaves atomic-write scratch behind.
            self._scratch_swept = True
            await self._run_blocking(_remove_stale_write_scratch, filesystem, lease)

        scan_generation = await self._run_blocking(
            filesystem.get_mutation_generation, _lease=lease
        )

        settings = await self.get_scan_settings()
        if settings != self._reconciliation_settings:
            self._reconciliation_fingerprints.clear()
        current_rows = await self._reader.list_documents_for_reconciliation(
            limit=self._max_reconciled_files() + 1,
        )
        current = {row["relative_path"]: row for row in current_rows}
        if len(current) > self._max_reconciled_files():
            raise RuntimeError(
                "document catalog reconciliation exceeds the "
                f"{self._max_reconciled_files()}-file limit "
                "(developer_settings.documents.max_reconciled_files)"
            )
        skip_directory = _excluded_directory_check(settings, current)
        paths = await self._run_blocking(
            lambda: list(filesystem.iter_paths(
                limit=self._max_reconciled_files() + 1, skip_directory=skip_directory,
                include_unreadable=True,
            ))
        )
        unreadable = [path for path in paths if path.access != "readable"]
        paths = [path for path in paths if path.access == "readable"]
        if len(paths) > self._max_reconciled_files():
            raise RuntimeError(
                "project filesystem reconciliation exceeds the "
                f"{self._max_reconciled_files()}-file limit "
                "(developer_settings.documents.max_reconciled_files)"
            )
        reserved_paths = [path for path in paths if is_controlled_context_file(path.relative_path)]
        paths = [path for path in paths if not is_controlled_context_file(path.relative_path)]
        # A cataloged file the server may no longer read (permissions, a
        # folder it may not list, a lock held by another program) keeps its
        # row and index, marked unreadable, instead of looking deleted. The
        # mark clears once the file can be read again.
        retained_unreadable = _unreadable_catalog_rows(
            current, unreadable, {path.relative_path for path in [*paths, *reserved_paths]}
        )
        newly_unreadable = [
            str(row["document_id"]) for row in retained_unreadable.values()
            if row.get("unreadable_since") is None
        ]
        readable_again = [
            str(row["document_id"]) for relative_path, row in current.items()
            if row.get("unreadable_since") is not None
            and relative_path not in retained_unreadable
        ]

        self._reconciliation_run_count += 1
        full_hash_sweep = (
            not self._reconciliation_fingerprints
            or self._reconciliation_run_count % _RECONCILIATION_FULL_HASH_INTERVAL == 0
        )
        path_fingerprints = {
            path.relative_path: (path.size_bytes, path.modified_ns)
            for path in [*paths, *reserved_paths]
        }
        if (
            not full_hash_sweep
            and not newly_unreadable
            and not readable_again
            and path_fingerprints.keys() == self._reconciliation_fingerprints.keys()
        ):
            unchanged = all(
                self._reconciliation_fingerprints[path][:2] == fingerprint
                for path, fingerprint in path_fingerprints.items()
            )
            catalog_unchanged = all(
                row["relative_path"] in path_fingerprints
                and self._reconciliation_fingerprints[row["relative_path"]][2]
                == row["content_hash"]
                for row in current.values()
                if row["relative_path"] not in retained_unreadable
            ) and all(
                path in current
                for path, fingerprint in self._reconciliation_fingerprints.items()
                if fingerprint[2] is not None
            )
            if unchanged and catalog_unchanged:
                return {
                    "created": 0,
                    "changed": 0,
                    "deleted": 0,
                    "excluded": sum(
                        fingerprint[2] is None
                        for fingerprint in self._reconciliation_fingerprints.values()
                    ),
                }

        for relative_path in retained_unreadable:
            del current[relative_path]
        entries: list[FolderScanPathEntry] = []
        next_fingerprints: dict[str, tuple[int, int, str | None]] = {
            path.relative_path: (path.size_bytes, path.modified_ns, None)
            for path in reserved_paths
        }
        direct_files: dict[str, tuple[Any, str, int]] = {}
        oversized_paths = 0
        pending_admissions = 0
        for path in paths:
            existing = current.get(path.relative_path)
            direct = existing is not None and not existing.get("scan_managed", False)
            max_bytes = MAX_DOCUMENT_SIZE if direct else settings.max_document_size_bytes
            if path.size_bytes > max_bytes:
                next_fingerprints[path.relative_path] = (
                    path.size_bytes,
                    path.modified_ns,
                    None,
                )
                oversized_paths += 1
                continue
            if existing is None:
                pending_hash = await self._run_blocking(
                    filesystem.pending_admission_hash, path.relative_path
                )
                if pending_hash is not None:
                    pending_content = await self._run_blocking(
                        filesystem.read_bytes,
                        path.relative_path,
                        max_bytes=max_bytes,
                    )
                    if pending_hash == hashlib.sha256(pending_content).hexdigest():
                        next_fingerprints[path.relative_path] = (
                            path.size_bytes, path.modified_ns, None
                        )
                        pending_admissions += 1
                        continue
            if direct:
                content = await self._run_blocking(
                    filesystem.read_bytes,
                    path.relative_path,
                    max_bytes=max_bytes,
                )
                direct_files[path.relative_path] = (
                    path, hashlib.sha256(content).hexdigest(), len(content)
                )
                # A directly uploaded .gitignore still defines rules for files
                # discovered next to it, but is not subject to those rules.
                if PurePosixPath(path.relative_path).name != ".gitignore":
                    continue
            entries.append(
                FolderScanPathEntry(
                    relative_path=path.relative_path, size_bytes=path.size_bytes
                )
            )
        preview = await self._run_blocking(
            build_folder_preview,
            self.project_id,
            entries,
            settings,
            [],
            content_loader=lambda relative_path, _size: filesystem.read_bytes(
                relative_path,
                max_bytes=(
                    MAX_DOCUMENT_SIZE
                    if relative_path in direct_files
                    else settings.max_document_size_bytes
                ),
            ),
        )
        desired = {entry.relative_path: entry for entry in preview.included}
        for relative_path in direct_files:
            desired.pop(relative_path, None)
        created_rows: list[Dict[str, Any]] = []
        changed_rows: list[Dict[str, Any]] = []
        for relative_path, (path, content_hash, content_size) in direct_files.items():
            existing = current.pop(relative_path)
            next_fingerprints[relative_path] = (
                path.size_bytes, path.modified_ns, content_hash
            )
            if existing["content_hash"] != content_hash:
                changed_rows.append(
                    {
                        "document_id": str(existing["document_id"]),
                        "original_name": existing["original_name"],
                        "extension": existing["extension"],
                        "size_bytes": content_size,
                        "content_hash": content_hash,
                    }
                )
        for path in paths:
            if path.relative_path in direct_files:
                continue
            preview_entry = desired.get(path.relative_path)
            if preview_entry is not None:
                next_fingerprints[path.relative_path] = (
                    path.size_bytes,
                    path.modified_ns,
                    preview_entry.content_hash,
                )
            elif path.relative_path not in next_fingerprints:
                next_fingerprints[path.relative_path] = (
                    path.size_bytes,
                    path.modified_ns,
                    None,
                )

        now = get_now_iso()
        for relative_path, preview_entry in desired.items():
            existing = current.pop(relative_path, None)
            if existing is not None and existing["content_hash"] == preview_entry.content_hash:
                continue
            if existing is not None:
                changed_rows.append(
                    {
                        "document_id": str(existing["document_id"]),
                        "original_name": preview_entry.original_name,
                        "extension": preview_entry.extension,
                        "size_bytes": preview_entry.size_bytes,
                        "content_hash": preview_entry.content_hash,
                    }
                )
            else:
                created_rows.append(
                    {
                        "document_id": str(uuid.uuid4()),
                        "original_name": preview_entry.original_name,
                        "relative_path": relative_path,
                        "extension": preview_entry.extension,
                        "size_bytes": preview_entry.size_bytes,
                        "content_hash": preview_entry.content_hash,
                    }
                )
        deleted_document_ids = [
            str(document["document_id"]) for document in current.values()
        ]
        async def apply_under_lease(active_lease: _MutationLease) -> bool:
            current_generation = await self._run_blocking(
                filesystem.get_mutation_generation, _lease=active_lease
            )
            if current_generation != scan_generation:
                # The scan predates another file edit; let the next pass rescan.
                self._reconciliation_fingerprints.clear()
                return False
            apply = asyncio.create_task(
                self._writer.apply_filesystem_reconciliation(
                    created=created_rows,
                    changed=changed_rows,
                    deleted_document_ids=deleted_document_ids,
                    updated_at=now,
                    unreadable_document_ids=newly_unreadable,
                    readable_document_ids=readable_again,
                )
            )
            try:
                await asyncio.shield(apply)
            except asyncio.CancelledError:
                try:
                    await settle_owned_task(apply)
                finally:
                    self._reconciliation_fingerprints.clear()
                raise
            except Exception:
                self._reconciliation_fingerprints.clear()
                raise
            self._reconciliation_fingerprints = next_fingerprints
            self._reconciliation_settings = settings
            return True

        if lease is None:
            async with self._owned_file_mutation(filesystem) as acquired_lease:
                applied = await apply_under_lease(acquired_lease)
        else:
            applied = await apply_under_lease(lease)
        excluded = (
            preview.summary.excluded_count + len(reserved_paths)
            + oversized_paths + pending_admissions
        )
        if not applied:
            return {"created": 0, "changed": 0, "deleted": 0, "excluded": excluded}
        created = len(created_rows)
        changed = len(changed_rows)
        deleted = len(deleted_document_ids)
        if created or changed or deleted:
            self._indexer.wake_pending_indexes()
        return {
            "created": created,
            "changed": changed,
            "deleted": deleted,
            "excluded": excluded,
        }

    async def _reconcile_owned_file_changes(
        self,
        *,
        upserts: Dict[str, bytes],
        removed_paths: Iterable[str] = (),
        lease: _MutationLease,
    ) -> None:
        """Apply the policy to edited paths without walking the whole tree."""
        removed = {normalize_relative_path(path, path) for path in removed_paths}
        affected = {*upserts, *removed}
        for relative_path in affected:
            self._reconciliation_fingerprints.pop(relative_path, None)
        if any(PurePosixPath(path).name == ".gitignore" for path in affected):
            # An ignore-rule edit can change the admission of any old path.
            self._reconciliation_fingerprints.clear()
            await self._reconcile_project_files(lease=lease)
            return

        settings = await self.get_scan_settings()
        current_rows = await self._reader.list_documents_for_reconciliation(
            limit=self._max_reconciled_files() + 1
        )
        if len(current_rows) > self._max_reconciled_files():
            raise RuntimeError("document catalog reconciliation exceeds the file safety limit")
        current = {row["relative_path"]: row for row in current_rows}

        # Preview needs the relevant ignore files even when they were not edited.
        rule_paths: set[str] = set()
        if settings.respect_gitignore:
            for path in upserts:
                parts = PurePosixPath(path).parts[:-1]
                rule_paths.add(".gitignore")
                for depth in range(1, len(parts) + 1):
                    rule_paths.add("/".join((*parts[:depth], ".gitignore")))
        entries = [FolderUploadEntry(relative_path=path, content=content) for path, content in upserts.items()]
        filesystem = self._require_filesystem()
        for path in sorted(rule_paths - upserts.keys()):
            try:
                content = await self._run_blocking(
                    filesystem.read_bytes, path, max_bytes=settings.max_document_size_bytes
                )
            except FileNotFoundError:
                continue
            entries.append(FolderUploadEntry(relative_path=path, content=content))

        # The preview handles file-level and ignore rules. Existing scan rows
        # consume the real count/byte budget below; rule-only entries do not.
        preview_settings = settings.model_copy(
            update={
                "max_file_count": max(settings.max_file_count, len(entries)),
                "max_total_size_bytes": max(
                    settings.max_total_size_bytes,
                    sum(len(entry.content) for entry in entries),
                ),
            }
        )
        preview = await self.preview_folder(
            folder_name=self.project_id, entries=entries, settings=preview_settings
        )
        included = {entry.relative_path: entry for entry in preview.included}
        scan_rows = [
            row for row in current_rows
            if row.get("scan_managed", False) and row["relative_path"] not in affected
        ]
        accepted_count = len(scan_rows)
        accepted_bytes = sum(row["size_bytes"] for row in scan_rows)
        created_rows: list[Dict[str, Any]] = []
        changed_rows: list[Dict[str, Any]] = []
        deleted_document_ids: list[str] = []
        for path in sorted(upserts):
            existing = current.get(path)
            content = upserts[path]
            if existing is not None and not existing.get("scan_managed", False):
                content_hash = hashlib.sha256(content).hexdigest()
                if existing["content_hash"] != content_hash:
                    changed_rows.append(
                        {
                            "document_id": str(existing["document_id"]),
                            "original_name": existing["original_name"],
                            "extension": existing["extension"],
                            "size_bytes": len(content),
                            "content_hash": content_hash,
                        }
                    )
                continue
            entry = included.get(path)
            if entry is not None and (
                accepted_count >= settings.max_file_count
                or accepted_bytes + len(content) > settings.max_total_size_bytes
            ):
                # Existing rows may include a later lexical path. Reevaluate
                # the complete manifest so both routes choose the same winner.
                self._reconciliation_fingerprints.clear()
                await self._reconcile_project_files(lease=lease)
                return
            if entry is None:
                if existing is not None:
                    deleted_document_ids.append(str(existing["document_id"]))
                continue
            accepted_count += 1
            accepted_bytes += len(content)
            if existing is None:
                created_rows.append(
                    {
                        "document_id": str(uuid.uuid4()),
                        "original_name": entry.original_name,
                        "relative_path": path,
                        "extension": entry.extension,
                        "size_bytes": entry.size_bytes,
                        "content_hash": entry.content_hash,
                    }
                )
            elif existing["content_hash"] != entry.content_hash:
                changed_rows.append(
                    {
                        "document_id": str(existing["document_id"]),
                        "original_name": entry.original_name,
                        "extension": entry.extension,
                        "size_bytes": entry.size_bytes,
                        "content_hash": entry.content_hash,
                    }
                )
        deleted_document_ids.extend(
            str(current[path]["document_id"])
            for path in removed
            if path in current
        )
        await self._writer.apply_filesystem_reconciliation(
            created=created_rows,
            changed=changed_rows,
            deleted_document_ids=list(dict.fromkeys(deleted_document_ids)),
            updated_at=get_now_iso(),
        )
        if created_rows or changed_rows or deleted_document_ids:
            self._indexer.wake_pending_indexes()

    @staticmethod
    async def _rollback_file_on_catalog_failure(
        catalog_work: Awaitable[Any],
        restore_file: Callable[[], Awaitable[Any]],
    ) -> Any:
        """Restore the source under its mutation lease if catalog work fails."""
        try:
            return await catalog_work
        except (Exception, asyncio.CancelledError):
            try:
                await settle_owned_task(asyncio.create_task(restore_file()))
            except Exception as restore_error:
                logger.exception("Could not restore project file after catalog failure")
                raise RuntimeError(
                    "Document catalog update failed and source rollback failed"
                ) from restore_error
            raise

    async def grep_project_files(
        self,
        text: str,
        *,
        path_prefix: Optional[str] = None,
        case_sensitive: bool = False,
        max_matches: int = 30,
    ) -> Dict:
        """Find lines containing ``text`` in the project's text files, without
        the index, for code that is read directly. Skips excluded and hidden
        folders, files that may hold credentials, and the Context file."""
        if not isinstance(text, str) or not text.strip() or len(text) > 200:
            raise ValueError("text must be 1 to 200 characters")
        if not isinstance(max_matches, int) or isinstance(max_matches, bool) or not 1 <= max_matches <= 100:
            raise ValueError("max_matches must be between 1 and 100")
        filesystem = self._require_filesystem()
        prefix = None
        if path_prefix is not None and path_prefix.strip() not in {"", "."}:
            prefix = normalize_relative_path(path_prefix, path_prefix).rstrip("/")
        skip = _excluded_directory_check(await self.get_scan_settings(), {})
        needle = text if case_sensitive else text.casefold()

        def search() -> Dict:
            matches: list[Dict] = []
            for path in filesystem.iter_paths(skip_directory=skip):
                relative = path.relative_path
                if prefix is not None and relative != prefix and not relative.startswith(prefix + "/"):
                    continue
                if (
                    is_controlled_context_file(relative)
                    or matches_pattern(relative.lower(), SENSITIVE_FILE_PATTERNS)
                    or path.size_bytes > _GREP_MAX_FILE_BYTES
                ):
                    continue
                try:
                    payload = filesystem.read_bytes(relative)
                    content = payload.decode("utf-8")
                except (UnicodeDecodeError, OSError, ValueError):
                    continue
                content_hash = None
                for number, line in enumerate(split_lines(content), start=1):
                    if needle in (line if case_sensitive else line.casefold()):
                        # Which version of the file matched, for source refs.
                        content_hash = content_hash or hashlib.sha256(payload).hexdigest()
                        matches.append({
                            "path": relative, "line": number, "text": line[:300],
                            "content_hash": content_hash,
                        })
                        if len(matches) >= max_matches:
                            return {"matches": matches, "truncated": True}
            return {"matches": matches, "truncated": False}

        return await self._run_blocking(search)

    async def list_project_files(
        self,
        *,
        path_prefix: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict]:
        """List bounded regular files in this project's canonical local tree."""
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 100:
            raise ValueError("limit must be between 1 and 100")
        filesystem = self._filesystem
        if filesystem is None:
            return []
        normalized_prefix = None
        if path_prefix is not None and path_prefix.strip() not in {"", "."}:
            normalized_prefix = normalize_relative_path(path_prefix, path_prefix).rstrip("/")
        paths = await self._run_blocking(lambda: list(filesystem.iter_paths()))
        paths = [
            path for path in paths if not is_controlled_context_file(path.relative_path)
        ]
        if normalized_prefix is not None:
            paths = [
                path
                for path in paths
                if path.relative_path == normalized_prefix
                or path.relative_path.startswith(normalized_prefix + "/")
            ]
        selected_paths = paths[:limit]
        files = await self._run_blocking(
            lambda: [
                filesystem.read_file(path.relative_path)
                for path in selected_paths
            ]
        )
        return [
            {
                "relative_path": file.relative_path,
                "original_name": PurePosixPath(file.relative_path).name,
                "extension": document_extension(file.relative_path),
                "size_bytes": file.size_bytes,
                "content_hash": file.content_hash,
            }
            for file in files
        ]

    async def read_project_file(
        self,
        path: str,
        *,
        start_line: int = 1,
        end_line: Optional[int] = None,
        max_characters: int = MAX_READ_CHARACTERS,
    ) -> Dict:
        """Read a bounded UTF-8 file slice from this project's local tree."""
        if not isinstance(start_line, int) or isinstance(start_line, bool) or start_line < 1:
            raise ValueError("start_line must be a positive integer")
        if end_line is not None and (
            not isinstance(end_line, int)
            or isinstance(end_line, bool)
            or end_line < start_line
            or end_line - start_line + 1 > MAX_READ_LINES
        ):
            raise ValueError(f"end_line must select at most {MAX_READ_LINES} lines")
        if (
            not isinstance(max_characters, int)
            or isinstance(max_characters, bool)
            or not 1 <= max_characters <= MAX_READ_CHARACTERS
        ):
            raise ValueError(
                f"max_characters must be between 1 and {MAX_READ_CHARACTERS}"
            )
        filesystem = self._filesystem
        if filesystem is None:
            raise RuntimeError("No local project filesystem is configured")
        normalized_path = normalize_relative_path(path, path)
        self._require_unreserved_context_path(normalized_path)
        content = await self._run_blocking(filesystem.read_bytes, normalized_path)
        try:
            text = content.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError("project file is not UTF-8 text") from exc
        lines = split_lines(text, keepends=True) or [text]
        if start_line > len(lines):
            raise ValueError(f"start_line {start_line} exceeds document length {len(lines)}")
        requested_end = min(
            end_line or start_line + MAX_READ_LINES - 1,
            len(lines),
        )
        selected_lines = lines[start_line - 1 : requested_end]
        selected = "".join(selected_lines)
        character_truncated = len(selected) > max_characters
        if character_truncated:
            # Keep whole lines, so end_line names only lines actually returned.
            kept: list[str] = []
            size = 0
            for line in selected_lines:
                if size + len(line) > max_characters:
                    break
                kept.append(line)
                size += len(line)
            if not kept:
                kept = [selected_lines[0][:max_characters]]
            selected = "".join(kept)
            requested_end = start_line + len(kept) - 1
        return {
            "relative_path": normalized_path,
            "original_name": PurePosixPath(normalized_path).name,
            "content": selected,
            "content_hash": hashlib.sha256(content).hexdigest(),
            "start_line": start_line,
            "end_line": requested_end,
            "total_lines": len(lines),
            "truncated": character_truncated or requested_end < len(lines),
        }

    async def read_project_brief(self) -> Optional[str]:
        """Read the user-owned ``PROJECT.md`` brief without waiting for indexing.

        The engine-maintained ``CONTEXT.md`` projection is deliberately handled
        by the controlled Context component instead of this generic file API.
        """
        filesystem = self._filesystem
        if filesystem is None:
            raise RuntimeError("No local project filesystem is configured")
        try:
            content = await self._run_blocking(filesystem.read_bytes, PROJECT_FILE_PATH)
        except FileNotFoundError:
            return None
        try:
            text = content.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError("PROJECT.md is not UTF-8 text") from exc
        # The brief is read whole, not through the agent's line-window file
        # reader; only an oversized brief is cut, and the agent is told so.
        if len(text) <= MAX_READ_CHARACTERS:
            return text
        return (
            text[:MAX_READ_CHARACTERS]
            + f"\n\n[PROJECT.md was truncated to its first {MAX_READ_CHARACTERS} characters.]"
        )

    @_settle_file_operation
    async def create_project_file(
        self, path: str, content: str, *, derived_from_web: bool = False
    ) -> Dict:
        """Create a text project file and update its document catalog row."""
        payload = self._validate_project_file_content(path, content)
        filesystem = self._require_filesystem()
        normalized_path = normalize_relative_path(path, path)
        self._require_unreserved_context_path(normalized_path)
        async with self._owned_file_mutation(filesystem) as lease:
            await self._run_blocking(
                filesystem.write_bytes, normalized_path, payload, _lease=lease
            )
            await self._rollback_file_on_catalog_failure(
                self._catalog_written_file(
                    normalized_path, payload, lease=lease, derived_from_web=derived_from_web
                ),
                lambda: self._run_blocking(
                    filesystem.delete_file,
                    normalized_path,
                    expected_content_hash=hashlib.sha256(payload).hexdigest(),
                    _lease=lease,
                ),
            )
            return await self._with_index_notice(
                await self.read_project_file(normalized_path), len(payload)
            )

    async def _with_index_notice(self, result: Dict, size_bytes: int) -> Dict:
        """Tell the writer when a saved file was left out of search, so it
        does not expect document search to find it."""
        rows = await self._reader.fetch_project_documents_for_paths(
            relative_paths=[result["relative_path"]]
        )
        if rows:
            return result
        limit = (await self.get_scan_settings()).max_document_size_bytes
        reason = (
            f"at {_megabytes(size_bytes)} it is over the project's "
            f"{_megabytes(limit)} limit for indexing"
            if size_bytes > limit
            else "the project's scan rules leave it out (an ignore file, a "
            "sensitive name, its file type, or the project's file limits)"
        )
        return {
            **result,
            "index_warning": (
                f"Saved, but not indexed: {reason}. Document search will not "
                "find it; read it with read_project_file."
            ),
        }

    async def _catalog_written_file(
        self, path: str, payload: bytes, *, lease, derived_from_web: bool
    ) -> None:
        await self._reconcile_owned_file_changes(upserts={path: payload}, lease=lease)
        if derived_from_web:
            await self._writer.mark_derived_from_web([path])

    @_settle_file_operation
    async def update_project_file(
        self,
        path: str,
        content: str,
        *,
        expected_content_hash: str,
        derived_from_web: bool = False,
    ) -> Dict:
        """Replace a text project file only when its caller has the current hash."""
        payload = self._validate_project_file_content(path, content)
        filesystem = self._require_filesystem()
        normalized_path = normalize_relative_path(path, path)
        self._require_unreserved_context_path(normalized_path)
        async with self._owned_file_mutation(filesystem) as lease:
            previous = await self._run_blocking(filesystem.read_bytes, normalized_path)
            await self._run_blocking(
                filesystem.write_bytes,
                normalized_path,
                payload,
                overwrite=True,
                expected_content_hash=expected_content_hash,
                _lease=lease,
            )
            await self._rollback_file_on_catalog_failure(
                self._catalog_written_file(
                    normalized_path, payload, lease=lease, derived_from_web=derived_from_web
                ),
                lambda: self._run_blocking(
                    filesystem.write_bytes,
                    normalized_path,
                    previous,
                    overwrite=True,
                    expected_content_hash=hashlib.sha256(payload).hexdigest(),
                    _allow_empty=True,
                    _lease=lease,
                ),
            )
            return await self._with_index_notice(
                await self.read_project_file(normalized_path), len(payload)
            )

    @_settle_file_operation
    async def append_project_file(
        self,
        path: str,
        content: str,
        *,
        expected_content_hash: str,
        derived_from_web: bool = False,
    ) -> Dict:
        """Append text to a project file under the same stale-write guard."""
        if not isinstance(content, str) or not content:
            raise ValueError("content must not be empty")
        filesystem = self._require_filesystem()
        normalized_path = normalize_relative_path(path, path)
        self._require_unreserved_context_path(normalized_path)
        async with self._owned_file_mutation(filesystem) as lease:
            current = await self._run_blocking(filesystem.read_bytes, normalized_path)
            payload = current + content.encode("utf-8")
            self._validate_project_file_bytes(normalized_path, payload)
            await self._run_blocking(
                filesystem.write_bytes,
                normalized_path,
                payload,
                overwrite=True,
                expected_content_hash=expected_content_hash,
                _lease=lease,
            )
            await self._rollback_file_on_catalog_failure(
                self._catalog_written_file(
                    normalized_path, payload, lease=lease, derived_from_web=derived_from_web
                ),
                lambda: self._run_blocking(
                    filesystem.write_bytes,
                    normalized_path,
                    current,
                    overwrite=True,
                    expected_content_hash=hashlib.sha256(payload).hexdigest(),
                    _allow_empty=True,
                    _lease=lease,
                ),
            )
            return await self._with_index_notice(
                await self.read_project_file(normalized_path), len(payload)
            )

    @_settle_file_operation
    async def move_project_file(
        self,
        source_path: str,
        destination_path: str,
        *,
        expected_content_hash: str,
    ) -> Dict:
        """Move a project file to an unused path under optimistic concurrency."""
        filesystem = self._require_filesystem()
        source = normalize_relative_path(source_path, source_path)
        destination = normalize_relative_path(destination_path, destination_path)
        self._require_unreserved_context_path(source)
        self._require_unreserved_context_path(destination)
        self._validate_project_file_extension(destination)
        async with self._owned_file_mutation(filesystem) as lease:
            moved_content = await self._run_blocking(
                filesystem.read_bytes, source, max_bytes=MAX_DOCUMENT_SIZE
            )
            await self._run_blocking(
                filesystem.move_file,
                source,
                destination,
                expected_content_hash=expected_content_hash,
                _lease=lease,
            )
            await self._rollback_file_on_catalog_failure(
                self._reconcile_owned_file_changes(
                    upserts={destination: moved_content},
                    removed_paths=(source,),
                    lease=lease,
                ),
                lambda: self._run_blocking(
                    filesystem.move_file,
                    destination,
                    source,
                    expected_content_hash=hashlib.sha256(moved_content).hexdigest(),
                    _lease=lease,
                ),
            )
            return await self._with_index_notice(
                await self.read_project_file(destination), len(moved_content)
            )

    @_settle_file_operation
    async def delete_project_file(
        self,
        path: str,
        *,
        expected_content_hash: str,
    ) -> Dict:
        """Delete one project file and reconcile the durable catalog tombstone."""
        filesystem = self._require_filesystem()
        normalized_path = normalize_relative_path(path, path)
        self._require_unreserved_context_path(normalized_path)
        async with self._owned_file_mutation(filesystem) as lease:
            previous = await self._run_blocking(filesystem.read_bytes, normalized_path)
            deleted = await self._run_blocking(
                filesystem.delete_file,
                normalized_path,
                expected_content_hash=expected_content_hash,
                _lease=lease,
            )
            await self._rollback_file_on_catalog_failure(
                self._reconcile_owned_file_changes(
                    removed_paths=(normalized_path,), upserts={}, lease=lease
                ),
                lambda: self._run_blocking(
                    filesystem.write_bytes,
                    normalized_path,
                    previous,
                    _allow_empty=True,
                    _lease=lease,
                ),
            )
            return {
                "relative_path": deleted.relative_path,
                "content_hash": deleted.content_hash,
                "deleted": True,
            }

    async def create_project_folder(self, path: str) -> Dict:
        """Create an empty project directory without introducing catalog state."""
        filesystem = self._require_filesystem()
        normalized_path = normalize_relative_path(path, path)
        return {"relative_path": await self._run_blocking(filesystem.create_folder, normalized_path)}

    def _require_filesystem(self) -> ProjectFilesystem:
        filesystem = self._filesystem
        if filesystem is None:
            raise RuntimeError("No local project filesystem is configured")
        return filesystem

    @staticmethod
    def _validate_project_file_extension(path: str) -> None:
        extension = document_extension(path)
        if extension not in ACCEPTED_EXTENSIONS - {".pdf", ".docx", *IMAGE_EXTENSIONS}:
            raise ValueError("agent project files must be text, code, or configuration")

    def _validate_project_file_content(self, path: str, content: str) -> bytes:
        if not isinstance(content, str) or not content:
            raise ValueError("content must not be empty")
        payload = content.encode("utf-8")
        self._validate_project_file_bytes(path, payload)
        return payload

    def _validate_project_file_bytes(self, path: str, content: bytes) -> None:
        self._require_unreserved_context_path(normalize_relative_path(path, path))
        self._validate_project_file_extension(path)
        if len(content) > self._max_document_upload_bytes():
            raise ValueError("document exceeds the configured upload size limit")

    async def preview_folder(
        self,
        *,
        folder_name: str,
        entries: List[FolderUploadEntry | FolderScanPathEntry],
        settings: Optional[FolderScanSettings] = None,
        force_include_paths: Optional[List[str]] = None,
        content_loader: Callable[[str, int], bytes] | None = None,
    ) -> FolderPreview:
        """Scan a virtual folder manifest without storing or indexing content."""
        if not isinstance(folder_name, str) or not folder_name.strip():
            raise ValueError("folder_name must not be empty")
        validated_entries = [
            entry
            if isinstance(entry, (FolderUploadEntry, FolderScanPathEntry))
            else FolderUploadEntry.model_validate(entry)
            for entry in entries
        ]
        if settings is None:
            scan_settings = await self.get_scan_settings()
        else:
            scan_settings = settings
            if not isinstance(scan_settings, FolderScanSettings):
                scan_settings = FolderScanSettings.model_validate(scan_settings)
        return await self._run_blocking(
            build_folder_preview,
            folder_name.strip(),
            validated_entries,
            scan_settings,
            force_include_paths or [],
            content_loader=content_loader,
        )

    async def get_scan_settings(self) -> FolderScanSettings:
        """Return persisted project scan settings or validated defaults."""
        row = await self._reader.fetch_scan_settings()
        if row is None:
            return FolderScanSettings()
        return FolderScanSettings.model_validate(row["settings"])

    async def save_scan_settings(
        self,
        settings: FolderScanSettings,
    ) -> FolderScanSettings:
        """Validate and persist project scan settings."""
        validated = (
            settings
            if isinstance(settings, FolderScanSettings)
            else FolderScanSettings.model_validate(settings)
        )
        saved_at = get_now_iso()
        await self._writer.upsert_scan_settings(
            settings_json=json.dumps(validated.model_dump(mode="json")),
            saved_at=saved_at,
        )
        self._reconciliation_fingerprints.clear()
        return validated

    async def reset_scan_settings(self) -> FolderScanSettings:
        """Remove saved project settings and return defaults."""
        await self._writer.delete_scan_settings()
        self._reconciliation_fingerprints.clear()
        return FolderScanSettings()

    @staticmethod
    def _normalize_path_prefix(path_prefix: Optional[str]) -> Optional[str]:
        if path_prefix is None:
            return None
        normalized = normalize_relative_path(path_prefix, path_prefix)
        return normalized.rstrip("/")

    @staticmethod
    def _public_metadata(row: Dict) -> Dict:
        metadata = dict(row)
        for key in ("document_id", "current_snapshot_id"):
            if metadata.get(key) is not None:
                metadata[key] = str(metadata[key])
        for key in (
            "created_at",
            "updated_at",
            "indexed_at",
            "deleted_at",
            "next_index_retry_at",
            "unreadable_since",
        ):
            value = metadata.get(key)
            if isinstance(value, datetime):
                metadata[key] = value.isoformat()
        metadata.setdefault("chunk_count", 0)
        return metadata

    async def _get_visible_document(
        self,
        *,
        document_id: Optional[str],
        relative_path: Optional[str],
    ) -> Dict:
        """Resolve exactly one non-deleted document visible to this project."""
        rows = await self._reader.fetch_documents_by_reference(
            document_id=document_id,
            relative_path=relative_path,
        )
        if not rows:
            raise FileNotFoundError("Document not found")
        if relative_path is not None and len(rows) > 1:
            raise ValueError(
                "Multiple visible uploads use this relative_path; use document_id"
            )
        return rows[0]

    async def get_document_info(
        self,
        *,
        document_id: Optional[str] = None,
        relative_path: Optional[str] = None,
    ) -> Dict:
        """Return metadata for one visible document."""
        document = await self._get_visible_document(
            document_id=document_id,
            relative_path=relative_path,
        )
        return self._public_metadata(document)

    async def project_documents_for_paths(self, paths: List[str]) -> Dict[str, Dict]:
        """The active project's catalogued, non-deleted documents at these paths."""
        rows = await self._reader.fetch_project_documents_for_paths(relative_paths=paths)
        return {row["relative_path"]: self._public_metadata(row) for row in rows}

    async def excerpt_still_present(
        self, *, document_id: str, excerpt: str
    ) -> Optional[bool]:
        """Whether a cited excerpt still appears in the document's current text.

        None when that cannot be told: the document is not visible or not
        indexed, or it is a CSV, whose excerpts are re-rendered rows rather
        than the file's text.
        """
        try:
            document = await self._get_visible_document(
                document_id=document_id, relative_path=None
            )
            if str(document.get("extension") or "").lower() == ".csv":
                return None
            _, payload = await self._current_parse_snapshot(document)
        except (FileNotFoundError, DocumentNotReadyError, ValueError, RuntimeError):
            return None
        pages = payload.get("pages")
        texts = [payload["text"]]
        if isinstance(pages, list):
            texts.extend(
                page["text"]
                for page in pages
                if isinstance(page, dict) and isinstance(page.get("text"), str)
            )
        return excerpt_in_texts(excerpt, texts)

    async def _current_parse_snapshot(self, document: Dict) -> tuple[Dict, Dict]:
        snapshot = await self._reader.fetch_current_parse_snapshot(
            document_id=str(document["document_id"]),
            content_hash=document["content_hash"],
        )
        if snapshot is None:
            raise DocumentNotReadyError("Document has not been indexed")
        payload = snapshot.get("snapshot")
        if not isinstance(payload, dict) or not isinstance(payload.get("text"), str):
            raise RuntimeError("Document parse snapshot is invalid")
        return snapshot, payload

    @staticmethod
    def _snapshot_page(payload: Dict, page_number: int) -> Dict:
        pages = payload.get("pages")
        if not isinstance(pages, list):
            raise ValueError("Document snapshot has no page data")
        for page in pages:
            if isinstance(page, dict) and page.get("page_number") == page_number:
                if isinstance(page.get("text"), str):
                    return page
        raise ValueError(f"page_number {page_number} exceeds document page count {len(pages)}")

    @staticmethod
    def _page_layout_locator(page: Dict) -> Dict:
        regions = page.get("regions")
        extraction_methods = set()
        if isinstance(regions, list):
            for region in regions:
                if isinstance(region, dict) and region.get("extraction_method") in {
                    "native_text",
                    "ocr",
                    "mixed",
                    "model_interpretation",
                    "unknown",
                }:
                    extraction_methods.add(region["extraction_method"])
        extraction_method = (
            next(iter(extraction_methods))
            if len(extraction_methods) == 1
            else "mixed" if extraction_methods else "unknown"
        )
        return {
            "kind": "layout_region",
            "page": page["page_number"],
            "element_type": "page",
            "extraction_method": extraction_method,
            "coordinate_unit": "pdf_points",
            "coordinate_origin": "bottom_left",
        }

    async def read_document(
        self,
        *,
        document_id: Optional[str] = None,
        relative_path: Optional[str] = None,
        page_number: Optional[int] = None,
        start_line: int = 1,
        end_line: Optional[int] = None,
    ) -> Dict:
        """Read a bounded passage from the current immutable parse snapshot."""
        if (
            not isinstance(start_line, int)
            or isinstance(start_line, bool)
            or start_line < 1
        ):
            raise ValueError("start_line must be a positive integer")
        if end_line is not None and (
            not isinstance(end_line, int)
            or isinstance(end_line, bool)
            or end_line < start_line
        ):
            raise ValueError("end_line must be an integer at least start_line")
        if end_line is not None and end_line - start_line + 1 > MAX_READ_LINES:
            raise ValueError(
                f"read_document is limited to {MAX_READ_LINES} lines"
            )
        if page_number is not None and (
            not isinstance(page_number, int)
            or isinstance(page_number, bool)
            or page_number < 1
        ):
            raise ValueError("page_number must be a positive integer")

        document_metadata = await self._get_visible_document(
            document_id=document_id,
            relative_path=relative_path,
        )
        snapshot, payload = await self._current_parse_snapshot(document_metadata)
        extension = document_metadata["extension"].lower()
        selected_page = None
        if extension == ".pdf":
            selected_page = page_number or 1
            page = self._snapshot_page(payload, selected_page)
            text = page["text"]
            locator = self._page_layout_locator(page)
        else:
            if page_number is not None:
                raise ValueError("page_number is only supported for PDF documents")
            text = payload["text"]
            locator = None

        if extension == ".csv":
            lines = csv_data_rows(text)
            locator = {
                "kind": "csv_rows",
                "start_row": start_line,
                "end_row": end_line,
            }
        elif selected_page is None:
            lines = split_lines(text) or [text]
            locator = {
                "kind": "text_lines",
                "start_line": start_line,
                "end_line": end_line,
            }
        else:
            lines = split_lines(text) or [text]

        total_lines = len(lines)
        if start_line > total_lines:
            raise ValueError(
                f"start_line {start_line} exceeds document length {total_lines}"
            )

        requested_end = end_line or min(
            total_lines,
            start_line + MAX_READ_LINES - 1,
        )
        requested_end = min(requested_end, total_lines)
        selected = lines[start_line - 1 : requested_end]
        # Keep whole lines within the character cap, so end_line and the
        # locator name only the lines actually returned.
        numbered_lines: List[str] = []
        size = 0
        for line_number, line in enumerate(selected, start=start_line):
            entry = f"{line_number}: {line}"
            added = len(entry) + (1 if numbered_lines else 0)
            if size + added > MAX_READ_CHARACTERS:
                break
            numbered_lines.append(entry)
            size += added
        character_truncated = len(numbered_lines) < len(selected)
        if not numbered_lines:
            # The first line alone is over the cap: return its start.
            numbered_lines = [f"{start_line}: {selected[0]}"[:MAX_READ_CHARACTERS]]
        requested_end = start_line + len(numbered_lines) - 1
        if extension == ".csv":
            locator["end_row"] = requested_end
        elif selected_page is None:
            locator["end_line"] = requested_end
        content = "\n".join(numbered_lines)

        result = self._public_metadata(document_metadata)
        result.update(
            {
                "document_name": result["original_name"],
                "parse_snapshot_id": snapshot["snapshot_id"],
                "chunk_index": (
                    f"page:{selected_page}:lines:{start_line}-{requested_end}"
                    if selected_page is not None
                    else f"rows:{start_line}-{requested_end}"
                    if extension == ".csv"
                    else f"lines:{start_line}-{requested_end}"
                ),
                "content": content,
                "start_line": start_line,
                "end_line": requested_end,
                "total_lines": total_lines,
                "truncated": character_truncated or requested_end < total_lines,
                "locator": locator,
            }
        )
        if selected_page is not None:
            result["page_number"] = selected_page
            result["total_pages"] = len(payload["pages"])
        return result

    async def resolve_document_selection(
        self,
        *,
        document_id: str,
        selection: DocumentSelection,
    ) -> Dict:
        """Resolve a bounded passage from the exact snapshot the client saw."""
        document = await self._get_visible_document(
            document_id=document_id,
            relative_path=None,
        )
        if selection.content_hash != document["content_hash"]:
            raise ValueError(
                "Document selection is stale; refresh the document and select again"
            )
        if selection.parse_snapshot_id != str(document.get("current_snapshot_id") or ""):
            raise ValueError(
                "Document selection is stale; refresh the document and select again"
            )

        extension = str(document["extension"]).lower()
        locator = selection.locator
        if isinstance(locator, LayoutRegionLocator):
            if extension != ".pdf":
                raise ValueError("Layout-region selections require a PDF document")
            result = await self.read_document(
                document_id=str(document["document_id"]),
                page_number=locator.page,
            )
            if result["end_line"] != result["total_lines"]:
                raise ValueError("Selected PDF page exceeds the readable passage limit")
            canonical_locator = result["locator"]
            if (
                locator.model_dump(mode="json", exclude_none=True)
                != canonical_locator
            ):
                raise ValueError(
                    "Select a current PDF page; partial layout regions are not readable yet"
                )
        elif isinstance(locator, CsvRowLocator):
            if extension != ".csv":
                raise ValueError("CSV row selections require a CSV document")
            result = await self.read_document(
                document_id=str(document["document_id"]),
                start_line=locator.start_row,
                end_line=locator.end_row,
            )
            self._require_exact_selection_range(
                result,
                start=locator.start_row,
                end=locator.end_row,
            )
            canonical_locator = dict(result["locator"])
        elif isinstance(locator, CodeLineLocator):
            if not is_code_extension(extension):
                raise ValueError("Code line selections require a source-code document")
            result = await self.read_document(
                document_id=str(document["document_id"]),
                start_line=locator.start_line,
                end_line=locator.end_line,
            )
            self._require_exact_selection_range(
                result,
                start=locator.start_line,
                end=locator.end_line,
            )
            canonical_locator = {
                "kind": "code_lines",
                "start_line": result["start_line"],
                "end_line": result["end_line"],
            }
        elif isinstance(locator, TextLineLocator):
            if extension in {".pdf", ".csv", ".ipynb", *IMAGE_EXTENSIONS}:
                raise ValueError(
                    "Text line selections are unsupported for this document format"
                )
            if is_code_extension(extension):
                raise ValueError("Source-code documents require a code line selection")
            result = await self.read_document(
                document_id=str(document["document_id"]),
                start_line=locator.start_line,
                end_line=locator.end_line,
            )
            self._require_exact_selection_range(
                result,
                start=locator.start_line,
                end=locator.end_line,
            )
            canonical_locator = dict(result["locator"])
        else:  # pragma: no cover - DocumentSelection validates the union.
            raise ValueError("Unsupported document selection locator")

        if len(result["content"]) >= MAX_READ_CHARACTERS:
            raise ValueError("Selected passage exceeds the readable character limit")
        result["locator"] = canonical_locator
        return result

    @staticmethod
    def _require_exact_selection_range(result: Dict, *, start: int, end: int) -> None:
        """Reject a requested range that had to be shortened during reading."""
        if result["start_line"] != start or result["end_line"] != end:
            raise ValueError("Selected passage is outside the current document range")

    @_settle_file_operation
    async def delete_document(
        self,
        *,
        document_id: str,
    ) -> Dict:
        """Purge document content while retaining a minimal provenance record."""
        if not isinstance(document_id, str) or not document_id.strip():
            raise ValueError("document_id must not be empty")
        document_id = document_id.strip()
        document = await self._get_visible_document(
            document_id=document_id,
            relative_path=None,
        )
        if document["project_id"] != self.project_id:
            raise FileNotFoundError("Document not found")
        filesystem = self._filesystem
        if filesystem is None:
            raise RuntimeError("Document source filesystem is not configured")
        async with self._owned_file_mutation(filesystem) as lease:
            previous = await self._run_blocking(
                filesystem.read_bytes, document["relative_path"]
            )
            await self._run_blocking(
                filesystem.delete_file,
                document["relative_path"],
                expected_content_hash=document["content_hash"],
                _lease=lease,
            )
            async def tombstone() -> Dict:
                row = await self._writer.delete_document(document_id=document_id)
                if row is None:
                    raise FileNotFoundError("Document not found")
                return row

            row = await self._rollback_file_on_catalog_failure(
                tombstone(),
                lambda: self._run_blocking(
                    filesystem.write_bytes,
                    document["relative_path"],
                    previous,
                    _allow_empty=True,
                    _lease=lease,
                ),
            )
            deleted_metadata = self._public_metadata(row)
            deleted_metadata["deleted"] = True
            return deleted_metadata

    async def add_document(
        self,
        *,
        content: bytes,
        original_name: str,
        relative_path: Optional[str] = None,
        extraction_mode: DocumentExtractionMode = "standard",
        extraction_strategy: DocumentExtractionStrategy = "auto",
    ) -> Dict:
        """Store a project document as durable queued indexing work."""
        if not isinstance(content, bytes):
            raise TypeError("content must be bytes")
        if not content:
            raise ValueError("document content must not be empty")
        if len(content) > self._max_document_upload_bytes():
            raise ValueError("document exceeds the configured upload size limit")
        original_name = original_name.strip() if original_name else original_name
        if not original_name:
            raise ValueError("original_name must not be empty")
        if "\x00" in original_name:
            raise ValueError("original_name contains an invalid null byte")
        if extraction_mode not in {"standard", "ocr"}:
            raise ValueError("Unsupported document extraction mode")
        if extraction_strategy not in {"auto", "full", "bounded"}:
            raise ValueError("Unsupported document extraction strategy")
        extension = document_extension(original_name)
        if extension not in ACCEPTED_EXTENSIONS:
            raise ValueError(
                f"Unsupported file type '{extension}'. "
                f"Accepted types include PDF, DOCX, plain text, source code, and images."
            )
        if extraction_mode == "ocr" and extension != ".pdf":
            raise ValueError("OCR extraction mode is only supported for PDF documents")
        if extraction_strategy != "auto" and extension != ".pdf":
            raise ValueError("Extraction strategies are only supported for PDF documents")
        normalized_path = normalize_relative_path(relative_path, original_name)
        self._require_unreserved_context_path(normalized_path)
        if document_extension(normalized_path) != extension:
            raise ValueError("relative_path and original_name must have the same file type")
        document_id = str(uuid.uuid4())
        content_hash = hashlib.sha256(content).hexdigest()
        created_at = get_now_iso()
        filesystem = self._filesystem
        if filesystem is None:
            raise RuntimeError("Document source filesystem is not configured")
        async with self._owned_file_mutation(filesystem) as lease:
            return await self._add_document_owned(
                filesystem=filesystem,
                lease=lease,
                content=content,
                original_name=original_name,
                normalized_path=normalized_path,
                extension=extension,
                document_id=document_id,
                content_hash=content_hash,
                extraction_mode=extraction_mode,
                extraction_strategy=extraction_strategy,
                created_at=created_at,
            )

    async def _add_document_owned(
        self,
        *,
        filesystem: ProjectFilesystem,
        lease: _MutationLease,
        content: bytes,
        original_name: str,
        normalized_path: str,
        extension: str,
        document_id: str,
        content_hash: str,
        extraction_mode: DocumentExtractionMode,
        extraction_strategy: DocumentExtractionStrategy,
        created_at: str,
    ) -> Dict:
        marker_task = asyncio.create_task(
            self._run_blocking(
                filesystem.mark_pending_admission,
                normalized_path,
                content_hash,
                _lease=lease,
            )
        )
        try:
            await asyncio.shield(marker_task)
        except asyncio.CancelledError:
            try:
                await settle_owned_task(marker_task)
            except Exception:
                pass
            else:
                await settle_owned_task(
                    asyncio.create_task(
                        self._run_blocking(
                            filesystem.clear_pending_admission,
                            normalized_path,
                            _lease=lease,
                        )
                    )
                )
            raise
        write_task = asyncio.create_task(
            self._run_blocking(
                filesystem.write_bytes, normalized_path, content, _lease=lease
            )
        )
        try:
            await asyncio.shield(write_task)
        except Exception:
            # Any failed write leaves no file, so the marker must not stay: it
            # would hide a later file at this path and refuse a re-upload.
            await settle_owned_task(
                asyncio.create_task(
                    self._run_blocking(
                        filesystem.clear_pending_admission,
                        normalized_path,
                        _lease=lease,
                    )
                )
            )
            raise
        except asyncio.CancelledError:
            try:
                await settle_owned_task(write_task)
            except Exception:
                pass  # The write failed before publishing owned bytes.
            else:
                await self._rollback_document_admission(
                    filesystem=filesystem,
                    relative_path=normalized_path,
                    content_hash=content_hash,
                    lease=lease,
                )
            raise
        insert_task = asyncio.create_task(
            self._writer.insert_document(
                document_id=document_id,
                original_name=original_name,
                relative_path=normalized_path,
                extension=extension,
                size_bytes=len(content),
                content_hash=content_hash,
                extraction_mode=extraction_mode,
                extraction_strategy=extraction_strategy,
                created_at=created_at,
            )
        )
        try:
            await asyncio.shield(insert_task)
        except asyncio.CancelledError:
            inserted = False
            try:
                await settle_owned_task(insert_task)
            except Exception:
                pass
            else:
                inserted = True
            await self._rollback_document_admission(
                filesystem=filesystem,
                relative_path=normalized_path,
                content_hash=content_hash,
                document_id=document_id if inserted else None,
                lease=lease,
            )
            raise
        except Exception:
            await self._rollback_document_admission(
                filesystem=filesystem,
                relative_path=normalized_path,
                content_hash=content_hash,
                lease=lease,
            )
            raise
        clear_task = asyncio.create_task(
            self._run_blocking(
                filesystem.clear_pending_admission,
                normalized_path,
                _lease=lease,
            )
        )
        try:
            await asyncio.shield(clear_task)
        except asyncio.CancelledError:
            await settle_owned_task(clear_task)
            raise
        except Exception:
            # A committed catalog row is authoritative: reconciliation only
            # honours a marker for a path with no row, so this one is inert.
            logger.exception("Could not clear accepted document admission marker")
        return {
            "document_id": document_id,
            "project_id": self.project_id,
            "original_name": original_name,
            "relative_path": normalized_path,
            "extension": extension,
            "size_bytes": len(content),
            "content_hash": content_hash,
            "extraction_mode": extraction_mode,
            "extraction_strategy": extraction_strategy,
            "status": "queued",
            "deleted_at": None,
            "indexed_at": None,
            "error_message": None,
            "created_at": created_at,
            "updated_at": created_at,
            "chunk_count": 0,
        }

    async def _rollback_document_admission(
        self,
        *,
        filesystem: ProjectFilesystem,
        relative_path: str,
        content_hash: str,
        document_id: str | None = None,
        lease: _MutationLease | None = None,
    ) -> None:
        """Settle compensating work even if the caller is cancelled again."""

        async def cleanup() -> None:
            if document_id is not None:
                try:
                    await self._writer.delete_document(document_id=document_id)
                except Exception:
                    logger.exception(
                        "Could not tombstone cancelled document admission"
                    )
                    return  # Keep source bytes while a live catalog row may exist.
            try:
                await self._run_blocking(
                    filesystem.delete_file,
                    relative_path,
                    expected_content_hash=content_hash,
                    _lease=lease,
                )
            except FileNotFoundError:
                pass
            except Exception:
                logger.exception(
                    "Could not roll back local document file after catalog failure"
                )
                return
            try:
                await self._run_blocking(
                    filesystem.clear_pending_admission,
                    relative_path,
                    _lease=lease,
                )
            except Exception:
                logger.exception("Could not clear rolled-back document admission marker")

        await settle_owned_task(asyncio.create_task(cleanup()))

    @staticmethod
    def _require_unreserved_context_path(path: str) -> None:
        if is_controlled_context_file(path):
            raise PermissionError(
                f"{CONTEXT_FILE_PATH} is managed through the controlled Context importer"
            )

    async def index_document(
        self,
        *,
        document_id: str,
        policy: Optional[DocumentIndexPolicy] = None,
    ) -> Dict:
        """Delegate document derivation to this project's DocumentIndexer."""

        row = await self._indexer.index_document(
            document_id=document_id,
            policy=policy,
        )
        return self._public_metadata(row)

    async def reindex_document(
        self,
        *,
        document_id: str,
        policy: Optional[DocumentIndexPolicy] = None,
    ) -> Dict:
        """Create a fresh immutable parse snapshot for one current document."""
        row = await self._indexer.reindex_document(
            document_id=document_id,
            policy=policy,
        )
        return self._public_metadata(row)

    @property
    def indexer(self) -> DocumentIndexer:
        """Expose the project-owned indexer for runtime lifecycle ownership."""

        return self._indexer

    async def submit_document(
        self,
        *,
        content: bytes,
        original_name: str,
        relative_path: Optional[str] = None,
        extraction_mode: DocumentExtractionMode = "standard",
        extraction_strategy: DocumentExtractionStrategy = "auto",
    ) -> Dict:
        """Persist a document, then index inline or admit durable background work."""
        document = await self.add_document(
            content=content,
            original_name=original_name,
            relative_path=relative_path,
            extraction_mode=extraction_mode,
            extraction_strategy=extraction_strategy,
        )
        try:
            return await self.schedule_document_index(
                document_id=document["document_id"],
            )
        except Exception:
            # Source admission already committed. Return that durable identity
            # with its current indexing state, even when inline derivation fails.
            logger.exception(
                "Document indexing failed after durable source admission {}",
                document["document_id"],
            )
            return await self.get_document_info(document_id=document["document_id"])

    async def admit_user_source(
        self,
        source: UserAttachedSource | Dict[str, Any],
        *,
        durable: bool = True,
    ) -> Dict[str, Any]:
        """Admit one user-introduced source, durably by default.

        ``durable=False`` is an explicit per-request opt-out.  The transient
        descriptor is returned to the caller so it can remain run-local; no
        catalog row, bookmark, or index entry is created in that mode.
        """
        if not isinstance(durable, bool):
            raise ValueError("durable must be a boolean")
        validated = (
            source
            if isinstance(source, (UserAttachedFile, UserAttachedUrl))
            else _USER_ATTACHED_SOURCE_ADAPTER.validate_python(source)
        )
        if isinstance(validated, UserAttachedFile):
            content_hash = hashlib.sha256(validated.content).hexdigest()
            if not durable:
                return {
                    "source_type": "file",
                    "durable": False,
                    "original_name": validated.original_name,
                    "relative_path": validated.relative_path,
                    "content_hash": content_hash,
                    "size_bytes": len(validated.content),
                }
            return await self.submit_document(
                content=validated.content,
                original_name=validated.original_name,
                relative_path=validated.relative_path,
                extraction_mode=validated.extraction_mode,
                extraction_strategy=validated.extraction_strategy,
            )

        if not durable:
            return {
                "source_type": "url",
                "durable": False,
                "url": validated.url,
                "title": validated.title,
                "summary": validated.summary,
            }
        return await self.save_web_link(
            url=validated.url,
            title=validated.title,
            summary=validated.summary,
        )

    async def schedule_document_index(
        self,
        *,
        document_id: str,
    ) -> Dict:
        """Delegate durable index admission to the project-owned indexer."""
        return self._public_metadata(
            await self._indexer.schedule_document_index(
                document_id=document_id,
            )
        )

    async def pending_index_count(self) -> int:
        return await self._indexer.pending_index_count()

    async def terminal_index_failure_count(self) -> int:
        return await self._indexer.terminal_index_failure_count()

    def indexing_snapshot_for_health(self) -> dict[str, object]:
        """Return a bounded public projection of indexing metrics."""
        return self._indexer.indexing_snapshot_for_health()

    async def resolve_focus_target(
        self,
        *,
        document_id: Optional[str] = None,
        path_prefix: Optional[str] = None,
    ) -> Dict:
        """Validate and canonicalize one visible document-focus target."""
        if document_id is not None:
            if path_prefix is not None:
                raise ValueError(
                    "document focus cannot include folder filters"
                )
            document = await self.get_document_info(
                document_id=document_id,
            )
            return {
                "target_type": "document",
                "document_id": document["document_id"],
                "relative_path": document["relative_path"],
            }

        normalized_prefix = self._normalize_path_prefix(path_prefix)
        if normalized_prefix is None:
            raise ValueError("document focus requires document_id or path_prefix")
        documents = await self.list_documents(
            path_prefix=normalized_prefix,
            limit=1,
        )
        if not documents:
            raise FileNotFoundError("Document focus target not found")
        return {
            "target_type": "subtree",
            "path_prefix": normalized_prefix,
        }

    async def save_web_link(
        self,
        *,
        url: str,
        title: str | None = None,
        summary: str | None = None,
        source_ref_id: str | None = None,
    ) -> Dict:
        """Save one intentional project bookmark without indexing its content."""
        saved_at = get_now_iso()
        candidate = SavedWebLink(
            link_id=str(uuid.uuid4()),
            project_id=self.project_id,
            url=url,
            title=title,
            summary=summary,
            created_at=saved_at,
            updated_at=saved_at,
        )
        row = await self._writer.insert_saved_web_link(
            link_id=candidate.link_id,
            url=candidate.url,
            title=candidate.title,
            summary=candidate.summary,
            created_at=saved_at,
            source_ref_id=source_ref_id,
        )
        return self._public_saved_web_link(row)

    async def promote_source(
        self,
        source: Dict[str, Any] | Any,
        *,
        title: str | None = None,
        summary: str | None = None,
    ) -> Dict:
        """Explicitly promote an assistant-observed web source to a bookmark.

        Source provenance remains message-owned unless this method is called.
        Promotion stores only the URL bookmark; it never treats a transient
        search/read excerpt as durable document content.
        """
        from common.schema.source.references import SourceReferenceCandidate
        from common.web_url import normalize_public_web_url

        candidate = (
            source
            if isinstance(source, SourceReferenceCandidate)
            else SourceReferenceCandidate.model_validate(source)
        )
        if candidate.source_kind not in {
            "web_search_result",
            "news_search_result",
            "web_page",
            "web_pdf",
        }:
            raise ValueError("only assistant-observed web sources can be promoted")
        if not candidate.canonical_url:
            raise ValueError("assistant source is missing a canonical URL")
        safe_url = normalize_public_web_url(candidate.canonical_url)
        if title is None:
            candidate_title = candidate.metadata.get("title")
            title = candidate_title if isinstance(candidate_title, str) else None
        return await self.save_web_link(
            url=safe_url,
            title=title,
            summary=summary,
            # A persisted reference says which answer found the link.
            source_ref_id=getattr(candidate, "source_ref_id", None),
        )

    async def list_saved_web_links(
        self, *, limit: int = 50, before: tuple[datetime, uuid.UUID] | None = None
    ) -> List[Dict]:
        """List this project's durable bookmarks, newest update first."""
        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or not 1 <= limit <= 1000
        ):
            raise ValueError("limit must be between 1 and 1000")
        rows = await self._reader.list_saved_web_links(limit=limit, before=before)
        return [self._public_saved_web_link(row) for row in rows]

    async def update_saved_web_link(
        self,
        *,
        link_id: str,
        title: str | None | _UnsetSavedWebLinkField = _UNSET_SAVED_WEB_LINK_FIELD,
        summary: str | None | _UnsetSavedWebLinkField = _UNSET_SAVED_WEB_LINK_FIELD,
    ) -> Dict:
        """Update supplied bookmark presentation fields without replacing others."""
        if (
            title is _UNSET_SAVED_WEB_LINK_FIELD
            and summary is _UNSET_SAVED_WEB_LINK_FIELD
        ):
            raise ValueError("provide title or summary to update a saved web link")
        normalized_link_id = self._require_saved_web_link_id(link_id)
        existing = await self._reader.fetch_saved_web_link(link_id=normalized_link_id)
        if existing is None:
            raise FileNotFoundError("Saved web link not found")
        updated_at = get_now_iso()
        candidate_data = {**existing, "updated_at": updated_at}
        if title is not _UNSET_SAVED_WEB_LINK_FIELD:
            candidate_data["title"] = title
        if summary is not _UNSET_SAVED_WEB_LINK_FIELD:
            candidate_data["summary"] = summary
        candidate = SavedWebLink(
            **candidate_data,
        )
        row = await self._writer.update_saved_web_link(
            link_id=normalized_link_id,
            title=candidate.title,
            summary=candidate.summary,
            update_title=title is not _UNSET_SAVED_WEB_LINK_FIELD,
            update_summary=summary is not _UNSET_SAVED_WEB_LINK_FIELD,
            updated_at=updated_at,
        )
        if row is None:
            raise FileNotFoundError("Saved web link not found")
        return self._public_saved_web_link(row)

    async def delete_saved_web_link(self, *, link_id: str) -> Dict:
        """Delete a bookmark without changing prior source references."""
        normalized_link_id = self._require_saved_web_link_id(link_id)
        if not await self._writer.delete_saved_web_link(link_id=normalized_link_id):
            raise FileNotFoundError("Saved web link not found")
        return {"link_id": normalized_link_id, "deleted": True}

    @staticmethod
    def _require_saved_web_link_id(link_id: str) -> str:
        if not isinstance(link_id, str) or not (normalized := link_id.strip()):
            raise ValueError("link_id must not be empty")
        return normalized

    @staticmethod
    def _public_saved_web_link(row: Dict) -> Dict:
        """Normalize one database bookmark into the public service shape."""
        return SavedWebLink.model_validate(row).model_dump(mode="json")

    async def list_documents_awaiting_index(
        self, *, path_prefix: Optional[str] = None, limit: int = 5
    ) -> List[str]:
        return await self._reader.list_documents_awaiting_index(
            path_prefix=path_prefix, limit=limit
        )

    async def list_documents(
        self,
        *,
        path_prefix: Optional[str] = None,
        limit: int = 50,
        before: tuple[datetime, uuid.UUID] | None = None,
    ) -> List[Dict]:
        """List documents visible to the current project context."""
        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or not 1 <= limit <= 1000
        ):
            raise ValueError("limit must be between 1 and 1000")
        normalized_prefix = self._normalize_path_prefix(path_prefix)
        rows = await self._reader.list_documents(
            path_prefix=normalized_prefix,
            limit=limit,
            before=before,
        )
        return [self._public_metadata(row) for row in rows]

    async def find_indexed_documents_by_name(
        self,
        document_name: str,
        *,
        path_prefix: Optional[str] = None,
    ) -> List[Dict]:
        """Resolve a name across all visible indexed documents, bounded to two."""
        if not isinstance(document_name, str) or not document_name.strip():
            raise ValueError("document_name must not be empty")
        rows = await self._reader.find_indexed_documents_by_name(
            document_name=document_name,
            path_prefix=self._normalize_path_prefix(path_prefix),
        )
        return [self._public_metadata(row) for row in rows]

    async def search(
        self,
        query: str,
        *,
        n_results: int = 5,
        document_filter: Optional[str] = None,
        relative_path: Optional[str] = None,
        path_prefix: Optional[str] = None,
    ) -> List[Dict]:
        """Search indexed chunks visible to the current project context."""
        if not isinstance(query, str) or not query.strip():
            raise ValueError("query must not be empty")
        if (
            not isinstance(n_results, int)
            or isinstance(n_results, bool)
            or not 1 <= n_results <= 50
        ):
            raise ValueError("n_results must be between 1 and 50")
        if document_filter is not None and relative_path is not None:
            raise ValueError(
                "document_filter and relative_path are mutually exclusive"
            )
        if path_prefix is not None and (
            document_filter is not None or relative_path is not None
        ):
            raise ValueError(
                "path_prefix cannot be combined with an exact document selector"
            )
        normalized_relative_path = (
            normalize_relative_path(relative_path, relative_path)
            if relative_path is not None
            else None
        )
        normalized_prefix = self._normalize_path_prefix(path_prefix)

        query_embedding = await self._embedding.encode_query(query.strip())
        if len(query_embedding) != EXPECTED_EMBEDDING_DIMENSION:
            raise ValueError(
                "Document search embeddings must have exactly "
                f"{EXPECTED_EMBEDDING_DIMENSION} dimensions"
            )

        retrieval_limit = (
            max(n_results, self._document_rerank_candidates)
            if self._document_rerank_enabled
            else n_results
        )
        rows = await self._reader.search_chunks(
            query_text=query.strip(),
            query_embedding=query_embedding,
            n_results=retrieval_limit,
            candidate_limit=min(
                HYBRID_SEARCH_MAX_CANDIDATES,
                max(
                    HYBRID_SEARCH_MIN_CANDIDATES,
                    retrieval_limit * HYBRID_SEARCH_CANDIDATE_MULTIPLIER,
                ),
            ),
            document_filter=document_filter,
            relative_path=normalized_relative_path,
            path_prefix=normalized_prefix,
        )
        if self._document_rerank_enabled and len(rows) > 1:
            try:
                rerank_inputs = [
                    "\n".join(
                        part
                        for part in (
                            f"File: {row['relative_path']}",
                            f"Symbol: {row['symbol_name']}"
                            if row.get("symbol_name")
                            else None,
                            row["content"],
                        )
                        if part
                    )
                    for row in rows
                ]
                rerank_scores = await self._embedding.rerank(
                    query.strip(), rerank_inputs
                )
                if len(rerank_scores) != len(rows):
                    raise ValueError(
                        "Document reranker returned an unexpected score count"
                    )
                rows = [
                    row
                    for row, _ in sorted(
                        zip(rows, rerank_scores),
                        key=lambda item: item[1],
                        reverse=True,
                    )
                ]
            except Exception as exc:
                logger.warning(f"Document reranking failed; using hybrid rank: {exc}")
        rows = rows[:n_results]
        results = []
        for row in rows:
            result = dict(row)
            for key in ("document_id", "snapshot_id"):
                if result.get(key) is not None:
                    result[key] = str(result[key])
            result["document_name"] = result.get("original_name")
            if result.get("score") is not None:
                result["score"] = float(result["score"])
            layout_region = result.get("layout_region")
            if isinstance(layout_region, str):
                layout_region = json.loads(layout_region)
            if isinstance(layout_region, dict):
                result["locator"] = layout_region
            results.append(result)
        return results
