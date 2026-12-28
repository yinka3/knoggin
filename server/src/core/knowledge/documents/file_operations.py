"""Project file operations of DocumentService: reconciling, reading and writing the files in a project's folder, and its scan settings."""
import asyncio
import fnmatch
import hashlib
import json
import time
import uuid
from contextlib import asynccontextmanager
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

from common.schema.document import (
    FolderPreview,
    FolderScanSettings,
    FolderUploadEntry,
)
from common.utils.lifecycle import settle_owned_task
from common.utils.time_utils import get_now_iso
from core.knowledge.documents.lines import split_lines
from core.project.project_files import (
    PROJECT_FILE_PATH,
    is_controlled_context_file,
)

from .constants import (
    ACCEPTED_EXTENSIONS,
    DEFAULT_IGNORED_DIRECTORIES,
    IMAGE_EXTENSIONS,
    MAX_DOCUMENT_SIZE,
    MAX_READ_CHARACTERS,
    MAX_READ_LINES,
    SENSITIVE_FILE_PATTERNS,
    document_extension,
)
from .filesystem import ProjectFilesystem, _MutationLease
from .scanning import (
    FolderScanPathEntry,
    build_folder_preview,
    matches_pattern,
    normalize_relative_path,
)

# Hidden temp files of atomic writes and moves (".knoggin-<hex>.tmp",
# ".knoggin-move-<hex>.tmp"). They live for milliseconds, so an hour-old one
# was left by a crash. Scans skip hidden files, so nothing else removes them.
_WRITE_SCRATCH_PATTERN = ".knoggin-*.tmp"
_WRITE_SCRATCH_STALE_NS = 60 * 60 * 1_000_000_000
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


def _megabytes(size_bytes: int) -> str:
    return f"{size_bytes / (1024 * 1024):.1f} MB"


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


class ProjectFileOperations:
    """Project file operations of DocumentService: reconciling, reading and writing the files in a project's folder, and its scan settings."""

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
