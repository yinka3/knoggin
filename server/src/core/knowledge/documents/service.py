import asyncio
import hashlib
import json
import uuid
from datetime import datetime
from typing import (
    Any,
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
    FolderScanSettings,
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
from core.knowledge.documents.file_operations import (
    ProjectFileOperations,
    _settle_file_operation,
)
from core.knowledge.documents.lines import split_lines
from core.knowledge.documents.passages import excerpt_in_texts
from core.knowledge.documents.saved_web_links import SavedWebLinks
from core.knowledge.embedding_service import EmbeddingService
from core.project.project_files import (
    CONTEXT_FILE_PATH,
    is_controlled_context_file,
)
from infrastructure.background_work import BackgroundWorkCoordinator
from infrastructure.postgres_client import PostgresClient

from .constants import (
    ACCEPTED_EXTENSIONS,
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
    document_extension,
)
from .extraction import is_code_extension
from .filesystem import ProjectFilesystem, ProjectFilesystemFactory, _MutationLease
from .indexer import DocumentIndexer
from .policy import DocumentIndexPolicy
from .scanning import (
    normalize_relative_path,
)
from .splitting import csv_data_rows

BlockingRunner = Callable[..., Awaitable[Any]]
_RECONCILIATION_MAX_FILES = 10_000


_USER_ATTACHED_SOURCE_ADAPTER = TypeAdapter(UserAttachedSource)


async def _run_in_worker(
    function: Callable[..., Any], *args: Any, **kwargs: Any
) -> Any:
    """Run CPU- or blocking-I/O work without blocking the event loop."""
    return await asyncio.to_thread(function, *args, **kwargs)


class DocumentService(SavedWebLinks, ProjectFileOperations):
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
