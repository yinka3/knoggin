"""Project-scoped durable document indexing execution."""

from __future__ import annotations

import asyncio
import hashlib
import math
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Awaitable, Callable, Dict, List, Optional

from loguru import logger

from common.exceptions import (
    DependencyError,
    LLMProviderError,
    StorageError,
    ToolExecutionError,
)
from common.schema.health import sanitize_health_details
from common.utils.time_utils import get_now, get_now_iso, parse_iso_time
from core.knowledge.db.readers.document_reader import DocumentReader
from core.knowledge.db.writers.document_writer import DocumentWriter
from core.knowledge.documents.constants import (
    EXPECTED_EMBEDDING_DIMENSION,
    MAX_ERROR_MESSAGE_LENGTH,
    READ_DIRECTLY_EXTENSIONS,
)
from core.knowledge.documents.extraction import (
    DocumentChunk,
    extract_and_split_docling_document,
    extract_and_split_document,
    locator_repair_fingerprints,
)
from core.knowledge.documents.filesystem import ProjectFilesystem
from core.knowledge.documents.policy import DocumentIndexPolicy
from core.knowledge.documents.splitting import (
    code_chunking_fingerprints,
    embedding_text,
)
from core.knowledge.embedding_service import EmbeddingService
from infrastructure.background_work import (
    BackgroundWorkCoordinator,
    BackgroundWorkRejected,
)

BlockingRunner = Callable[..., Awaitable[Any]]

_DRAIN_BATCH_SIZE = 16
_DRAIN_RETRY_SECONDS = 5.0
_DRAIN_FAILURE_RETRY_SECONDS = 1.0
_MAX_EMBEDDING_PARTS_PER_CHUNK = 64


class DocumentIndexer:
    """Owns extraction and atomic derived-data publication for one project."""

    def __init__(
        self,
        *,
        project_id: str,
        reader: DocumentReader,
        writer: DocumentWriter,
        embedding_service: EmbeddingService,
        policy: DocumentIndexPolicy,
        blocking_runner: BlockingRunner,
        background_work: Optional[BackgroundWorkCoordinator] = None,
        filesystem: ProjectFilesystem | None = None,
    ) -> None:
        self.project_id = project_id
        self._reader = reader
        self._writer = writer
        self._embedding = embedding_service
        self._policy = policy
        self._run_blocking = blocking_runner
        self._background_work = background_work
        self._filesystem = filesystem
        self._background_tasks: set[asyncio.Task] = set()
        self._document_tasks: dict[str, asyncio.Task] = {}
        self._reconciliation_callback: Callable[[], Awaitable[Dict]] | None = None
        self._reconciliation_interval_seconds: int | None = None
        self._reconciliation_task: asyncio.Task | None = None
        self._drain_task: asyncio.Task | None = None
        self._drain_wakeup = asyncio.Event()
        self._recovered_count = 0
        self._last_recovery_requeued = 0
        self._started = False
        self._stopping = False

    @property
    def policy(self) -> DocumentIndexPolicy:
        return self._policy

    def update_policy(self, policy: DocumentIndexPolicy) -> None:
        self._policy = policy

    def set_reconciliation_callback(
        self,
        callback: Callable[[], Awaitable[Dict]],
        *,
        interval_seconds: int,
    ) -> None:
        """Install the project-local reconciliation hook owned by DocumentService."""
        if (
            not isinstance(interval_seconds, int)
            or isinstance(interval_seconds, bool)
            or interval_seconds < 10
        ):
            raise ValueError("reconciliation interval must be at least 10 seconds")
        self._reconciliation_callback = callback
        self._reconciliation_interval_seconds = interval_seconds

    async def index_document(
        self,
        *,
        document_id: str,
        policy: Optional[DocumentIndexPolicy] = None,
        force: bool = False,
        reset_attempts: bool = False,
    ) -> Dict:
        """Claim, derive, and atomically publish one document's index."""

        policy = policy or self._policy
        rows = await self._reader.fetch_documents_by_reference(
            document_id=document_id,
            relative_path=None,
        )
        metadata = rows[0] if rows else None
        if metadata is None or metadata["project_id"] != self.project_id:
            raise FileNotFoundError("Document not found")
        if metadata["extension"] in READ_DIRECTLY_EXTENSIONS:
            # Code in a workspace is read directly; skip it before any embedding.
            await self._writer.apply_workspace_index_rule(
                extensions=READ_DIRECTLY_EXTENSIONS, document_id=document_id
            )
            rows = await self._reader.fetch_documents_by_reference(
                document_id=document_id, relative_path=None,
            )
            if not rows:  # deleted while the rule was applied
                raise FileNotFoundError("Document not found")
            metadata = rows[0]
            if metadata["status"] == "skipped":
                return metadata
        if metadata["status"] == "indexed" and not force:
            return metadata

        claimed = await self._writer.transition_index_status(
            document_id=document_id,
            status="indexing",
            allowed_statuses=("queued", "failed", "indexed") if force else ("queued", "failed"),
            updated_at=get_now_iso(),
            reset_attempts=reset_attempts,
        )
        if claimed is None:
            refreshed = await self._reader.fetch_documents_by_reference(
                document_id=document_id,
                relative_path=None,
            )
            if not refreshed:
                raise FileNotFoundError("Document not found")
            return refreshed[0]

        try:
            async with self._index_claim(
                document_id=document_id,
                policy=policy,
            ):
                raw_bytes = await self._source_bytes(claimed)
                if raw_bytes is None:
                    raise FileNotFoundError("Document content is missing")
                read_content_hash = hashlib.sha256(raw_bytes).hexdigest()
                if read_content_hash != claimed["content_hash"]:
                    return await self._reconcile_stale_claim(claimed)
                if claimed["extension"] in {".pdf", ".docx"}:
                    extraction = await extract_and_split_docling_document(
                        raw_bytes,
                        claimed["extension"],
                        claimed["extraction_mode"],
                        claimed["extraction_strategy"],
                    )
                else:
                    extraction = await self._run_blocking(
                        extract_and_split_document,
                        raw_bytes,
                        claimed["extension"],
                        claimed["extraction_mode"],
                    )
                chunks = extraction.chunks
                embeddings = await self._encode_embeddings(
                    [
                        embedding_text(chunk, claimed["relative_path"])
                        for chunk in chunks
                    ],
                    policy=policy,
                )
                self._validate_embeddings(embeddings, chunks)
                row = await self._writer.persist_indexed_chunks(
                    document_id=document_id,
                    chunks=chunks,
                    embeddings=embeddings,
                    parse_snapshot=extraction.snapshot,
                    indexed_at=get_now_iso(),
                    read_content_hash=read_content_hash,
                )
                if row is None:
                    return await self._reconcile_stale_claim(claimed)
                return row
        except asyncio.CancelledError:
            raise
        except FileNotFoundError:
            raise
        except Exception as exc:
            detail = str(exc).strip() or type(exc).__name__
            raise RuntimeError(
                f"Failed to index document: {detail[:MAX_ERROR_MESSAGE_LENGTH]}"
            ) from exc

    async def reindex_document(
        self,
        *,
        document_id: str,
        policy: Optional[DocumentIndexPolicy] = None,
    ) -> Dict:
        """Publish a fresh snapshot without discarding current evidence first."""

        return await self.index_document(
            document_id=document_id,
            policy=policy,
            force=True,
            reset_attempts=True,
        )

    async def _source_bytes(
        self,
        document: Dict,
    ) -> bytes | None:
        """Read current document bytes from the local project tree.

        All project documents currently resolve through the durable source route.
        """
        if self._filesystem is not None:
            return await self._run_blocking(
                self._filesystem.read_bytes,
                document["relative_path"],
            )
        raise RuntimeError("Document source filesystem is not configured")

    async def _reconcile_stale_claim(self, claimed: Dict) -> Dict:
        """Reconcile a source/catalog race without marking it as an index failure."""

        callback = self._reconciliation_callback
        if callback is None:
            raise RuntimeError("Document source changed but reconciliation is unavailable")
        await callback()
        await self._writer.requeue_index_claims(
            document_ids=[claimed["document_id"]],
            updated_at=get_now_iso(),
        )
        refreshed = await self._reader.fetch_documents_by_reference(
            document_id=None,
            relative_path=claimed["relative_path"],
        )
        if refreshed:
            return refreshed[0]
        return {
            **claimed,
            "status": "deleted",
            "indexed_at": None,
            "error_message": None,
            "chunk_count": 0,
        }

    @staticmethod
    def _validate_embedding_shape(embeddings: object, expected_count: int) -> None:
        if not isinstance(embeddings, (list, tuple)):
            raise DependencyError("Document embedding service returned a malformed batch")
        if len(embeddings) != expected_count:
            raise DependencyError("Embedding count does not match chunk count")
        if any(not isinstance(embedding, (list, tuple)) for embedding in embeddings):
            raise DependencyError("Document embedding service returned a malformed vector")

    @staticmethod
    def _validate_embeddings(
        embeddings: List[List[float]],
        chunks: List[DocumentChunk],
    ) -> None:
        DocumentIndexer._validate_embedding_shape(embeddings, len(chunks))
        if any(
            len(embedding) != EXPECTED_EMBEDDING_DIMENSION
            for embedding in embeddings
        ):
            raise DependencyError(
                "Document chunk embeddings must have exactly "
                f"{EXPECTED_EMBEDDING_DIMENSION} dimensions"
            )
        for embedding in embeddings:
            for value in embedding:
                try:
                    valid = (
                        isinstance(value, (int, float))
                        and not isinstance(value, bool)
                        and math.isfinite(value)
                    )
                except (TypeError, ValueError, OverflowError):
                    valid = False
                if not valid:
                    raise DependencyError(
                        "Document embedding service returned a non-finite or "
                        "non-JSON-native value"
                    )

    @staticmethod
    def _classify_index_failure(exc: Exception) -> tuple[str, bool]:
        """Classify the document-work boundary without retrying bad content."""
        if isinstance(exc, ToolExecutionError):
            return (
                "transient_dependency" if exc.retryable else "invalid_content",
                exc.retryable,
            )
        if isinstance(
            exc,
            # OSError covers a file missing mid-move or locked by another
            # program: worth retrying. A file that is really gone is
            # tombstoned by the next reconcile; bad content raises ValueError.
            (OSError, DependencyError, StorageError, LLMProviderError),
        ):
            return "transient_dependency", True
        return "invalid_content", False

    async def _encode_embeddings(
        self,
        values: List[str],
        *,
        policy: DocumentIndexPolicy,
    ) -> List[List[float]]:
        embeddings: List[List[float]] = []
        for start in range(0, len(values), policy.embedding_chunk_batch_size):
            batch_values = values[start : start + policy.embedding_chunk_batch_size]
            splitter = getattr(self._embedding, "split_for_embedding", None)
            if isinstance(self._embedding, EmbeddingService) and not self._embedding.has_token_limit:
                splitter = None
            groups = [splitter(value) for value in batch_values] if callable(splitter) else [
                [value] for value in batch_values
            ]
            for value, parts in zip(batch_values, groups):
                if not parts or len(parts) > _MAX_EMBEDDING_PARTS_PER_CHUNK:
                    raise ValueError("Document embedding exceeds the part budget")
                if "".join(parts) != value:
                    raise ValueError("Document embedding parts lost source text")
            flat_parts = [part for group in groups for part in group]
            part_vectors: List[List[float]] = []
            for offset in range(0, len(flat_parts), policy.embedding_chunk_batch_size):
                part_batch = flat_parts[offset : offset + policy.embedding_chunk_batch_size]
                encoded = await self._embedding.encode(part_batch)
                self._validate_embedding_shape(encoded, len(part_batch))
                part_vectors.extend(encoded)
            offset = 0
            for group in groups:
                vectors = part_vectors[offset : offset + len(group)]
                offset += len(group)
                if len(vectors) == 1:
                    embeddings.append(vectors[0])
                    continue
                width = len(vectors[0])
                if not width or any(len(vector) != width for vector in vectors):
                    raise DependencyError("Document embedding parts have inconsistent dimensions")
                pooled = [0.0] * width
                for vector in vectors:
                    norm = math.sqrt(sum(value * value for value in vector))
                    if not math.isfinite(norm) or norm == 0:
                        raise DependencyError("Document embedding parts require finite vectors")
                    for index, value in enumerate(vector):
                        pooled[index] += value / norm
                norm = math.sqrt(sum(value * value for value in pooled))
                if not math.isfinite(norm) or norm == 0:
                    raise DependencyError("Document embedding parts cannot be pooled")
                embeddings.append([value / norm for value in pooled])
        return embeddings

    @asynccontextmanager
    async def _index_claim(
        self,
        *,
        document_id: str,
        policy: DocumentIndexPolicy,
    ) -> AsyncIterator[None]:
        try:
            yield
        except asyncio.CancelledError:
            await self._writer.requeue_index_claims(
                document_ids=[document_id],
                updated_at=get_now_iso(),
            )
            raise
        except Exception as exc:
            detail = str(exc).strip() or type(exc).__name__
            failure_kind, retryable = self._classify_index_failure(exc)
            await self._writer.record_index_failure(
                document_id=document_id,
                error_message=detail[:MAX_ERROR_MESSAGE_LENGTH],
                failure_kind=failure_kind,
                retryable=retryable,
                max_attempts=policy.max_attempts,
                retry_backoff_seconds=policy.retry_backoff_seconds,
                updated_at=get_now_iso(),
            )
            self._request_drain()
            raise

    async def schedule_document_index(
        self,
        *,
        document_id: str,
    ) -> Dict:
        """Admit one durable document into inline or bounded background work."""
        if self._stopping:
            raise RuntimeError("Document indexer is stopping")
        rows = await self._reader.fetch_documents_by_reference(
            document_id=document_id,
            relative_path=None,
        )
        if not rows:
            raise FileNotFoundError("Document not found")
        document = rows[0]
        if document["project_id"] != self.project_id:
            raise FileNotFoundError("Document not found")
        if document["status"] != "queued":
            return document
        queued = document

        if (
            document["size_bytes"] <= self._policy.inline_index_max_bytes
            or self._background_work is None
        ):
            return await self.index_document(
                document_id=document_id,
                policy=self._policy,
            )

        existing = self._document_tasks.get(document_id)
        if existing is not None and not existing.done():
            return queued

        task = asyncio.create_task(
            self._background_work.submit(
                self.project_id,
                lambda: self.index_document(
                    document_id=document_id,
                    policy=self._policy,
                ),
                name="document-index",
                coalesce_key=f"document-index:{document_id}",
            ),
            name=f"document-index:{self.project_id}:{document_id}",
        )
        self._background_tasks.add(task)
        self._document_tasks[document_id] = task
        task.add_done_callback(
            lambda completed: self._observe_background_task(
                completed,
                document_id=document_id,
            )
        )
        return queued

    async def _release_index_claims(self, document_ids: List[str]) -> None:
        if not document_ids:
            return
        try:
            await self._writer.requeue_index_claims(
                document_ids=document_ids,
                updated_at=get_now_iso(),
            )
        except Exception as exc:
            logger.error(
                "Failed to release interrupted document indexing claims for {}: {}",
                self.project_id,
                exc,
            )

    def _observe_background_task(
        self,
        task: asyncio.Task,
        *,
        document_id: str,
    ) -> None:
        self._background_tasks.discard(task)
        if self._document_tasks.get(document_id) is task:
            del self._document_tasks[document_id]
        if task.cancelled():
            return
        try:
            task.result()
        except BackgroundWorkRejected as exc:
            # The work queue is full. Waking the drain loop now would only be
            # refused again at once, so wake it after a backoff instead.
            logger.warning("Document indexing remains queued: {}", exc.message)
            asyncio.get_running_loop().call_later(
                _DRAIN_FAILURE_RETRY_SECONDS, self._request_drain
            )
            return
        except Exception as exc:
            logger.error("Background document indexing failed: {}", exc)
        self._request_drain()

    def _request_drain(self) -> None:
        """Wake the project-local durable admission loop when runtime work changes."""
        if not self._started or self._stopping:
            return
        self._drain_wakeup.set()
        if self._drain_task is None or self._drain_task.done():
            self._drain_task = asyncio.create_task(
                self._drain_durable_work(),
                name=f"document-index-drain:{self.project_id}",
            )

    def wake_pending_indexes(self) -> None:
        """Request bounded durable admission after an external catalog update."""
        self._request_drain()

    async def _drain_durable_work(self) -> None:
        """Admit queued durable work in bounded batches until the project is clear."""
        try:
            while not self._stopping:
                await self._drain_wakeup.wait()
                self._drain_wakeup.clear()

                while not self._stopping:
                    try:
                        await self._admit_durable_work(_DRAIN_BATCH_SIZE)
                        if await self.pending_index_count() == 0:
                            break
                        retry_at = await self._reader.next_index_retry_at()
                        retry_time = parse_iso_time(retry_at) if retry_at is not None else None
                        if self._document_tasks:
                            # Each finished task wakes this loop; this timeout
                            # is only a safety net, not a poll.
                            timeout = _DRAIN_RETRY_SECONDS
                        else:
                            timeout = (
                                (retry_time - get_now()).total_seconds()
                                if retry_time is not None else 0
                            )
                            if timeout <= 0:  # pragma: no cover
                                # Work is due but none was taken: admission was
                                # refused (queue full), so back off, not spin.
                                timeout = _DRAIN_FAILURE_RETRY_SECONDS  # pragma: no cover
                    except Exception as exc:
                        logger.error("Document index admission loop failed: {}", exc)
                        timeout = _DRAIN_FAILURE_RETRY_SECONDS
                    try:
                        await asyncio.wait_for(self._drain_wakeup.wait(), timeout=timeout)
                    except TimeoutError:
                        pass
                    self._drain_wakeup.clear()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("Document index admission loop failed: {}", exc)

    async def _admit_durable_work(self, limit: int) -> int:
        """Submit one bounded durable slice, looking past local in-flight work."""
        pending = await self._reader.list_documents_for_index_recovery(
            due_at=get_now_iso(),
            limit=limit + len(self._document_tasks),
        )
        submitted = 0
        for document in pending:
            document_id = str(document["document_id"])
            if document_id in self._document_tasks:
                continue
            try:
                await self.schedule_document_index(document_id=document_id)
            except Exception as exc:
                # Failure state is already durable in ``_index_claim``. Keep
                # this admission loop alive so a later scheduled retry can run.
                logger.warning("Document index admission failed for {}: {}", document_id, exc)
            submitted += 1
            if submitted >= limit:
                break

        return submitted

    async def start(self) -> None:
        """Recover durable index work when this project runtime becomes active."""
        if self._started:
            return
        self._stopping = False
        self._started = True
        await self._reconcile_project_files()
        await self.recover_pending_indexes()
        if self._reconciliation_callback is not None:
            self._reconciliation_task = asyncio.create_task(
                self._reconcile_periodically(),
                name=f"document-reconcile:{self.project_id}",
            )
        self._request_drain()

    async def _reconcile_periodically(self) -> None:
        assert self._reconciliation_interval_seconds is not None
        try:
            while not self._stopping:
                await asyncio.sleep(self._reconciliation_interval_seconds)
                if self._stopping:
                    return
                await self._reconcile_project_files()
        except asyncio.CancelledError:
            raise

    async def _reconcile_project_files(self) -> None:
        callback = self._reconciliation_callback
        if callback is None:
            return
        try:
            result = await callback()
            # Also catches workspaces added or removed since the last pass.
            requeued = await self._writer.apply_workspace_index_rule(
                extensions=READ_DIRECTLY_EXTENSIONS
            )
        except Exception:
            logger.exception("Document filesystem reconciliation failed for {}", self.project_id)
            return
        if requeued:
            self._request_drain()
        if any(result.get(key, 0) for key in ("created", "changed", "deleted")):
            logger.info(
                "Document filesystem reconciliation for {}: created={}, changed={}, deleted={}",
                self.project_id,
                result.get("created", 0),
                result.get("changed", 0),
                result.get("deleted", 0),
            )
            self._request_drain()

    async def shutdown(self) -> None:
        """Cancel local submitters; cancellation requeues active durable claims."""
        self._stopping = True
        drain_task = self._drain_task
        self._drain_task = None
        reconciliation_task = self._reconciliation_task
        self._reconciliation_task = None
        self._drain_wakeup.set()
        tasks = [task for task in self._background_tasks if not task.done()]
        if drain_task is not None and not drain_task.done():
            tasks.append(drain_task)
        if reconciliation_task is not None and not reconciliation_task.done():
            tasks.append(reconciliation_task)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._background_tasks.clear()
        self._document_tasks.clear()
        self._started = False

    async def recover_pending_indexes(self, limit: int = 16) -> int:
        """Resume durable queued work and repair claims left by a stopped runtime."""
        fingerprints = locator_repair_fingerprints()
        await self._writer.queue_legacy_locator_reindex(
            standard_pdf_fingerprint=fingerprints[".pdf"],
            ocr_pdf_fingerprint=fingerprints[".pdf:ocr"],
            notebook_fingerprint=fingerprints[".ipynb"],
            code_fingerprints=code_chunking_fingerprints(),
        )
        self._last_recovery_requeued = await self._writer.requeue_interrupted_indexes(
            updated_at=get_now_iso()
        )
        recovered = await self._admit_durable_work(limit)
        self._recovered_count += recovered
        if recovered or self._last_recovery_requeued:
            logger.info(
                "Document indexing recovery for {}: requeued={}, submitted={}",
                self.project_id,
                self._last_recovery_requeued,
                recovered,
            )
        return recovered

    async def pending_index_count(self) -> int:
        return await self._reader.count_documents_for_index_recovery()

    async def terminal_index_failure_count(self) -> int:
        return await self._reader.count_terminal_index_failures()

    def indexing_snapshot(self) -> Dict:
        return {
            "inline_index_max_bytes": self._policy.inline_index_max_bytes,
            "embedding_chunk_batch_size": self._policy.embedding_chunk_batch_size,
            "max_attempts": self._policy.max_attempts,
            "retry_backoff_seconds": self._policy.retry_backoff_seconds,
            "local_submission_tasks": len(
                [task for task in self._background_tasks if not task.done()]
            ),
            "admission_loop_active": bool(
                self._drain_task is not None and not self._drain_task.done()
            ),
            "recovered_count": self._recovered_count,
            "last_recovery_requeued": self._last_recovery_requeued,
        }

    def indexing_snapshot_for_health(self) -> dict[str, object]:
        return sanitize_health_details(self.indexing_snapshot())
