import asyncio
import json
import uuid
from collections.abc import Mapping
from contextlib import asynccontextmanager
from enum import Enum
from typing import Dict, List, Optional

from loguru import logger

from common.conf.domain_config import DomainConfig
from common.conf.manager import ConfigManager
from common.exceptions import WorkspaceConflictError
from common.schema.document import FolderScanSettings
from common.scoping import build_readable_project_ids
from common.utils.lifecycle import settle_owned_task
from core.agent.brain_store import upkeep_brain
from core.knowledge.db.writers.artifact_retention_writer import ArtifactRetentionWriter
from core.knowledge.db.writers.project_deletion_writer import ProjectDeletionWriter
from core.knowledge.documents import DocumentService, ProjectFilesystemFactory
from core.knowledge.documents.read_service import DocumentReadService
from core.knowledge.entity.maintenance_service import EntityMaintenanceService
from core.knowledge.jobs.application_maintenance_scheduler import (
    ApplicationMaintenanceScheduler,
)
from core.knowledge.web_page_cache import purge_web_page_cache
from core.project.domain_config_operations import (
    DomainCandidate,
    DomainPreview,
    DomainValidation,
    parse_candidate,
)
from core.project.domain_config_operations import (
    preview_domain_config as build_domain_preview,
)
from core.project.domain_config_operations import (
    validate_domain_config as validate_domain_candidate,
)
from core.project.domain_config_store import (
    DomainActivation,
    DomainConfigStore,
)
from core.project.evidence_board_service import EvidenceBoardService
from core.project.maintenance_service import ProjectMaintenanceService
from core.project.notebook_store import ProjectNotebookStore
from core.project.project_files import (
    PROJECT_FILE_PATH,
    WorkspaceSettings,
    build_project_markdown,
    parse_workspaces,
    workspace_name,
)
from core.project.run_defaults import RunDepth, read_default_depth, save_default_depth
from core.sandbox.manager import SandboxManager
from runtime.project_factory import ProjectRuntimeFactory
from runtime.project_runtime import ProjectRuntime
from runtime.resources import RuntimeResources


def _workspace_dicts(stored) -> dict[str, dict]:
    """Workspaces ordered by name, each with every setting filled in."""
    return {name: settings.model_dump() for name, settings in parse_workspaces(stored).items()}


# How long to wait before trying again to stop an idle runtime that failed to.
IDLE_SHUTDOWN_RETRY_SECONDS = 60.0


class ProjectStatus(str, Enum):
    ACTIVE = "active"
    ARCHIVED = "archived"
    DELETED = "deleted"


def _parse_initial_domain(
    candidate: DomainConfig | Mapping[str, object],
) -> DomainConfig:
    """Validate the complete domain required to create a new project."""

    config = parse_candidate(candidate)
    if config.version != 0:
        raise ValueError("A new project's domain_config.version must be 0")
    if not config.topics:
        raise ValueError("A new project requires at least one domain topic")
    if not config.entity_types:
        raise ValueError("A new project requires at least one domain entity type")

    topics = {topic.name.casefold(): topic for topic in config.topics}
    identity_topic = topics.get("identity")
    if identity_topic is None or not identity_topic.active:
        raise ValueError(
            "A new project's domain must include an active 'Identity' topic"
        )
    entity_types = {entity.name.casefold(): entity for entity in config.entity_types}
    identity_type = entity_types.get("identity")
    if (
        identity_type is None
        or identity_type.topic.casefold() != "identity"
        or not identity_topic.active
    ):
        raise ValueError(
            "A new project's domain must include an entity type named 'Identity'"
        )
    return config.with_version(1)


class ProjectManager:
    """Manages the lifecycle and storage of Projects."""

    def __init__(
        self,
        resources: RuntimeResources,
        user_name: str,
        *,
        filesystem_factory: ProjectFilesystemFactory | None = None,
        config_manager: ConfigManager | None = None,
    ):
        self.resources = resources
        self.user_name = user_name
        self.pg = resources.postgres
        self._filesystem_factory = filesystem_factory
        self._config_manager = config_manager
        self._sandbox_manager: SandboxManager | None = None
        self._project_deletion_writer = ProjectDeletionWriter(self.pg)
        self.notebooks = ProjectNotebookStore(self.pg, user_name)
        self.evidence_boards = EvidenceBoardService(
            self.notebooks, getattr(resources, "jev_client", None), config_manager,
        )
        self.active_projects: Dict[str, ProjectRuntime] = {}
        self._project_leases: Dict[str, set[str]] = {}
        # Projects whose last release failed part-way: their runtime may have
        # stopped its scheduler and indexer, so no new chat may use it.
        self._failed_shutdowns: set[str] = set()
        self._project_shutdown_tasks: Dict[str, asyncio.Task[None]] = {}
        # Runtimes kept running with no lease after a release that asked for
        # it, and the timer that stops each one if nothing acquires it.
        self._idle_shutdowns: Dict[str, asyncio.Task[None]] = {}
        self.maintenance_service = ProjectMaintenanceService(
            resources=resources,
            user_name=user_name,
            project_lookup=self.get_project,
            active_projects=self.active_projects,
            project_leases=self._project_leases,
            stop_idle_runtimes=self._stop_idle_runtimes_locked,
        )
        self.project_factory = ProjectRuntimeFactory(
            resources=resources,
            user_name=user_name,
            maintenance_service=self.maintenance_service,
            config_manager=config_manager,
            filesystem_factory=filesystem_factory,
            invalidate_reading_entity_caches=self._invalidate_reading_entity_caches,
        )
        # Entity identity maintenance is user-global and must not be tied to a
        # loaded ProjectRuntime.  ProjectManager exposes the application-owned
        # service for the current local user while project maintenance remains
        # separately scoped above.
        self.entity_maintenance_service = EntityMaintenanceService(
            resources.postgres,
            user_name=user_name,
            llm=getattr(resources, "llm_service", None),
        )
        self.maintenance_scheduler = ApplicationMaintenanceScheduler(
            maintenance_service=self.entity_maintenance_service,
            user_name=user_name,
            artifact_retention_writer=ArtifactRetentionWriter(self.pg),
            project_file_cleanup=(
                self.retry_pending_project_file_cleanup
                if filesystem_factory is not None
                else None
            ),
            web_cache_cleanup=self.purge_web_page_cache,
            brain_upkeep=self.upkeep_brain,
            background_work=getattr(resources, "background_work", None),
            config_manager=config_manager,
        )
        self._closed = False

    def attach_sandbox_manager(self, manager: SandboxManager) -> None:
        self._sandbox_manager = manager

    async def _remove_project_sandbox(self, project_id: str) -> None:
        if self._sandbox_manager is None:
            return
        try:
            await self._sandbox_manager.remove_project(project_id)
        except Exception:
            logger.exception("Sandbox cleanup failed for deleted project {}", project_id)

    async def _stop_project_services(self, project_id: str) -> None:
        """Stop the long-running sandbox services of a project that closed."""
        if self._sandbox_manager is None:
            return
        try:
            await self._sandbox_manager.stop_services(project_id)
        except Exception:
            logger.exception("Could not stop the sandbox services of project {}", project_id)

    def _invalidate_reading_entity_caches(
        self, source_project_id: str, entity_ids: tuple[int, ...],
    ) -> None:
        self._invalidate_entity_caches({
            "affected_entity_ids": entity_ids,
            "cache_project_ids": [
                project_id for project_id, runtime in self.active_projects.items()
                if project_id != source_project_id
                and source_project_id in runtime.entities.readable_project_ids
            ],
        })

    def _invalidate_entity_caches(self, result: dict) -> dict[str, int]:
        explicit_entity_ids = result.get("affected_entity_ids")
        entity_ids = {
            int(entity_id)
            for entity_id in (
                explicit_entity_ids
                if explicit_entity_ids is not None
                else (
                    result.get("survivor_entity_id"),
                    result.get("retired_entity_id"),
                )
            )
            if entity_id is not None
        }
        invalidated: dict[str, int] = {}
        if not entity_ids:
            return invalidated
        project_ids = result.get("cache_project_ids")
        if project_ids is None:
            project_ids = result.get("affected_project_ids") or ()
        for project_id in project_ids:
            runtime = self.active_projects.get(project_id)
            if runtime is not None:
                invalidated[project_id] = runtime.entities.remove_entities(
                    sorted(entity_ids)
                )
        return invalidated

    async def list_global_maintenance_reviews(self):
        """Return application-owned user-global maintenance history."""

        return await self.entity_maintenance_service.list_reviews()

    async def apply_global_entity_merge_review(
        self,
        review_id: str,
        *,
        expected_state: dict | None = None,
    ) -> dict:
        """Apply a confirmed merge and invalidate every affected live resolver."""

        async with self.maintenance_service.lock:
            result = await self.entity_maintenance_service.apply_merge_review(
                review_id,
                expected_state=expected_state,
            )
            result["runtime_cache_invalidations"] = self._invalidate_entity_caches(
                result
            )
            return result

    async def dismiss_global_maintenance_review(
        self,
        review_id: str,
        *,
        expected_state: dict | None = None,
        reason: str | None = None,
    ):
        """Dismiss a global proposal without changing durable knowledge."""

        return await self.entity_maintenance_service.dismiss_review(
            review_id,
            expected_state=expected_state,
            reason=reason,
        )

    async def preview_global_entity_merge_rollback(self, merge_id: str) -> dict:
        """Return the safe/conflicting inverse plan for one executed merge."""

        async with self.maintenance_service.lock:
            return await self.entity_maintenance_service.plan_rollback(merge_id)

    async def rollback_global_entity_merge(
        self,
        merge_id: str,
        *,
        approved_mutation_ids=(),
    ) -> dict:
        """Apply a reviewed inverse and invalidate affected live resolvers."""

        async with self.maintenance_service.lock:
            result = await self.entity_maintenance_service.rollback(
                merge_id,
                approved_mutation_ids=approved_mutation_ids,
            )
            result["runtime_cache_invalidations"] = self._invalidate_entity_caches(
                result
            )
            return result

    async def start(self) -> None:
        """Start application-owned maintenance triggers."""
        if self._closed:
            raise RuntimeError("ProjectManager is shut down")
        async with self.maintenance_service.lock:
            await self._recover_pending_project_file_cleanup()
        await self.maintenance_scheduler.start()

    async def _recover_pending_project_file_cleanup(self) -> None:
        """Retry file removal left after a committed project deletion."""

        project_ids = (
            await self._project_deletion_writer.list_pending_file_cleanup_project_ids(
                user_name=self.user_name
            )
        )
        for project_id in project_ids:
            await self._finish_project_file_cleanup(project_id)

    async def purge_web_page_cache(self) -> int:
        """Drop expired cached web pages, then the oldest past the size cap."""
        settings = (
            self._config_manager or ConfigManager.get()
        ).config.developer_settings.web_cache
        return await purge_web_page_cache(
            self.pg,
            user_name=self.user_name,
            max_total_bytes=settings.max_total_mb * 1024 * 1024,
        )

    async def upkeep_brain(self) -> dict:
        """Let this user's unused and unconfirmed Brain items fade."""
        return await upkeep_brain(self.pg, user_name=self.user_name)

    async def retry_pending_project_file_cleanup(self) -> None:
        async with self.maintenance_service.lock:
            await self._recover_pending_project_file_cleanup()

    @asynccontextmanager
    async def _project_file_lease(self, project_id: str):
        """Hold the same OS lease used by document mutations across deletion."""
        if self._filesystem_factory is None:
            raise RuntimeError("Project filesystem is not configured")
        try:
            filesystem = self._filesystem_factory.for_project(project_id)
        except ValueError:
            root = self._filesystem_factory._project_root(project_id)
            metadata = root.lstat()
            if root.is_symlink() or self._filesystem_factory._is_windows_reparse_point(metadata):
                # No legal file mutation can open a linked project root.
                yield None
                return
            raise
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

    async def _finish_project_file_cleanup(self, project_id: str, *, lease=None) -> str:
        """Remove one owned directory and clear its durable retry task."""

        if self._filesystem_factory is None:
            raise RuntimeError("Project filesystem is not configured")
        remove_task = asyncio.create_task(
            asyncio.to_thread(
                self._filesystem_factory.remove_project_directory,
                project_id,
                _lease=lease,
            )
        )
        try:
            await asyncio.shield(remove_task)
        except asyncio.CancelledError:
            try:
                await settle_owned_task(remove_task)
            except Exception:
                logger.exception(
                    "Project {} file cleanup failed after cancellation", project_id
                )
            raise
        except Exception:
            logger.exception(
                "Project {} database state was deleted but file cleanup is pending",
                project_id,
            )
            return "pending"

        try:
            await self._project_deletion_writer.complete_file_cleanup(
                user_name=self.user_name,
                project_id=project_id,
            )
        except Exception:
            logger.exception(
                "Project {} files were removed but cleanup completion is pending",
                project_id,
            )
            return "pending"
        return "complete"

    async def _remove_failed_project_directory(self, project_id: str) -> None:
        """Settle compensation for a project that never reached the catalog."""
        try:
            await settle_owned_task(
                asyncio.create_task(
                    asyncio.to_thread(
                        self._filesystem_factory.remove_project_directory,
                        project_id,
                    )
                )
            )
        except Exception:
            logger.exception("Could not remove project files after creation failed")

    async def create_project(
        self,
        name: str,
        domain_config: DomainConfig | Mapping[str, object],
        description: Optional[str] = None,
        allowed_projects: Optional[List[str]] = None,
        connections: Optional[List[str]] = None,
        sandbox_profile: Optional[str] = None,
    ) -> dict:
        """Create a project with its first active domain revision."""
        if not name or not name.strip():
            raise ValueError("create_project requires a non-empty project name")

        name = name.strip()
        active_domain = _parse_initial_domain(domain_config)
        project_id = str(uuid.uuid4())
        allowed_projects = await self._validate_allowed_project_ids(
            project_id, allowed_projects or []
        )
        connections = _project_connections(connections or [])
        sandbox_profile = _sandbox_profile(sandbox_profile)
        if self._filesystem_factory is None:
            raise RuntimeError("Project filesystem is not configured")
        project_query = """
            INSERT INTO public.projects (
                project_id, user_name, name, description, status,
                domain_config, connections, sandbox_profile
            ) VALUES (
                %(project_id)s, %(user_name)s, %(name)s, %(description)s,
                %(status)s, %(domain_config)s, %(connections)s, %(sandbox_profile)s
            )
        """
        scope_query = """
            INSERT INTO public.project_read_scopes (
                user_name, project_id, readable_project_id
            )
            VALUES (%(user_name)s, %(project_id)s, %(readable)s)
        """
        project_file_content = build_project_markdown(name, description).encode("utf-8")
        filesystem = self._filesystem_factory.for_project(project_id)
        write_task = asyncio.create_task(
            asyncio.to_thread(
                filesystem.write_bytes,
                PROJECT_FILE_PATH,
                project_file_content,
            )
        )
        try:
            await asyncio.shield(write_task)
        except BaseException:
            try:
                await settle_owned_task(write_task)
            except BaseException:
                pass
            await self._remove_failed_project_directory(project_id)
            raise

        async def persist_project() -> None:
            async with self.pg.transaction() as cur:
                await cur.execute(
                    project_query,
                    {
                        "project_id": project_id,
                        "user_name": self.user_name,
                        "name": name,
                        "description": description,
                        "status": ProjectStatus.ACTIVE.value,
                        "domain_config": json.dumps(active_domain.to_dict()),
                        "connections": connections,
                        "sandbox_profile": sandbox_profile,
                    },
                )
                for allowed_id in allowed_projects:
                    await cur.execute(
                        scope_query,
                        {
                            "user_name": self.user_name,
                            "project_id": project_id,
                            "readable": allowed_id,
                        },
                    )

        insert_task = asyncio.create_task(persist_project())
        try:
            await asyncio.shield(insert_task)
        except asyncio.CancelledError:
            try:
                await settle_owned_task(insert_task)
            except BaseException:
                await self._remove_failed_project_directory(project_id)
            raise
        except Exception:
            await self._remove_failed_project_directory(project_id)
            raise

        logger.info(f"Created project {project_id} ('{name}')")
        return await self.get_project(project_id)

    async def list_projects(self) -> List[dict]:
        """List all projects and enrich with session counts."""
        query = """
            SELECT p.*,
                   (SELECT COUNT(*) FROM public.sessions s WHERE s.project_id = p.project_id AND s.status <> 'deleted') as session_count,
                   (SELECT array_agg(readable_project_id) FROM public.project_read_scopes rs WHERE rs.project_id = p.project_id) as allowed_projects
            FROM public.projects p
            WHERE p.user_name = %(user_name)s
            ORDER BY p.updated_at DESC
        """
        rows = await self.pg.fetch_all(query, {"user_name": self.user_name})

        projects = []
        for row in rows:
            meta = dict(row)
            meta["id"] = meta.pop("project_id")
            meta["allowed_projects"] = meta["allowed_projects"] or []
            meta["workspaces"] = _workspace_dicts(meta.get("workspaces"))
            meta["connections"] = list(meta.get("connections") or [])
            meta.pop("domain_config", None)
            projects.append(meta)

        return projects

    async def get_project(self, project_id: str) -> Optional[dict]:
        """Get project metadata."""
        query = """
            SELECT p.*,
                   (SELECT COUNT(*) FROM public.sessions s WHERE s.project_id = p.project_id AND s.status <> 'deleted') as session_count,
                   (SELECT array_agg(readable_project_id) FROM public.project_read_scopes rs WHERE rs.project_id = p.project_id) as allowed_projects
            FROM public.projects p
            WHERE p.user_name = %(user_name)s AND p.project_id = %(project_id)s
        """
        rows = await self.pg.fetch_all(
            query, {"user_name": self.user_name, "project_id": project_id}
        )
        if not rows:
            return None

        meta = dict(rows[0])
        meta["id"] = meta.pop("project_id")
        meta["allowed_projects"] = meta["allowed_projects"] or []
        meta["workspaces"] = _workspace_dicts(meta.get("workspaces"))
        meta["connections"] = list(meta.get("connections") or [])
        meta.pop("domain_config", None)
        return meta

    def validate_domain_config(self, candidate: DomainCandidate) -> DomainValidation:
        """Validate a complete candidate without touching project state."""

        return validate_domain_candidate(candidate)

    async def get_domain_config(self, project_id: str) -> DomainConfig:
        """Read the durable active domain configuration for one project."""

        await self._require_domain_project(project_id, allow_archived=True)
        return await DomainConfigStore(self.pg).load(self.user_name, project_id)

    async def preview_domain_config(
        self,
        project_id: str,
        candidate: DomainCandidate,
    ) -> DomainPreview:
        """Compare a complete candidate with the project's active revision."""

        await self._require_domain_project(project_id, allow_archived=True)
        current = await DomainConfigStore(self.pg).load(
            self.user_name,
            project_id,
        )
        return build_domain_preview(current, candidate)

    async def _require_domain_project(
        self,
        project_id: str,
        *,
        allow_archived: bool,
    ) -> dict:
        project = await self.get_project(project_id)
        if project is None:
            raise ValueError(f"Project '{project_id}' does not exist")
        allowed_statuses = {ProjectStatus.ACTIVE.value}
        if allow_archived:
            allowed_statuses.add(ProjectStatus.ARCHIVED.value)
        if project["status"] not in allowed_statuses:
            raise ValueError(
                f"Project '{project_id}' is {project['status']} and cannot use "
                "domain configuration operations"
            )
        return project

    async def activate_domain_config(
        self,
        project_id: str,
        candidate: DomainCandidate,
        *,
        expected_version: int,
    ) -> DomainActivation:
        """Validate and optimistically activate a project's domain candidate.

        Active runtimes receive the new immutable snapshot through
        ``ProjectRuntime``.  Projects without a loaded runtime update durable
        storage directly; their next runtime bootstrap reads the new revision.
        """

        if (
            not isinstance(expected_version, int)
            or isinstance(expected_version, bool)
            or expected_version < 0
        ):
            raise ValueError("expected_version must be a non-negative integer")
        if self._closed:
            raise RuntimeError("ProjectManager is shutting down")
        parsed = parse_candidate(candidate)
        await self._require_domain_project(project_id, allow_archived=False)
        async with self.maintenance_service.lock:
            if self._closed:
                raise RuntimeError("ProjectManager is shutting down")
            if project_id in self._project_shutdown_tasks:
                raise WorkspaceConflictError(
                    f"Project '{project_id}' is finishing runtime shutdown"
                )
            await self._require_domain_project(project_id, allow_archived=False)
            active_state = self.active_projects.get(project_id)
            if active_state is not None:
                return await active_state.activate_domain_config(
                    parsed,
                    expected_version=expected_version,
                )

            return await DomainConfigStore(self.pg).activate(
                user_name=self.user_name,
                project_id=project_id,
                candidate=parsed,
                expected_version=expected_version,
            )

    async def _scan_settings_service(
        self, project_id: str, *, write: bool = True
    ) -> DocumentService:
        if project_id in self._project_shutdown_tasks:
            raise WorkspaceConflictError(
                f"Project '{project_id}' is finishing runtime shutdown"
            )
        project = await self.get_project(project_id)
        # Reading is plain storage access, so an archived project may show
        # its settings; only changes need an active project.
        allowed = {ProjectStatus.ACTIVE.value} | (
            set() if write else {ProjectStatus.ARCHIVED.value}
        )
        if project is None or project["status"] not in allowed:
            raise ValueError("Scan settings require an active project")
        active = self.active_projects.get(project_id)
        if active is not None:
            return active.document_service
        # Scan settings need storage, not a running indexer or project scheduler.
        return DocumentService(project_id, self.pg, self.resources.embedding)

    async def archived_document_reader(self, project_id: str) -> DocumentReadService:
        """Read archived knowledge without starting a project runtime."""
        project = await self.get_project(project_id)
        if project is None or project["status"] != ProjectStatus.ARCHIVED.value:
            raise ValueError("Project is not archived")
        readable_ids = await self.get_readable_project_ids(
            project_id, project_metadata=project
        )
        return DocumentReadService(
            DocumentService(
                project_id, self.pg, self.resources.embedding,
                readable_project_ids=readable_ids,
                filesystem_factory=self._filesystem_factory,
            )
        )

    async def get_document_scan_settings(self, project_id: str) -> FolderScanSettings:
        async with self.maintenance_service.lock:
            service = await self._scan_settings_service(project_id, write=False)
            return await service.get_scan_settings()

    async def save_document_scan_settings(
        self, project_id: str, settings: FolderScanSettings
    ) -> FolderScanSettings:
        async with self.maintenance_service.lock:
            service = await self._scan_settings_service(project_id)
            return await service.save_scan_settings(settings)

    async def reset_document_scan_settings(self, project_id: str) -> FolderScanSettings:
        async with self.maintenance_service.lock:
            service = await self._scan_settings_service(project_id)
            return await service.reset_scan_settings()

    async def get_default_run_depth(self, project_id: str) -> RunDepth | None:
        """The depth this project's runs use when no mode is set."""

        return await read_default_depth(self.pg, self.user_name, project_id)

    async def save_default_run_depth(self, project_id: str, depth: RunDepth | None) -> None:
        """Save the project's run depth (None clears it); ValueError when
        there is no such project."""

        if not await save_default_depth(self.pg, self.user_name, project_id, depth):
            raise ValueError("Project not found")

    async def get_readable_project_ids(
        self,
        project_id: str,
        *,
        project_metadata: Optional[dict] = None,
    ) -> List[str]:
        """Return projects readable from project_id."""
        meta = project_metadata or await self.get_project(project_id)
        if not meta or meta["status"] == ProjectStatus.DELETED.value:
            return []

        allowed = meta.get("allowed_projects", [])
        if allowed:
            # Filter allowed to only ACTIVE or ARCHIVED projects
            valid_query = """
                SELECT project_id FROM public.projects
                WHERE user_name = %(user_name)s AND project_id = ANY(%(allowed)s)
                AND status IN ('active', 'archived')
            """
            rows = await self.pg.fetch_all(
                valid_query, {"user_name": self.user_name, "allowed": allowed}
            )
            allowed = [r["project_id"] for r in rows]

        return build_readable_project_ids(project_id, allowed)

    async def get_session_ids(self, project_id: str) -> List[str]:
        """Return durable session IDs currently associated with a project."""
        rows = await self.pg.fetch_all(
            """
            SELECT session_id
            FROM public.sessions
            WHERE user_name = %(user_name)s
              AND project_id = %(project_id)s
              AND status <> 'deleted'
            ORDER BY created_at ASC
            """,
            {"user_name": self.user_name, "project_id": project_id},
        )
        return [row["session_id"] for row in rows]

    async def list_session_semantic_participation(self, project_id: str) -> List[dict]:
        """List each open session's boundary for future semantic work."""

        rows = await self.pg.fetch_all(
            """
            SELECT session_id, semantic_participation_enabled,
                   semantic_participation_after_message_id
            FROM public.sessions
            WHERE user_name = %(user_name)s
              AND project_id = %(project_id)s
              AND status <> 'deleted'
            ORDER BY created_at ASC
            """,
            {"user_name": self.user_name, "project_id": project_id},
        )
        return [
            {
                "session_id": str(row["session_id"]),
                "semantic_participation_enabled": bool(
                    row["semantic_participation_enabled"]
                ),
                "semantic_participation_after_message_id": int(
                    row["semantic_participation_after_message_id"]
                ),
            }
            for row in rows
        ]

    async def set_session_semantic_participation(
        self, project_id: str, session_ids: List[str]
    ) -> List[dict]:
        """Select exactly which project sessions feed future semantic work.

        A state transition records the current message frontier.  Therefore a
        session enabled later contributes only messages made after that choice,
        rather than reviving material intentionally excluded while disabled.
        """

        selected = {session_id for session_id in session_ids if session_id}
        async with self.pg.transaction() as cur:
            await cur.execute(
                """
                SELECT status FROM public.projects
                WHERE user_name = %s AND project_id = %s
                FOR UPDATE
                """,
                (self.user_name, project_id),
            )
            project = await cur.fetchone()
            if project is None or project["status"] != ProjectStatus.ACTIVE.value:
                raise ValueError("Semantic participation requires an active project")
            await cur.execute(
                """
                SELECT session_id, semantic_participation_enabled
                FROM public.sessions
                WHERE user_name = %s
                  AND project_id = %s
                  AND status <> 'deleted'
                ORDER BY session_id
                FOR UPDATE
                """,
                (self.user_name, project_id),
            )
            rows = await cur.fetchall()
            available = {str(row["session_id"]) for row in rows}
            unknown = selected.difference(available)
            if unknown:
                raise ValueError(
                    "Semantic participation includes unavailable project sessions: "
                    + ", ".join(sorted(unknown))
                )
            for row in rows:
                session_id = str(row["session_id"])
                enabled = session_id in selected
                if enabled == bool(row["semantic_participation_enabled"]):
                    continue
                await cur.execute(
                    """
                    UPDATE public.sessions
                    SET semantic_participation_enabled = %s,
                        semantic_participation_after_message_id = COALESCE(
                            (
                                SELECT MAX(message_id)
                                FROM public.messages
                                WHERE user_name = %s
                                  AND project_id = %s
                                  AND session_id = %s
                            ),
                            0
                        )
                    WHERE user_name = %s
                      AND project_id = %s
                      AND session_id = %s
                    """,
                    (
                        enabled,
                        self.user_name,
                        project_id,
                        session_id,
                        self.user_name,
                        project_id,
                        session_id,
                    ),
                )

        return await self.list_session_semantic_participation(project_id)

    async def _validate_allowed_project_ids(
        self, project_id: str, allowed_projects: List[str]
    ) -> List[str]:
        requested = list(
            dict.fromkeys(
                allowed_id
                for allowed_id in allowed_projects
                if allowed_id and allowed_id != project_id
            )
        )
        if not requested:
            return requested

        query = """
            SELECT project_id, status FROM public.projects
            WHERE user_name = %(user_name)s AND project_id = ANY(%(requested)s)
        """
        rows = await self.pg.fetch_all(
            query, {"user_name": self.user_name, "requested": requested}
        )
        stored_projects = {r["project_id"]: r["status"] for r in rows}

        readable_statuses = {ProjectStatus.ACTIVE.value, ProjectStatus.ARCHIVED.value}
        unavailable = []
        for allowed_id in requested:
            status = stored_projects.get(allowed_id)
            if status not in readable_statuses:
                unavailable.append(allowed_id)
        if unavailable:
            raise ValueError(
                f"Unavailable allowed project IDs for '{project_id}': {unavailable}"
            )
        return requested

    async def update_project(
        self,
        project_id: str,
        name: Optional[str] = None,
        description: Optional[str] = None,
        allowed_projects: Optional[List[str]] = None,
        connections: Optional[List[str]] = None,
        sandbox_profile: Optional[str] = None,
        clear_sandbox_profile: bool = False,
    ) -> Optional[dict]:
        """Update project metadata that does not control lifecycle status.
        ``clear_sandbox_profile`` returns the project to the app default."""
        return await self._mutate_project(
            self._update_project_locked, project_id,
            name=name, description=description, allowed_projects=allowed_projects,
            connections=connections, sandbox_profile=sandbox_profile,
            clear_sandbox_profile=clear_sandbox_profile,
        )

    async def add_workspace(
        self, project_id: str, name: str, *, read_only: bool = False
    ) -> dict[str, WorkspaceSettings]:
        """Name a top-level folder as a workspace; raises ValueError for a bad
        name, a duplicate, a project already at the workspace limit, or a
        project that is not active."""
        return await self._mutate_project(
            self._add_workspace_locked, project_id, name, read_only=read_only,
        )

    async def update_workspace(
        self, project_id: str, name: str, changes: dict
    ) -> dict[str, WorkspaceSettings] | None:
        """Change some of a workspace's settings; None when it does not exist
        or the project is not active. Raises ValueError for an unknown setting
        or a bad value."""
        return await self._mutate_project(
            self._update_workspace_locked, project_id, name, changes,
        )

    async def remove_workspace(
        self, project_id: str, name: str
    ) -> dict[str, WorkspaceSettings] | None:
        """Forget a workspace whose folder holds no documents; None when the
        project has no workspace by that name or is not active. The folder
        itself stays."""
        return await self._mutate_project(self._remove_workspace_locked, project_id, name)

    # The three run under the project mutation lock, so they cannot race a
    # delete, archive or each other; the updates also require an active project.
    async def _add_workspace_locked(
        self, project_id: str, name: str, *, read_only: bool = False
    ) -> dict[str, WorkspaceSettings]:
        name = workspace_name(name)
        settings = WorkspaceSettings(read_only=read_only)
        limit = (
            self._config_manager or ConfigManager.get()
        ).config.developer_settings.documents.max_workspaces_per_project
        row = await self.pg.fetch_one(
            """UPDATE public.projects
               SET workspaces = workspaces || jsonb_build_object(%(name)s, %(settings)s::jsonb),
                   updated_at = now()
               WHERE user_name = %(user_name)s AND project_id = %(project_id)s
                 AND status = 'active'
                 AND NOT workspaces ? %(name)s
                 AND (SELECT count(*) FROM jsonb_object_keys(workspaces)) < %(limit)s
               RETURNING workspaces""",
            {"user_name": self.user_name, "project_id": project_id, "name": name,
             "settings": settings.model_dump_json(), "limit": limit},
        )
        if row is None:
            raise ValueError(
                f"Workspace exists, the project has {limit} already, or it is not active"
            )
        return parse_workspaces(row["workspaces"])

    async def _update_workspace_locked(
        self, project_id: str, name: str, changes: dict
    ) -> dict[str, WorkspaceSettings] | None:
        current = (await self._workspaces(project_id)).get(name)
        if current is None:
            return None
        settings = WorkspaceSettings.model_validate({**current.model_dump(), **changes})
        row = await self.pg.fetch_one(
            """UPDATE public.projects
               SET workspaces = jsonb_set(workspaces, ARRAY[%(name)s], %(settings)s::jsonb),
                   updated_at = now()
               WHERE user_name = %(user_name)s AND project_id = %(project_id)s
                 AND status = 'active'
                 AND workspaces ? %(name)s
               RETURNING workspaces""",
            {"user_name": self.user_name, "project_id": project_id, "name": name,
             "settings": settings.model_dump_json()},
        )
        return None if row is None else parse_workspaces(row["workspaces"])

    async def _workspaces(self, project_id: str) -> dict[str, WorkspaceSettings]:
        row = await self.pg.fetch_one(
            "SELECT workspaces FROM public.projects WHERE user_name = %s AND project_id = %s",
            (self.user_name, project_id),
        )
        return {} if row is None else parse_workspaces(row["workspaces"])

    async def _remove_workspace_locked(
        self, project_id: str, name: str
    ) -> dict[str, WorkspaceSettings] | None:
        params = {"user_name": self.user_name, "project_id": project_id, "name": name}
        async with self.pg.transaction() as cur:
            # Locking the project row first waits out any document insert
            # still in progress (its foreign key check holds a share lock on
            # the row) and holds new ones until this commits, so the check
            # below sees every document. A check in the same statement as the
            # update would not: it misses an insert not yet committed.
            await cur.execute(
                """SELECT workspaces ? %(name)s AS present FROM public.projects
                   WHERE user_name = %(user_name)s AND project_id = %(project_id)s
                     AND status = 'active'
                   FOR UPDATE""",
                params,
            )
            project = await cur.fetchone()
            if project is None or not project["present"]:
                return None
            await cur.execute(
                """SELECT EXISTS (
                       SELECT 1 FROM public.project_documents
                       WHERE project_id = %(project_id)s AND status <> 'deleted'
                         AND starts_with(relative_path, %(name)s || '/')
                   ) AS has_documents""",
                params,
            )
            if (await cur.fetchone())["has_documents"]:
                raise WorkspaceConflictError(f"Workspace '{name}' still has documents")
            await cur.execute(
                """UPDATE public.projects
                   SET workspaces = workspaces - %(name)s, updated_at = now()
                   WHERE user_name = %(user_name)s AND project_id = %(project_id)s
                   RETURNING workspaces""",
                params,
            )
            row = await cur.fetchone()
        return parse_workspaces(row["workspaces"])

    async def _mutate_project(self, operation, *args, **kwargs):
        """Keep admission excluded until an already-started mutation settles."""
        async with self.maintenance_service.lock:
            if self._closed:
                raise RuntimeError("ProjectManager is shutting down")
            task = asyncio.create_task(operation(*args, **kwargs))
            try:
                return await asyncio.shield(task)
            except asyncio.CancelledError:
                try:
                    await settle_owned_task(task)
                except Exception:  # pragma: no cover
                    logger.error("Cancelled project mutation failed while settling")  # pragma: no cover
                raise

    async def _update_project_locked(
        self, project_id: str, name: Optional[str] = None,
        description: Optional[str] = None, allowed_projects: Optional[List[str]] = None,
        connections: Optional[List[str]] = None,
        sandbox_profile: Optional[str] = None,
        clear_sandbox_profile: bool = False,
    ) -> Optional[dict]:
        meta = await self.get_project(project_id)
        if not meta:
            return None
        if meta["status"] == ProjectStatus.DELETED.value:
            raise ValueError(f"Deleted project '{project_id}' cannot be updated")

        col_values = {}

        if name is not None:
            if not name.strip():
                raise ValueError("update_project requires a non-empty project name")
            col_values["name"] = name.strip()
        if description is not None:
            col_values["description"] = description
        if connections is not None:
            col_values["connections"] = _project_connections(connections)
        if clear_sandbox_profile:
            col_values["sandbox_profile"] = None
        elif sandbox_profile is not None:
            col_values["sandbox_profile"] = _sandbox_profile(sandbox_profile)

        if allowed_projects is not None:
            active_state = self.active_projects.get(project_id)
            if self._project_leases.get(project_id):
                raise WorkspaceConflictError(
                    f"Project '{project_id}' has active runtime sessions and "
                    "cannot change its readable project scope"
                )
            validated_allowed = await self._validate_allowed_project_ids(
                project_id, allowed_projects
            )
            # Shut down before writing: if shutdown fails the scope stays as
            # it was, so a running runtime never serves a stale scope. A failed
            # write afterwards is harmless (no leases; it restarts on next use).
            if active_state:
                self._cancel_idle_shutdown_locked(project_id)
                await active_state.shutdown()
                del self.active_projects[project_id]

        if allowed_projects is not None or col_values:
            async with self.pg.transaction() as cur:
                if allowed_projects is not None:
                    await cur.execute(
                        "DELETE FROM public.project_read_scopes "
                        "WHERE user_name = %(user_name)s "
                        "AND project_id = %(project_id)s",
                        {"user_name": self.user_name, "project_id": project_id},
                    )
                    for allowed_id in validated_allowed:
                        await cur.execute(
                            """
                            INSERT INTO public.project_read_scopes (
                                user_name, project_id, readable_project_id
                            )
                            VALUES (%(user_name)s, %(project_id)s, %(readable)s)
                            """,
                            {
                                "user_name": self.user_name,
                                "project_id": project_id,
                                "readable": allowed_id,
                            },
                        )

                if col_values:
                    fields = ", ".join(f"{column} = %s" for column in col_values)
                    await cur.execute(
                        f"UPDATE public.projects SET {fields}, updated_at = now()"
                        " WHERE user_name = %s AND project_id = %s",
                        [*col_values.values(), self.user_name, project_id],
                    )

        return await self.get_project(project_id)

    async def archive_project(self, project_id: str) -> Optional[dict]:
        """Retire a project while retaining its sessions and knowledge."""
        return await self._mutate_project(self._archive_project_locked, project_id)

    async def _archive_project_locked(self, project_id: str) -> Optional[dict]:
        meta = await self.get_project(project_id)
        if not meta:
            return None
        if meta["status"] == ProjectStatus.DELETED.value:
            raise ValueError(f"Deleted project '{project_id}' cannot be archived")
        if meta["status"] == ProjectStatus.ARCHIVED.value:
            return meta

        active_state = self.active_projects.get(project_id)
        if self._project_leases.get(project_id):
            raise WorkspaceConflictError(
                f"Project '{project_id}' has active runtime sessions and cannot be archived"
            )
        if active_state:
            self._cancel_idle_shutdown_locked(project_id)
            await active_state.shutdown()
            del self.active_projects[project_id]

        query = "UPDATE public.projects SET status = %(status)s, archived_at = now(), updated_at = now() WHERE user_name = %(user_name)s AND project_id = %(project_id)s"
        await self.pg.execute(
            query,
            {
                "status": ProjectStatus.ARCHIVED.value,
                "user_name": self.user_name,
                "project_id": project_id,
            },
        )
        await self._stop_project_services(project_id)
        logger.info(f"Archived project {project_id} with knowledge retained")
        return await self.get_project(project_id)

    async def reactivate_project(self, project_id: str) -> Optional[dict]:
        """Make an archived project eligible for sessions again."""
        return await self._mutate_project(self._reactivate_project_locked, project_id)

    async def _reactivate_project_locked(self, project_id: str) -> Optional[dict]:
        meta = await self.get_project(project_id)
        if not meta:
            return None
        if meta["status"] == ProjectStatus.DELETED.value:
            raise ValueError(f"Deleted project '{project_id}' cannot be reactivated")
        if meta["status"] == ProjectStatus.ACTIVE.value:
            return meta

        query = "UPDATE public.projects SET status = %(status)s, archived_at = NULL, updated_at = now() WHERE user_name = %(user_name)s AND project_id = %(project_id)s"
        await self.pg.execute(
            query,
            {
                "status": ProjectStatus.ACTIVE.value,
                "user_name": self.user_name,
                "project_id": project_id,
            },
        )
        logger.info(f"Reactivated project {project_id}")
        return await self.get_project(project_id)

    async def delete_project(self, project_id: str) -> Optional[dict]:
        """Hard delete one project and retry any pending owned-file cleanup."""
        result = await self._delete_project_locked(project_id)
        if result is not None:
            # Removing the sandbox waits for the container lock every
            # project's commands share, which a long command holds for up to
            # 15 minutes. The project row is already gone, so do it without
            # the maintenance lock instead of blocking every project's chats.
            await self._remove_project_sandbox(project_id)
        return result

    async def _delete_project_locked(self, project_id: str) -> Optional[dict]:
        async with self.maintenance_service.lock:
            meta = await self.get_project(project_id)
            if not meta:
                if not await self._project_deletion_writer.has_pending_file_cleanup(
                    user_name=self.user_name,
                    project_id=project_id,
                ):
                    return None
                file_cleanup_status = await self._finish_project_file_cleanup(project_id)
                return {
                    "id": project_id,
                    "status": ProjectStatus.DELETED.value,
                    "file_cleanup_status": file_cleanup_status,
                }

            active_state = self.active_projects.get(project_id)
            if self._project_leases.get(project_id):
                raise WorkspaceConflictError(
                    f"Project '{project_id}' has active runtime sessions and "
                    "cannot be deleted"
                )
            if active_state:
                self._cancel_idle_shutdown_locked(project_id)
                await active_state.shutdown()
                del self.active_projects[project_id]

            async with self._project_file_lease(project_id) as lease:
                deleted = await self._project_deletion_writer.delete_project(
                    user_name=self.user_name,
                    project_id=project_id,
                )
                if deleted is None:
                    raise RuntimeError(
                        f"Project '{project_id}' disappeared during deletion"
                    )

                cache_invalidations = self._invalidate_entity_caches(deleted)
                file_cleanup_status = await self._finish_project_file_cleanup(
                    project_id, lease=lease
                )

            logger.info(
                "Hard deleted project {} database state: {}; file cleanup: {}; "
                "invalidated resolver caches: {}",
                project_id,
                deleted,
                file_cleanup_status,
                cache_invalidations,
            )
            meta["status"] = ProjectStatus.DELETED.value
            meta["file_cleanup_status"] = file_cleanup_status
            return meta

    async def acquire_project_for_session(
        self, project_id: str, session_id: str
    ) -> ProjectRuntime:
        """Acquire one exact session lease on a live project runtime."""
        while True:
            async with self.maintenance_service.lock:
                if self._closed:
                    raise RuntimeError("ProjectManager is shutting down")
                stopping = self._project_shutdown_tasks.get(project_id)
                if stopping is None:
                    return await self._acquire_project_for_session(
                        project_id, session_id,
                    )
            # The last lease is settling outside the maintenance lock so jobs
            # can finish their own maintenance work before scheduler shutdown.
            await asyncio.shield(stopping)

    async def _acquire_project_for_session(
        self, project_id: str, session_id: str
    ) -> ProjectRuntime:
        if not project_id or not project_id.strip():
            raise ValueError("A persisted project_id is required to acquire a project")
        if not session_id or not session_id.strip():
            raise ValueError("A persisted session_id is required to acquire a project")

        leases = self._project_leases.setdefault(project_id, set())
        if session_id in leases:
            raise RuntimeError(
                f"Session '{session_id}' already holds a lease for project '{project_id}'"
            )
        project = await self.get_project(project_id)
        if project is None:
            if not leases:
                self._project_leases.pop(project_id, None)
            raise ValueError(
                f"Project '{project_id}' does not exist; "
                "create it before creating a session"
            )
        if project["status"] != ProjectStatus.ACTIVE.value:
            if not leases:
                self._project_leases.pop(project_id, None)
            raise ValueError(
                f"Project '{project_id}' is {project['status']} and cannot "
                "create or resume sessions"
            )

        project_state = self.active_projects.get(project_id)
        if project_state is not None and project_id not in self._failed_shutdowns:
            self._cancel_idle_shutdown_locked(project_id)
        if project_state is not None and project_id in self._failed_shutdowns:
            if not leases:
                self._project_leases.pop(project_id, None)
            raise RuntimeError(
                f"Project '{project_id}' is finishing a failed shutdown; try again"
            )
        if project_state is None:
            logger.info(f"Bootstrapping ProjectRuntime for project_id: {project_id}")
            try:
                project_state = await self.project_factory.create(
                    project_id=project_id,
                    readable_project_ids=await self.get_readable_project_ids(
                        project_id,
                        project_metadata=project,
                    ),
                )
            except Exception:
                if not leases:
                    self._project_leases.pop(project_id, None)
                raise
            self.active_projects[project_id] = project_state

        leases.add(session_id)
        return project_state

    async def release_project_for_session(
        self, project_id: str, session_id: str, *, keep_warm_seconds: float = 0.0
    ) -> None:
        """Release one exact session lease and stop the final project runtime.

        With keep_warm_seconds, a final release leaves the runtime running
        that long so back-to-back calls reuse it; holding no lease, it never
        blocks an archive, delete or maintenance job, which stop it first.
        """
        async with self.maintenance_service.lock:
            leases = self._project_leases.get(project_id)
            if leases is None or session_id not in leases:
                raise RuntimeError(
                    f"Session '{session_id}' does not hold a lease for project '{project_id}'"
                )
            stopping = self._project_shutdown_tasks.get(project_id)
            if stopping is None and len(leases) > 1:
                leases.remove(session_id)
                return
            if stopping is None:
                state = self.active_projects.get(project_id)
                if state is None:
                    leases.remove(session_id)
                    self._project_leases.pop(project_id, None)
                    return
                if (
                    keep_warm_seconds > 0
                    and not self._closed
                    and project_id not in self._failed_shutdowns
                ):
                    leases.remove(session_id)
                    self._project_leases.pop(project_id, None)
                    self._idle_shutdowns[project_id] = asyncio.create_task(
                        self._shut_down_when_idle(project_id, state, keep_warm_seconds)
                    )
                    return
                stopping = asyncio.create_task(
                    self._finish_final_project_release(project_id, session_id, state)
                )
                self._project_shutdown_tasks[project_id] = stopping
        try:
            await asyncio.shield(stopping)
        except asyncio.CancelledError:
            await settle_owned_task(stopping)
            raise

    def _cancel_idle_shutdown_locked(self, project_id: str) -> None:
        timer = self._idle_shutdowns.pop(project_id, None)
        if timer is not None:
            timer.cancel()

    async def _stop_idle_runtimes_locked(self) -> None:
        """Stop every runtime kept warm with no lease; the caller holds the
        maintenance lock."""
        for project_id in tuple(self._idle_shutdowns):
            self._cancel_idle_shutdown_locked(project_id)
            state = self.active_projects.get(project_id)
            if state is None or self._project_leases.get(project_id):
                continue
            try:
                await state.shutdown()
            except Exception:
                # Half-stopped: keep chats off it and retry later.
                self._failed_shutdowns.add(project_id)
                self._idle_shutdowns[project_id] = asyncio.create_task(
                    self._shut_down_when_idle(
                        project_id, state, IDLE_SHUTDOWN_RETRY_SECONDS
                    )
                )
                raise
            self._failed_shutdowns.discard(project_id)
            if self.active_projects.get(project_id) is state:
                del self.active_projects[project_id]

    async def _shut_down_when_idle(
        self, project_id: str, state: ProjectRuntime, delay: float
    ) -> None:
        await asyncio.sleep(delay)
        async with self.maintenance_service.lock:
            if self._idle_shutdowns.get(project_id) is not asyncio.current_task():
                return
            del self._idle_shutdowns[project_id]
            if (
                self._project_leases.get(project_id)
                or self.active_projects.get(project_id) is not state
                or project_id in self._project_shutdown_tasks
            ):
                return
            stopping = asyncio.create_task(
                self._finish_final_project_release(project_id, None, state)
            )
            self._project_shutdown_tasks[project_id] = stopping
        try:
            await asyncio.shield(stopping)
        except Exception:
            # Nothing awaits this timer. The runtime stays marked as failed,
            # so no chat uses it; try again after another wait.
            logger.exception("Could not stop idle project runtime {}", project_id)
            async with self.maintenance_service.lock:
                if (
                    not self._closed
                    and self.active_projects.get(project_id) is state
                    and not self._project_leases.get(project_id)
                    and project_id not in self._idle_shutdowns
                ):
                    self._idle_shutdowns[project_id] = asyncio.create_task(
                        self._shut_down_when_idle(project_id, state, delay)
                    )

    async def _finish_final_project_release(
        self, project_id: str, session_id: str | None, state: ProjectRuntime
    ) -> None:
        completed = False
        try:
            await state.shutdown()
            completed = True
        finally:
            async with self.maintenance_service.lock:
                if completed:
                    self._failed_shutdowns.discard(project_id)
                else:
                    self._failed_shutdowns.add(project_id)
                if completed:
                    if self.active_projects.get(project_id) is state:
                        self.active_projects.pop(project_id, None)
                    # An idle shutdown (session_id None) holds no lease.
                    if session_id is not None:
                        self._project_leases[project_id].remove(session_id)
                    self._project_leases.pop(project_id, None)
                    logger.info(f"Released ProjectRuntime for project_id: {project_id}")
                self._project_shutdown_tasks.pop(project_id, None)
        if completed:
            # The last chat closed: nothing is left to use its services.
            await self._stop_project_services(project_id)

    async def shutdown(self) -> None:
        """Stop every remaining project runtime before shared resources close."""

        await self.maintenance_scheduler.stop()

        async with self.maintenance_service.lock:
            if self._closed and not self.active_projects:
                return
            self._closed = True
            idle_timers = tuple(self._idle_shutdowns.values())
            self._idle_shutdowns.clear()
            for timer in idle_timers:
                timer.cancel()
            pending_releases = tuple(self._project_shutdown_tasks.values())

        if idle_timers:
            await asyncio.gather(*idle_timers, return_exceptions=True)
        if pending_releases:
            await asyncio.gather(*pending_releases, return_exceptions=True)

        async with self.maintenance_service.lock:
            states = list(self.active_projects.items())

        results = await asyncio.gather(
            *(state.shutdown() for _, state in states),
            return_exceptions=True,
        )
        failures = []
        async with self.maintenance_service.lock:
            for (project_id, state), result in zip(states, results, strict=True):
                if isinstance(result, Exception):
                    failures.append(result)
                    continue
                if self.active_projects.get(project_id) is state:
                    self.active_projects.pop(project_id, None)
                    self._project_leases.pop(project_id, None)
        if failures:
            raise RuntimeError(
                f"Failed to shut down {len(failures)} project runtime(s)"
            ) from failures[0]


def _project_connections(names) -> list[str]:
    """Saved logins a project's sandbox commands may use: known sandbox
    services only, deduplicated and sorted."""
    from common.credential_store import SANDBOX_SERVICES

    if not isinstance(names, (list, tuple)) or not all(isinstance(name, str) for name in names):
        raise ValueError("connections must be a list of service names")
    unknown = sorted(set(names) - SANDBOX_SERVICES)
    if unknown:
        raise ValueError(
            "Unknown connections: " + ", ".join(unknown)
            + ". Choose from: " + ", ".join(sorted(SANDBOX_SERVICES))
        )
    return sorted(set(names))


def _sandbox_profile(profile) -> Optional[str]:
    """A known sandbox profile, or None for the app default."""
    from core.sandbox.profiles import SANDBOX_PROFILES

    if profile is None:
        return None
    if profile not in SANDBOX_PROFILES:
        raise ValueError(
            f"Unknown sandbox profile {profile!r}; choose one of: {', '.join(SANDBOX_PROFILES)}"
        )
    return profile
