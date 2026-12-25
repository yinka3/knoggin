"""Top-level application runtime and ordered shutdown ownership."""

from __future__ import annotations

import asyncio
import os
import tempfile
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from loguru import logger

from common.conf.manager import ConfigManager
from common.schema.settings import RootConfig
from common.utils.lifecycle import settle_owned_task
from common.utils.stale_files import remove_stale_entries
from common.utils.time_utils import get_now
from core.agent.agent_manager import AgentManager
from core.agent.orchestrator import AgentOrchestrator
from core.community.runtime import AACRuntime
from core.health.service import RuntimeHealthService
from core.knowledge.documents import ProjectFilesystemFactory
from core.project.project_manager import ProjectManager
from core.sandbox.manager import SandboxManager
from core.session.session_manager import SessionManager
from runtime.resources import RuntimeResources


@dataclass(frozen=True, slots=True)
class ShutdownFailure:
    """One phase failure collected while remaining shutdown phases continue."""

    phase: str
    error: Exception


class ApplicationShutdownError(RuntimeError):
    """Raised only after every top-level shutdown phase has been attempted."""

    def __init__(self, failures: tuple[ShutdownFailure, ...]) -> None:
        self.failures = failures
        phases = ", ".join(failure.phase for failure in failures)
        super().__init__(f"Application shutdown failed in phase(s): {phases}")


class _StartupCleanup:
    """Retain partially constructed application owners until unwind succeeds."""

    def __init__(self, resources):
        self.owners = {"resources": resources}
        self._lock = asyncio.Lock()

    async def shutdown(self):
        async with self._lock:
            failures = []
            for phase in ("aac", "sessions", "sandbox", "projects", "resources"):
                if phase not in self.owners:
                    continue
                if phase == "projects" and any(
                    name in self.owners for name in ("sessions", "sandbox")
                ):
                    continue
                if phase == "resources" and any(
                    name in self.owners for name in ("aac", "sessions", "sandbox", "projects")
                ):
                    continue
                try:
                    await self.owners[phase].shutdown()
                except Exception as exc:
                    failures.append(ShutdownFailure(phase, exc))
                else:
                    del self.owners[phase]
            if failures:
                raise ApplicationShutdownError(tuple(failures))


def _remove_crash_leftovers(config_dir: Path, library_root: Path) -> None:
    """Scratch that only exists while work runs; after a hard kill nothing
    owns it, so startup removes what is old enough to be abandoned."""
    removed = remove_stale_entries(
        Path(tempfile.gettempdir()), ("knoggin-docling-*", "knoggin-folder-intake-*"),
    )
    removed += remove_stale_entries(Path(config_dir), (".credentials.json.*.tmp",))
    removed += remove_stale_entries(
        library_root / ".knoggin-file-locks", (".knoggin-admission-*.tmp",),
    )
    if removed:
        logger.info("Removed {} scratch file(s) left by an earlier process", removed)  # pragma: no cover


@dataclass(slots=True)
class ApplicationRuntime:
    """The root owner of shared resources, projects, sessions, and health."""

    config_manager: ConfigManager
    resources: RuntimeResources
    projects: ProjectManager
    sessions: SessionManager
    agent_manager: AgentManager
    agent_orchestrator: AgentOrchestrator
    aac_runtime: AACRuntime
    startup_config: RootConfig | None = None
    sandbox: SandboxManager | None = None
    health_service: RuntimeHealthService = field(init=False)
    started_at: datetime = field(init=False)
    _shutdown_complete: bool = field(init=False, default=False, repr=False)
    _shutdown_lock: asyncio.Lock = field(init=False, default_factory=asyncio.Lock, repr=False)
    _completed_shutdown_phases: set[str] = field(init=False, default_factory=set, repr=False)
    _shutdown_error: ApplicationShutdownError | None = field(
        init=False,
        default=None,
        repr=False,
    )

    def __post_init__(self) -> None:
        self.started_at = get_now()
        self.health_service = RuntimeHealthService(
            resources=self.resources,
            projects=self.projects,
            sessions=self.sessions,
            sandbox=self.sandbox,
            started_at=self.started_at,
        )
        self.sessions.attach_health_service(self.health_service)

    @classmethod
    async def start(
        cls,
        *,
        user_name: str,
        config_dir: str | Path,
        thread_workers: int | None = None,
    ) -> "ApplicationRuntime":
        """Build the canonical runtime whose shutdown owns every live layer."""

        config_manager = ConfigManager.initialize(config_dir)
        startup_config = config_manager.config
        resources = await RuntimeResources.create(thread_workers=thread_workers, config_manager=config_manager)
        startup_cleanup = _StartupCleanup(resources)
        try:
            knowledge_store = resources.knowledge_store
            if knowledge_store is None:
                raise RuntimeError("Runtime resources did not initialize KnowledgeStore")
            await knowledge_store.ensure_identity_entity(
                user_name,
                config_manager.config.user_aliases,
            )
            # No session exists yet, so any open exchange belongs to a run
            # that died with an earlier process; left open, it would block its
            # session's semantic FIFO until manual repair.
            orphaned = await knowledge_store.close_orphaned_open_exchanges(
                user_name=user_name
            )
            if orphaned:
                logger.warning(
                    "Closed {} exchange(s) left open by a previous process", orphaned
                )
            library_root = config_manager.resolve_path(
                config_manager.config.developer_settings.documents.project_library_root
            )
            await asyncio.to_thread(
                _remove_crash_leftovers, config_manager.config_dir, library_root
            )
            filesystem_factory = ProjectFilesystemFactory(library_root)
            projects = ProjectManager(
                resources=resources,
                user_name=user_name,
                filesystem_factory=filesystem_factory,
                config_manager=config_manager,
            )
            startup_cleanup.owners["projects"] = projects
            await projects.start()
            settings = config_manager.config.developer_settings
            runtime_settings = settings.container_runtime
            host_library_root = os.environ.get("KNOGGIN_HOST_LIBRARY_ROOT")
            if host_library_root:
                if not Path(host_library_root).is_absolute():
                    raise ValueError("KNOGGIN_HOST_LIBRARY_ROOT must be an absolute path")
                runtime_settings = runtime_settings.model_copy(
                    update={"host_library_root": host_library_root}
                )
            sandbox = SandboxManager(
                user_name=user_name,
                runtime_settings=runtime_settings,
                command_settings=settings.workspace_commands,
                project_manager=projects,
                library_root=filesystem_factory.library_root,
            )
            projects.attach_sandbox_manager(sandbox)
            startup_cleanup.owners["sandbox"] = sandbox
            await sandbox.start()
            agent_manager = AgentManager(resources, user_name)
            await agent_manager.ensure_default_agent()
            await agent_manager.ensure_maintenance_agent()
            agent_orchestrator = AgentOrchestrator(
                agent_manager,
                config_manager=config_manager,
                entity_maintenance_service=projects.entity_maintenance_service,
                project_maintenance_service=projects.maintenance_service,
                sandbox=sandbox,
                jev_client=getattr(resources, "jev_client", None),
            )
            sessions = SessionManager(
                resources=resources,
                user_name=user_name,
                project_manager=projects,
                agent_orchestrator=agent_orchestrator,
                config_manager=config_manager,
            )
            startup_cleanup.owners["sessions"] = sessions
            aac_runtime = await AACRuntime.create(
                user_name=user_name,
                resources=resources,
                agent_manager=agent_manager,
                config_provider=config_manager,
            )
            startup_cleanup.owners["aac"] = aac_runtime
            await aac_runtime.start()
            await sessions.resume_background_work()
            return cls(
                config_manager=config_manager,
                resources=resources,
                projects=projects,
                sessions=sessions,
                agent_manager=agent_manager,
                agent_orchestrator=agent_orchestrator,
                aac_runtime=aac_runtime,
                startup_config=startup_config,
                sandbox=sandbox,
            )
        except BaseException as exc:
            cleanup = asyncio.create_task(startup_cleanup.shutdown())
            try:
                await settle_owned_task(cleanup)
            except Exception:
                logger.exception("Application startup cleanup failed; owner retained")
                exc.cleanup_owner = startup_cleanup
            raise

    async def shutdown(self) -> None:
        """Retry failed cleanup without closing dependencies of live consumers."""

        async with self._shutdown_lock:
            cleanup = asyncio.create_task(self._shutdown_locked())
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                try:
                    await settle_owned_task(cleanup)
                except Exception:
                    logger.exception("Application cleanup failed while caller was cancelled")
                raise

    async def _shutdown_locked(self) -> None:

        if self._shutdown_complete:
            return

        self.health_service.mark_closing()
        failures: list[ShutdownFailure] = []
        for phase, owner in (
            ("aac", self.aac_runtime),
            ("sessions", self.sessions),
            ("sandbox", self.sandbox),
            ("projects", self.projects),
            ("resources", self.resources),
        ):
            if owner is None:
                continue
            if phase in self._completed_shutdown_phases:
                continue
            if phase == "projects" and (
                "sessions" not in self._completed_shutdown_phases
                or (self.sandbox is not None and "sandbox" not in self._completed_shutdown_phases)
            ):
                continue
            required = {"aac", "sessions", "projects"}
            if self.sandbox is not None:
                required.add("sandbox")
            if phase == "resources" and not required.issubset(self._completed_shutdown_phases):
                continue
            try:
                logger.info(f"Application shutdown phase started: {phase}")
                await owner.shutdown()
                self._completed_shutdown_phases.add(phase)
                logger.info(f"Application shutdown phase completed: {phase}")
            except Exception as exc:
                logger.exception(f"Application shutdown phase failed: {phase}")
                failures.append(ShutdownFailure(phase=phase, error=exc))

        if failures:
            error = ApplicationShutdownError(tuple(failures))
            self._shutdown_error = error
            raise error from failures[0].error
        self._shutdown_error = None
        self._shutdown_complete = True
