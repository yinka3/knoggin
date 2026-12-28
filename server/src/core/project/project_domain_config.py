"""Domain configuration of ProjectManager: validating, previewing and activating a project's entity and relationship types."""

from common.conf.domain_config import DomainConfig
from common.exceptions import WorkspaceConflictError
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
from core.project.status import ProjectStatus


class ProjectDomainConfig:
    """Domain configuration of ProjectManager: validating, previewing and activating a project's entity and relationship types."""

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
