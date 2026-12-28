"""Workspaces of ProjectManager: the folders outside the project a user connects to it."""


from common.conf.manager import ConfigManager
from common.exceptions import WorkspaceConflictError
from core.project.project_files import (
    WorkspaceSettings,
    parse_workspaces,
    workspace_name,
)


class ProjectWorkspaces:
    """Workspaces of ProjectManager: the folders outside the project a user connects to it."""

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
        workspaces = await self._project_writer.add_workspace(
            user_name=self.user_name, project_id=project_id, name=name,
            settings=settings.model_dump_json(), limit=limit,
        )
        if workspaces is None:
            raise ValueError(
                f"Workspace exists, the project has {limit} already, or it is not active"
            )
        return parse_workspaces(workspaces)

    async def _update_workspace_locked(
        self, project_id: str, name: str, changes: dict
    ) -> dict[str, WorkspaceSettings] | None:
        current = (await self._workspaces(project_id)).get(name)
        if current is None:
            return None
        settings = WorkspaceSettings.model_validate({**current.model_dump(), **changes})
        workspaces = await self._project_writer.update_workspace(
            user_name=self.user_name, project_id=project_id, name=name,
            settings=settings.model_dump_json(),
        )
        return None if workspaces is None else parse_workspaces(workspaces)

    async def _workspaces(self, project_id: str) -> dict[str, WorkspaceSettings]:
        workspaces = await self._project_reader.workspaces(
            user_name=self.user_name, project_id=project_id
        )
        return {} if workspaces is None else parse_workspaces(workspaces)

    async def _remove_workspace_locked(
        self, project_id: str, name: str
    ) -> dict[str, WorkspaceSettings] | None:
        where = {"user_name": self.user_name, "project_id": project_id, "name": name}
        writer = self._project_writer
        async with self.pg.transaction() as cur:
            if not await writer.lock_workspace(cur, **where):
                return None
            if await writer.workspace_has_documents(cur, **where):
                raise WorkspaceConflictError(f"Workspace '{name}' still has documents")
            workspaces = await writer.remove_workspace(cur, **where)
        return parse_workspaces(workspaces)
