import asyncio
from types import SimpleNamespace
from uuid import uuid4

import pytest

from common.exceptions import WorkspaceConflictError
from common.schema.settings import RootConfig
from core.knowledge.documents import ProjectFilesystemFactory
from core.project.project_manager import ProjectManager
from tests.fixtures.factories import make_domain_config


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.requires_pgvector
@pytest.mark.no_network
async def test_a_project_holds_up_to_its_limit_of_workspaces(real_postgres_client, tmp_path):
    manager = ProjectManager(
        SimpleNamespace(postgres=real_postgres_client),
        user_name="ada",
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
        config_manager=SimpleNamespace(config=RootConfig()),
    )
    project = await manager.create_project("Repos", domain_config=make_domain_config(version=0))
    project_id = project["id"]

    for name in ("backend", "frontend", "infra"):
        await manager.add_workspace(project_id, name)
    with pytest.raises(ValueError):
        await manager.add_workspace(project_id, "docs")  # over the default of 3
    with pytest.raises(ValueError):
        await manager.add_workspace(project_id, "a/b")
    assert list((await manager.get_project(project_id))["workspaces"]) == [
        "backend", "frontend", "infra",
    ]

    document_id = uuid4()
    await real_postgres_client.execute(
        """INSERT INTO public.project_documents (
               document_id, project_id, original_name, relative_path, size_bytes, content_hash
           ) VALUES (%s, %s, 'main.py', 'backend/main.py', 1, 'hash')""",
        (document_id, project_id),
    )
    with pytest.raises(WorkspaceConflictError):
        await manager.remove_workspace(project_id, "backend")
    # A file merely starting with the name is outside the workspace.
    await real_postgres_client.execute(
        "UPDATE public.project_documents SET relative_path = 'backend-notes.md' "
        "WHERE document_id = %s",
        (document_id,),
    )
    assert list(await manager.remove_workspace(project_id, "backend")) == ["frontend", "infra"]
    assert await manager.remove_workspace(project_id, "backend") is None
    added = await manager.add_workspace(project_id, "docs", read_only=True)
    assert list(added) == ["docs", "frontend", "infra"]  # listed by name
    assert added["docs"].read_only is True and added["infra"].read_only is False

    updated = await manager.update_workspace(project_id, "docs", {"read_only": False})
    assert updated["docs"].read_only is False
    assert await manager.update_workspace(project_id, "missing", {"read_only": True}) is None
    with pytest.raises(ValueError):
        await manager.update_workspace(project_id, "docs", {"colour": "red"})


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_an_archived_project_keeps_its_workspaces_unchanged(real_postgres_client, tmp_path):
    manager = ProjectManager(
        SimpleNamespace(postgres=real_postgres_client),
        user_name="ada",
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
        config_manager=SimpleNamespace(config=RootConfig()),
    )
    project = await manager.create_project("Repos", domain_config=make_domain_config(version=0))
    project_id = project["id"]
    await manager.add_workspace(project_id, "backend")
    await manager.archive_project(project_id)

    with pytest.raises(ValueError, match="not active"):
        await manager.add_workspace(project_id, "frontend")
    assert await manager.update_workspace(project_id, "backend", {"read_only": True}) is None
    assert await manager.remove_workspace(project_id, "backend") is None
    assert list((await manager.get_project(project_id))["workspaces"]) == ["backend"]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.requires_pgvector
@pytest.mark.no_network
async def test_a_workspace_is_not_removed_past_a_document_still_being_indexed(
    real_postgres_client, tmp_path,
):
    manager = ProjectManager(
        SimpleNamespace(postgres=real_postgres_client),
        user_name="ada",
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
        config_manager=SimpleNamespace(config=RootConfig()),
    )
    project = await manager.create_project("Repos", domain_config=make_domain_config(version=0))
    project_id = project["id"]
    await manager.add_workspace(project_id, "backend")

    async with real_postgres_client.transaction() as cur:
        # An index of a new file in the workspace, not yet committed.
        await cur.execute(
            """INSERT INTO public.project_documents (
                   document_id, project_id, original_name, relative_path, size_bytes,
                   content_hash
               ) VALUES (%s, %s, 'main.py', 'backend/main.py', 1, 'hash')""",
            (uuid4(), project_id),
        )
        removal = asyncio.create_task(manager.remove_workspace(project_id, "backend"))
        await asyncio.sleep(0.5)
        assert not removal.done()  # waits for the insert to settle

    with pytest.raises(WorkspaceConflictError):
        await removal
    assert list((await manager.get_project(project_id))["workspaces"]) == ["backend"]
