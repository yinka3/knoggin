"""A cataloged file the server can no longer read stays listed, marked.

Losing read access is often temporary (a permission change, a folder
locked down, a file open elsewhere), so the document keeps its row and
status instead of being tombstoned, and the mark clears once it can be
read again.
"""

import os
import stat

import pytest

from core.knowledge.documents import DocumentService, ProjectFilesystemFactory

pytestmark = pytest.mark.skipif(
    os.name == "nt" or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="needs POSIX permissions that apply to the test user",
)


class NoEmbedding:
    async def encode(self, values):
        return [[0.0] * 768 for _ in values]


async def _rows(client):
    rows = await client.fetch_all(
        "SELECT relative_path, status, unreadable_since FROM public.project_documents "
        "WHERE project_id = 'project-1' ORDER BY relative_path"
    )
    return {
        row["relative_path"]: (row["status"], row["unreadable_since"] is not None)
        for row in rows
    }


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_unreadable_files_stay_cataloged_and_recover(real_postgres_client, tmp_path):
    service = DocumentService(
        project_id="project-1",
        postgres_client=real_postgres_client,
        embedding_service=NoEmbedding(),
        document_rerank_enabled=False,
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
    )
    root = service._filesystem.root
    for name in ("open.md", "secret.md", "locked/inner.md"):
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(f"{name} text\n")
    assert (await service.reconcile_project_files())["created"] == 3
    before = await _rows(real_postgres_client)

    secret, locked = root / "secret.md", root / "locked"
    secret.chmod(0)
    locked.chmod(0)
    try:
        result = await service.reconcile_project_files()
        assert result["deleted"] == 0 and result["changed"] == 0
        marked = await _rows(real_postgres_client)
        assert marked == {
            "locked/inner.md": (before["locked/inner.md"][0], True),
            "open.md": (before["open.md"][0], False),
            "secret.md": (before["secret.md"][0], True),
        }
        # Nothing new to write on the next pass.
        assert (await service.reconcile_project_files())["deleted"] == 0
        assert await _rows(real_postgres_client) == marked
    finally:
        secret.chmod(stat.S_IRUSR | stat.S_IWUSR)
        locked.chmod(stat.S_IRWXU)

    result = await service.reconcile_project_files()
    assert result == {**result, "created": 0, "changed": 0, "deleted": 0}
    assert await _rows(real_postgres_client) == before

    # A file that is gone, not unreadable, is still tombstoned.
    secret.unlink()
    assert (await service.reconcile_project_files())["deleted"] == 1
