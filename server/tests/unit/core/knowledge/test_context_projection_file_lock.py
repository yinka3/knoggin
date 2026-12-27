import asyncio
import time

import pytest

from core.knowledge.context.projection import ContextProjection
from core.knowledge.documents.filesystem import ProjectFilesystem


@pytest.mark.unit
@pytest.mark.no_network
async def test_writing_context_waits_for_the_file_lock_without_blocking_the_loop(tmp_path):
    # A document save holds the project file lock across awaited catalog
    # work and releases it on this event loop. A Context write that waited on
    # the loop kept that release from running until the lock wait timed out.
    filesystem = ProjectFilesystem(tmp_path / "project")
    projection = ContextProjection(reader=None, writer=None, filesystem=filesystem)
    lease = await asyncio.to_thread(filesystem.acquire_mutation_lease)

    async def save_then_release():
        await asyncio.sleep(0.2)
        await asyncio.to_thread(filesystem.release_mutation_lease, lease)

    started = time.monotonic()
    await asyncio.gather(
        save_then_release(),
        projection._write_file(b"# Project Context\n", expected_hash=None),
    )

    assert time.monotonic() - started < 5
    assert filesystem.read_bytes("CONTEXT.md") == b"# Project Context\n"
