"""CI sets KNOGGIN_REQUIRE_DOCKER so these tests fail without a Docker
socket instead of quietly skipping and leaving the job green."""

import asyncio
import os

import pytest

from infrastructure.container_runtime import discover


async def _docker_found() -> bool:
    runtime = await discover()
    if runtime is None:
        return False
    await runtime.close()
    return True


@pytest.fixture(scope="session", autouse=True)
def required_docker():
    if os.environ.get("KNOGGIN_REQUIRE_DOCKER") and not asyncio.run(_docker_found()):
        pytest.fail("Container tests need Docker, and no Docker socket was found")
