import io
import json
import tarfile

import httpx
import pytest

from infrastructure.container_runtime import ContainerRuntime, ContainerRuntimeError


def _runtime(body):
    seen = {}

    def respond(request):
        seen["path"], seen["params"] = request.url.path, dict(request.url.params)
        with tarfile.open(fileobj=io.BytesIO(request.content)) as archive:
            seen["files"] = archive.getnames()
            seen["dockerfile"] = archive.extractfile("Dockerfile").read().decode()
        return httpx.Response(200, text=body)

    return ContainerRuntime("/fake.sock", httpx.MockTransport(respond)), seen


@pytest.mark.no_network
async def test_an_image_is_built_from_one_dockerfile():
    runtime, seen = _runtime(json.dumps({"stream": "Step 1/2"}) + "\n")

    await runtime.build_image("knoggin-sandbox-full:abc", "FROM python:3.12-slim\n")

    assert seen["path"] == "/build" and seen["params"]["t"] == "knoggin-sandbox-full:abc"
    assert seen["files"] == ["Dockerfile"] and seen["dockerfile"].startswith("FROM python")


@pytest.mark.no_network
async def test_a_failed_build_step_is_an_error_even_with_status_200():
    runtime, _seen = _runtime(json.dumps({"error": "apt-get returned 100"}) + "\n")

    with pytest.raises(ContainerRuntimeError, match="apt-get returned 100"):
        await runtime.build_image("knoggin-sandbox-full:abc", "FROM x\n")


@pytest.mark.no_network
async def test_blank_progress_lines_are_ignored():
    runtime, _seen = _runtime("\n" + json.dumps({"stream": "done"}) + "\n\n")

    await runtime.build_image("knoggin-sandbox-full:abc", "FROM x\n")
