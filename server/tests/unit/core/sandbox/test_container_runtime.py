import json

import httpx
import pytest

from infrastructure.container_runtime import (
    ContainerRuntime,
    ContainerRuntimeError,
    discover,
)


@pytest.mark.parametrize(
    ("info", "rootless"),
    [({"SecurityOptions": []}, False), ({"SecurityOptions": ["name=rootless"]}, True)],
)
async def test_identifies_rootless_docker(info, rootless):
    def respond(request):
        if request.url.path == "/_ping":
            return httpx.Response(200, text="OK")
        return httpx.Response(200, json=info)

    runtime = ContainerRuntime("/fake.sock", httpx.MockTransport(respond))
    try:
        assert await runtime.ping()
        await runtime.identify()
        assert runtime.rootless is rootless
    finally:
        await runtime.close()


async def test_container_and_volume_requests_are_scoped_and_encoded():
    requests = []

    def respond(request):
        requests.append(request)
        if request.url.path == "/containers/create":
            return httpx.Response(201, json={"Id": "container-1"})
        if request.url.path == "/containers/json":
            return httpx.Response(200, json=[{"Id": "container-1"}])
        if request.url.path == "/volumes/create":
            return httpx.Response(201, json={"Name": "home-1"})
        if request.url.path.endswith("/wait"):
            return httpx.Response(200, json={"StatusCode": 0})
        return httpx.Response(200, json={"Id": "container-1"})

    runtime = ContainerRuntime("/fake.sock", httpx.MockTransport(respond))
    try:
        assert await runtime.create_container("project-1", {"Image": "ubuntu:24.04"}) == "container-1"
        await runtime.start("container-1")
        await runtime.stop("container-1", timeout=5)
        assert (await runtime.inspect("container-1"))["Id"] == "container-1"
        assert (await runtime.wait("container-1"))["StatusCode"] == 0
        assert await runtime.list_containers({"knoggin.owner": "alice"}) == [
            {"Id": "container-1"}
        ]
        await runtime.remove("container-1")
        assert (await runtime.create_volume("home-1", {"knoggin.owner": "alice"}))["Name"] == "home-1"
        await runtime.remove_volume("home-1")
    finally:
        await runtime.close()

    assert [(r.method, r.url.path) for r in requests] == [
        ("POST", "/containers/create"),
        ("POST", "/containers/container-1/start"),
        ("POST", "/containers/container-1/stop"),
        ("GET", "/containers/container-1/json"),
        ("POST", "/containers/container-1/wait"),
        ("GET", "/containers/json"),
        ("DELETE", "/containers/container-1"),
        ("POST", "/volumes/create"),
        ("DELETE", "/volumes/home-1"),
    ]
    assert requests[0].url.params["name"] == "project-1"
    assert json.loads(requests[0].content) == {"Image": "ubuntu:24.04"}
    assert requests[2].url.params["t"] == "5"
    assert json.loads(requests[5].url.params["filters"]) == {
        "label": ["knoggin.owner=alice"]
    }
    assert requests[6].url.params["force"] == "true"
    assert json.loads(requests[7].content) == {
        "Name": "home-1", "Labels": {"knoggin.owner": "alice"}
    }


async def test_image_lookup_pull_and_api_errors():
    requests = []

    def respond(request):
        requests.append(request)
        if request.method == "GET" and request.url.path.startswith("/images/"):
            return httpx.Response(404, json={"message": "No such image"})
        if request.url.path == "/images/create":
            return httpx.Response(200, text='{"status":"Pulling"}\n{"error":"denied"}\n')
        return httpx.Response(409, json={"message": "name conflict"})

    runtime = ContainerRuntime("/fake.sock", httpx.MockTransport(respond))
    try:
        assert await runtime.image_exists("ubuntu:24.04") is False
        with pytest.raises(ContainerRuntimeError, match="denied"):
            await runtime.pull("ubuntu:24.04")
        with pytest.raises(ContainerRuntimeError, match="name conflict") as error:
            await runtime.create_container("existing", {"Image": "ubuntu:24.04"})
        assert error.value.status_code == 409
    finally:
        await runtime.close()
    assert requests[1].url.params["fromImage"] == "ubuntu:24.04"


async def test_transport_error_has_no_http_status():
    def fail(request):
        raise httpx.ConnectError("socket unavailable", request=request)

    runtime = ContainerRuntime("/fake.sock", httpx.MockTransport(fail))
    try:
        with pytest.raises(ContainerRuntimeError, match="socket unavailable") as error:
            await runtime.ping()
        assert error.value.status_code is None
    finally:
        await runtime.close()


async def test_discovery_tries_sockets_in_order(monkeypatch):
    attempted = []

    def make_transport(*, uds):
        attempted.append(uds)

        def respond(request):
            if uds == "/run/user/123/docker.sock":
                raise httpx.ConnectError("unavailable", request=request)
            if request.url.path == "/_ping":
                return httpx.Response(200, text="OK")
            return httpx.Response(200, json={"SecurityOptions": []})

        return httpx.MockTransport(respond)

    monkeypatch.setenv("XDG_RUNTIME_DIR", "/run/user/123")
    monkeypatch.setattr("infrastructure.container_runtime.httpx.AsyncHTTPTransport", make_transport)
    runtime = await discover()
    assert runtime is not None
    try:
        assert runtime.socket_path == "/var/run/docker.sock"
        assert attempted == ["/run/user/123/docker.sock", "/var/run/docker.sock"]
    finally:
        await runtime.close()


def _frame(payload: bytes, stream: int = 1) -> bytes:
    return bytes([stream, 0, 0, 0]) + len(payload).to_bytes(4, "big") + payload


async def test_logs_keep_the_end_of_both_streams_and_report_errors():
    bodies = {
        "/containers/web/logs": _frame(b"starting\n") + _frame(b"warn: slow\n", 2) + _frame(b"ready\n"),
        "/containers/bad-stream/logs": _frame(b"x", 3),
        "/containers/huge/logs": bytes([1, 0, 0, 0]) + (2 * 1024 * 1024).to_bytes(4, "big"),
        "/containers/cut/logs": _frame(b"whole") + b"\x01\x00",
    }

    def respond(request):
        if request.url.path == "/containers/gone/logs":
            return httpx.Response(404, json={"message": "no such container"})
        if request.url.path == "/containers/broken/logs":
            raise httpx.ConnectError("socket closed")
        assert request.url.params["tail"] == "200"
        return httpx.Response(200, content=bodies[request.url.path])

    runtime = ContainerRuntime("/fake.sock", httpx.MockTransport(respond))
    try:
        assert await runtime.logs("web", max_bytes=1_000) == "starting\nwarn: slow\nready\n"
        assert await runtime.logs("web", max_bytes=6) == "ready\n"
        for name, message in [
            ("gone", "no such container"),
            ("broken", "socket closed"),
            ("bad-stream", "Invalid exec output stream"),
            ("huge", "exceeds 1 MiB"),
            ("cut", "Incomplete"),
        ]:
            with pytest.raises(ContainerRuntimeError, match=message):
                await runtime.logs(name, max_bytes=100)
    finally:
        await runtime.close()


@pytest.mark.parametrize("info", ["not json", {"SecurityOptions": None}, []])
async def test_discover_skips_a_socket_with_unusable_info(monkeypatch, info):
    closed = []
    created = []

    class FakeRuntime(ContainerRuntime):
        def __init__(self, socket_path):
            def respond(request):
                if request.url.path == "/_ping":
                    return httpx.Response(200, text="OK")
                if isinstance(info, str):
                    return httpx.Response(200, text=info)
                return httpx.Response(200, json=info)

            super().__init__(socket_path, httpx.MockTransport(respond))
            created.append(socket_path)

        async def close(self):
            closed.append(self.socket_path if hasattr(self, "socket_path") else None)
            await super().close()

    monkeypatch.setenv("XDG_RUNTIME_DIR", "/run/user/1")
    monkeypatch.setattr("infrastructure.container_runtime.ContainerRuntime", FakeRuntime)

    runtime = await discover()

    if isinstance(info, str):
        assert runtime is None
        assert len(created) == 2 and len(closed) == 2
    else:
        assert runtime is not None
        assert runtime.rootless is False
        await runtime.close()
