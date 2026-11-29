import pytest


@pytest.fixture(autouse=True)
def host_user(monkeypatch):
    """Containers run as the host uid, which Windows doesn't have."""
    monkeypatch.setattr("core.sandbox.manager._host_user", lambda: "1000:1000")
