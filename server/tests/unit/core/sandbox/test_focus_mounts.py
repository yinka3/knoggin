import os
from types import SimpleNamespace

import pytest

from common.schema.settings import ContainerRuntimeSettings, WorkspaceCommandSettings
from core.agent.tools.commands import WorkspaceCommandTools
from core.agent.tools.search import DocumentSearchTools
from core.sandbox.manager import SandboxManager, _checked_visible_paths

WORKSPACES = {"api": {"read_only": False}, "docs": {"read_only": True}}


def _manager(tmp_path):
    manager = SandboxManager(
        user_name="alice", runtime_settings=ContainerRuntimeSettings(),
        command_settings=WorkspaceCommandSettings(), project_manager=None,
        library_root=tmp_path,
    )
    manager._runtime = SimpleNamespace(is_podman=True)  # no host uid needed
    return manager


def _binds(manager, visible_paths):
    config = manager._project_config(
        "p1", WORKSPACES, {}, image="img", visible_paths=visible_paths,
    )
    return [bind for bind in config["HostConfig"]["Binds"] if "/workspaces/" in bind]


@pytest.mark.no_network
def test_without_a_focus_every_workspace_is_mounted(tmp_path):
    binds = _binds(_manager(tmp_path), None)

    # The host part may hold a drive colon on Windows; the target and mode
    # are always the last two fields.
    assert [":".join(bind.rsplit(":", 2)[-2:]) for bind in binds] == [
        "/workspaces/api:rw", "/workspaces/docs:ro",
    ]


@pytest.mark.no_network
def test_a_restrictive_focus_mounts_only_the_focused_path(tmp_path):
    (tmp_path / "p1" / "api" / "src").mkdir(parents=True)
    (tmp_path / "p1" / "api" / "secret.env").write_text("x")

    binds = _binds(_manager(tmp_path), ["api/src"])

    assert len(binds) == 1 and binds[0].endswith(":/workspaces/api/src:rw")


@pytest.mark.no_network
def test_focus_paths_are_checked(tmp_path):
    (tmp_path / "p1" / "api").mkdir(parents=True)
    manager = _manager(tmp_path)

    with pytest.raises(ValueError, match="not in the api workspace"):
        _checked_visible_paths(["docs/guide.md"], "api")
    with pytest.raises(ValueError, match="plain paths"):
        _checked_visible_paths(["api/../docs"], "api")
    with pytest.raises(ValueError, match="does not exist"):
        _binds(manager, ["api/missing"])
    assert _checked_visible_paths(None, "api") is None


@pytest.mark.no_network
@pytest.mark.skipif(os.name != "posix", reason="symlinks need privileges on Windows")
def test_a_focused_path_through_a_link_is_refused(tmp_path):
    (tmp_path / "outside").mkdir()
    (tmp_path / "p1" / "api").mkdir(parents=True)
    (tmp_path / "p1" / "api" / "link").symlink_to(tmp_path / "outside", target_is_directory=True)

    with pytest.raises(ValueError, match="goes through a link"):
        _binds(_manager(tmp_path), ["api/link"])


class FocusedTools(WorkspaceCommandTools, DocumentSearchTools):
    def __init__(self, focus):
        self.document_focus = focus


@pytest.mark.no_network
@pytest.mark.parametrize(
    ("focus", "expected"),
    [
        (None, None),
        ({"target_type": "subtree", "path_prefix": "api/src/", "behavior": "prefer"}, None),
        ({"target_type": "subtree", "path_prefix": "api/src/", "behavior": "restrict"}, ["api/src"]),
        ({"target_type": "document", "relative_path": "api/main.py", "document_id": "d",
          "behavior": "restrict"}, ["api/main.py"]),
    ],
)
def test_only_a_restrictive_focus_limits_what_commands_see(focus, expected):
    assert FocusedTools(focus)._focus_visible_paths() == expected


@pytest.mark.no_network
def test_focus_paths_inside_the_workspace_are_kept_normalized():
    assert _checked_visible_paths(["api/src/", "api/main.py"], "api") == ["api/src", "api/main.py"]
