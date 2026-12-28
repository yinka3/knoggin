import os
from types import SimpleNamespace

import pytest

from common.schema.settings import ContainerRuntimeSettings, WorkspaceCommandSettings
from core.agent.tools.commands import WorkspaceCommandTools
from core.agent.tools.document_search import DocumentSearchTools
from core.sandbox.manager import (
    SandboxManager,
    _checked_visible_paths,
    _set_aside_new_host_run_entries,
    _writable_mounts,
)

WORKSPACES = {"api": {"read_only": False}, "docs": {"read_only": True}}


def _manager(tmp_path):
    manager = SandboxManager(
        user_name="alice", runtime_settings=ContainerRuntimeSettings(),
        command_settings=WorkspaceCommandSettings(), project_manager=None,
        library_root=tmp_path,
    )
    manager._runtime = SimpleNamespace()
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


@pytest.mark.no_network
def test_hooks_and_editor_folders_in_a_writable_mount_are_read_only(tmp_path):
    api = tmp_path / "p1" / "api"
    (api / ".git" / "hooks").mkdir(parents=True)
    (api / ".VSCode").mkdir()
    (api / ".envrc").write_text("export X=1")
    (api / "src").mkdir()
    (tmp_path / "p1" / "docs" / ".git").mkdir(parents=True)  # already read-only

    targets = [":".join(bind.rsplit(":", 2)[-2:]) for bind in _binds(_manager(tmp_path), None)]

    assert targets == [
        "/workspaces/api:rw",
        "/workspaces/api/.VSCode:ro",
        "/workspaces/api/.envrc:ro",
        "/workspaces/api/.git:ro",
        "/workspaces/docs:ro",
    ]

    # A focus on a folder covers its own hooks; a focus inside one is read-only whole.
    (api / "src" / ".git").mkdir()
    targets = [
        ":".join(bind.rsplit(":", 2)[-2:])
        for bind in _binds(_manager(tmp_path), ["api/src", "api/.git/hooks"])
    ]
    assert targets == [
        "/workspaces/api/src:rw",
        "/workspaces/api/src/.git:ro",
        "/workspaces/api/.git/hooks:ro",
    ]


@pytest.mark.no_network
@pytest.mark.skipif(os.name != "posix", reason="symlinks need privileges on Windows")
def test_a_linked_hook_folder_is_not_mounted_from_its_target(tmp_path):
    (tmp_path / "outside").mkdir()
    api = tmp_path / "p1" / "api"
    api.mkdir(parents=True)
    (api / ".git").symlink_to(tmp_path / "outside", target_is_directory=True)

    targets = [":".join(bind.rsplit(":", 2)[-2:]) for bind in _binds(_manager(tmp_path), None)]

    assert targets == ["/workspaces/api:rw", "/workspaces/docs:ro"]


@pytest.mark.no_network
def test_only_writable_focused_folders_are_checked_for_new_hook_folders(tmp_path):
    project = tmp_path / "p1"
    (project / "api" / "src").mkdir(parents=True)
    (project / "docs").mkdir()
    mounts = _writable_mounts(WORKSPACES, ["api/src", "api/.git/hooks", "docs/guide.md"])
    assert mounts == ["api/src"]
    assert _writable_mounts(WORKSPACES, None) == ["api"]

    before = set()
    (project / "api" / "src" / ".git").mkdir()
    (project / "docs" / ".git").mkdir()  # read-only, so a command cannot have made it

    assert _set_aside_new_host_run_entries(project, mounts, before) == ["api/src/.git"]
    assert not (project / "api" / "src" / ".git").exists()
    assert (project / "docs" / ".git").is_dir()
    assert _set_aside_new_host_run_entries(project, mounts, before) == []
