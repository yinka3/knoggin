import pytest

from common.host_run_paths import host_run_part


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("path", "part"),
    [
        ("api/.git/hooks/pre-commit", ".git"),
        (".vscode/tasks.json", ".vscode"),
        ("api/.GIT/config", ".GIT"),  # Windows and macOS ignore case
        ("api/.git./config", ".git."),  # Windows drops a trailing dot
        ("api/.git::$INDEX_ALLOCATION/config", ".git::$INDEX_ALLOCATION"),
        ("api\\.husky\\pre-commit", ".husky"),
        ("api/.envrc", ".envrc"),
        ("api/notes/.idea/workspace.xml", ".idea"),
        ("api/src/git/notes.md", None),
        ("api/.github/workflows/ci.yml", None),
        ("api/.gitignore", None),
        ("api/..", None),
    ],
)
def test_paths_that_run_on_the_users_machine(path, part):
    assert host_run_part(path) == part
