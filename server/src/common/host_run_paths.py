"""Workspace paths whose contents run later on the user's own machine.

Git and Mercurial run hooks and config commands (core.fsmonitor, aliases)
from their metadata, editors run tasks and settings from their folders, and
direnv and Husky run their scripts. A sandboxed agent that wrote one of these
could run code outside the sandbox the next time the user opens the folder
or commits. Agents may read them but never write them.
"""

from __future__ import annotations

from pathlib import PurePosixPath

HOST_RUN_NAMES = frozenset({
    ".git",
    ".hg",
    ".svn",
    ".jj",
    ".vscode",
    ".idea",
    ".devcontainer",
    ".husky",
    ".envrc",
})


def _plain(part: str) -> str:
    # Windows opens ".git::$INDEX_ALLOCATION" as .git and drops trailing dots
    # and spaces (".git." opens .git); Windows and macOS ignore case.
    name = part.split(":", 1)[0]
    return name.rstrip(". ").casefold() if name.strip(". ") else name


def host_run_part(path: str) -> str | None:
    """The first part of a project-relative path that runs on the host, if any."""

    for part in PurePosixPath(path.replace("\\", "/")).parts:
        if _plain(part) in HOST_RUN_NAMES:
            return part
    return None
