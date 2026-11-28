"""Sandbox images, one per profile, built on the host on first use.

Sandbox containers are created through the host's Docker or Podman, so their
image must exist there. "minimal" is the pinned upstream Python image
(``workspace_commands.default_image``) and is pulled. The other profiles are
small Dockerfiles kept here and built locally: no registry is needed, and the
tag carries a hash of the Dockerfile, so a changed Dockerfile is rebuilt.

Languages beyond these are installed into the sandbox home by the agent
(pip_install, npm_install) or added as a new profile here.
"""

from __future__ import annotations

import hashlib
from typing import Literal

SandboxProfile = Literal["minimal", "full", "cpp", "go"]
SANDBOX_PROFILES: tuple[str, ...] = ("minimal", "full", "cpp", "go")

# The same pinned base as the minimal profile.
_BASE_IMAGE = (
    "docker.io/library/python:3.12-slim@sha256:"
    "12316debbfb86890f6b2d825820612741ba527ad5a44e3902759141d572bfe8f"
)

# git for git_clone; Node/npm for npm_install and JavaScript; the SQLite CLI;
# DuckDB to query CSV, Parquet and JSON files with SQL.
_FULL = f"""\
FROM {_BASE_IMAGE}
RUN apt-get update \\
    && apt-get install -y --no-install-recommends ca-certificates git nodejs npm sqlite3 \\
    && rm -rf /var/lib/apt/lists/*
RUN python -m pip install --no-cache-dir --disable-pip-version-check duckdb==1.1.3
# Packages from npm_install land in the sandbox home.
ENV NODE_PATH=/home/sandbox/node/node_modules \\
    PATH=/home/sandbox/node/node_modules/.bin:$PATH
"""

# C and C++ on top of full. CXXFLAGS makes make and CMake builds use C++20;
# a direct g++ call still needs -std=c++20.
_CPP = _FULL + """\
RUN apt-get update \\
    && apt-get install -y --no-install-recommends build-essential cmake \\
    && rm -rf /var/lib/apt/lists/*
ENV CXXFLAGS=-std=c++20
"""

# Go on top of full, from the base image's Debian release. Modules and the
# build cache go to the sandbox home, which persists.
_GO = _FULL + """\
RUN apt-get update \\
    && apt-get install -y --no-install-recommends golang \\
    && rm -rf /var/lib/apt/lists/*
ENV GOPATH=/home/sandbox/go \\
    GOCACHE=/home/sandbox/.cache/go-build
"""

_DOCKERFILES: dict[str, str] = {"full": _FULL, "cpp": _CPP, "go": _GO}


def profile_image(profile: str, minimal_image: str) -> tuple[str, str | None]:
    """The image reference for ``profile`` and, for a built profile, its
    Dockerfile (None means pull the reference instead)."""

    if profile == "minimal":
        return minimal_image, None
    try:
        dockerfile = _DOCKERFILES[profile]
    except KeyError:
        raise ValueError(
            f"Unknown sandbox profile {profile!r}; choose one of: {', '.join(SANDBOX_PROFILES)}"
        ) from None
    digest = hashlib.sha256(dockerfile.encode("utf-8")).hexdigest()[:12]
    return f"knoggin-sandbox-{profile}:{digest}", dockerfile
