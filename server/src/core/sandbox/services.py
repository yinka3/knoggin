"""Long-running services in a project's sandbox.

Each project's sandbox is a small group of containers that share one
loopback-only network, held by a tiny "holder" container:

- every command runs in a fresh container, removed when it ends, so nothing
  it starts outlives it;
- every service (a database, a dev server) runs in a container of its own,
  with its own memory cap, until it is stopped, the project sits idle, its
  last chat closes, or it is archived or deleted.

Commands reach services on localhost; nothing reaches the internet.
"""

import re

MAX_SERVICES = 5
SERVICE_NAME = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
LOG_TAIL_BYTES = 3_000


def check_service_name(name) -> str:
    if not isinstance(name, str) or not SERVICE_NAME.match(name):
        raise ValueError(
            "service name must be 1-32 lowercase letters, digits, - or _, "
            "starting with a letter or digit"
        )
    return name
