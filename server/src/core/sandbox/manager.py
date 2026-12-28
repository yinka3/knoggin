"""Own the sandbox availability check and, later, project containers."""

import asyncio
import hashlib
import json
import os
import re
import shutil
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Callable
from uuid import uuid4

from loguru import logger

from common import credential_store
from common.host_run_paths import host_run_part
from common.schema.settings import ContainerRuntimeSettings, WorkspaceCommandSettings
from core.sandbox import services
from core.sandbox.profiles import profile_image
from infrastructure.container_runtime import (
    ContainerRuntime,
    ContainerRuntimeError,
    discover,
)

if TYPE_CHECKING:
    from core.project.project_manager import ProjectManager

# Containers that stay up between commands: services and their network holder.
_SERVICE_ROLES = frozenset({"service", "holder"})

# The private /tmp of a network command, under each project's .sandbox folder.
# No other container mounts it.
NETWORK_TMP = "network-tmp"

# Rootless Docker maps root in a container to the host user, so files a
# container writes stay the user's and it has no more rights than they do.
CONTAINER_USER = "0:0"

ROOTFUL_DOCKER_MESSAGE = (
    "Docker is running as root. Knoggin needs rootless Docker: "
    "https://docs.docker.com/engine/security/rootless/"
)


def _checked_visible_paths(paths, workspace: str) -> list[str] | None:
    """Project-relative focus paths, each inside ``workspace``; None = all."""
    if paths is None:
        return None
    checked = []
    for path in paths:
        parts = PurePosixPath(path).parts if isinstance(path, str) else ()
        if (
            not parts or PurePosixPath(path).is_absolute() or ".." in parts
            or any(part.startswith(".") for part in parts) or "\x00" in path
        ):
            raise ValueError("visible paths must be plain paths inside the project")
        if parts[0] != workspace:
            raise ValueError(
                f"The focused path {path} is not in the {workspace} workspace; "
                "commands under this focus can only use that path"
            )
        checked.append(PurePosixPath(*parts).as_posix())
    return checked


def _checked_command(workspace, command, cwd) -> Path:
    """Check a workspace command's arguments; returns the relative cwd."""
    if not isinstance(command, str) or not command.strip() or len(command) > 20_000:
        raise ValueError("command must be non-empty and at most 20,000 characters")
    if not isinstance(workspace, str) or not workspace or workspace.startswith(".") or any(
        char in workspace for char in "/\\\x00"
    ):
        raise ValueError("workspace must name one configured workspace")
    if not isinstance(cwd, str) or len(cwd) > 512 or not cwd or "\x00" in cwd:
        raise ValueError("cwd must be a bounded path inside the workspace")
    # A path inside the Linux container, so POSIX rules on every host: on
    # Windows, "/etc" would otherwise not count as absolute.
    relative_cwd = PurePosixPath(cwd)
    if relative_cwd.is_absolute() or ".." in relative_cwd.parts:
        raise ValueError("cwd must stay inside the workspace")
    return Path(*relative_cwd.parts)


def _require_plain_path(project_root: Path, path: str) -> None:
    """The focused path exists and no part of it is a link, so the mount
    cannot be redirected outside the project."""
    current = project_root
    for part in PurePosixPath(path).parts:
        current = current / part
        if current.is_symlink():
            raise ValueError(f"The focused path {path} goes through a link")
    if not current.exists():
        raise ValueError(f"The focused path {path} does not exist")


def _host_run_binds(project_root: Path, host_root: Path, project_id: str, path: str) -> list[str]:
    """Read-only mounts over the hooks, editor folders and the like in the
    top level of one writable mount (``path``, project-relative), so a
    command cannot plant code that runs later on the user's machine.

    A path that is itself such a folder, or inside one, is mounted read-only
    whole by the caller. Links are left alone: one is a file inside the
    writable mount, and its target is not under the project.
    """

    folder = project_root / path
    binds = []
    # By plain name: Windows paths sort without case, which would order the
    # mounts differently there.
    for entry in sorted(folder.iterdir(), key=lambda item: item.name) if folder.is_dir() else ():
        if host_run_part(entry.name) is None or entry.is_symlink():
            continue
        relative = f"{path}/{entry.name}"
        binds.append(f"{host_root / project_id / relative}:/workspaces/{relative}:ro")
    return binds


def _writable_mounts(
    workspaces: dict, visible_paths: list[str] | None
) -> list[str]:
    """The project-relative folders a command container mounts writable."""

    writable = [name for name, settings in sorted(workspaces.items()) if not settings["read_only"]]
    if visible_paths is None:
        return writable
    return [
        path for path in visible_paths
        if path.split("/", 1)[0] in writable and host_run_part(path) is None
    ]


def _host_run_entries(project_root: Path, mounts: list[str]) -> set[str]:
    found = set()
    for path in mounts:
        folder = project_root / path
        for entry in folder.iterdir() if folder.is_dir() and not folder.is_symlink() else ():
            if host_run_part(entry.name) is not None:
                found.add(f"{path}/{entry.name}")
    return found


def _set_aside_new_host_run_entries(
    project_root: Path, mounts: list[str], before: set[str]
) -> list[str]:
    """Move hooks, editor folders and the like that a command created out of
    the workspace, into the project's .sandbox/blocked, where nothing runs
    them. Moved, not deleted, in case the user made one meanwhile."""

    created = sorted(_host_run_entries(project_root, mounts) - before)
    if not created:
        return []
    blocked = project_root / ".sandbox" / "blocked" / uuid4().hex
    for relative in created:
        target = blocked / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        os.replace(project_root / relative, target)
    logger.warning("Set aside {} created by a sandbox command: {}", created, blocked)
    return created


def _recover_sandbox_homes(library_root: Path) -> None:
    """Repair what a killed network command can leave in each sandbox home:
    a pip_install swap cut off between its two renames, and partial
    downloads. Links in the home are the sandbox's own and are never
    followed; a link where a folder is expected is simply removed."""

    for project in library_root.iterdir() if library_root.is_dir() else ():
        home = project / ".sandbox" / "home"
        if project.is_symlink() or not home.is_dir() or home.is_symlink():
            continue
        try:
            _recover_python_swap(home)
            _remove_partial_downloads(home / "downloads")
        except OSError:
            logger.exception("Could not repair sandbox home {}", home)


def _recover_python_swap(home: Path) -> None:
    python, staged, previous = home / "python", home / ".python-next", home / ".python-old"
    if not python.exists() and not python.is_symlink():
        # Killed between "python -> .python-old" and ".python-next -> python":
        # the staged copy is complete (it is only renamed once finished).
        for candidate in (staged, previous):
            if candidate.is_dir() and not candidate.is_symlink():
                os.replace(candidate, python)
                break
    for leftover in (staged, previous):
        if leftover.is_symlink() or leftover.is_file():
            leftover.unlink()
        elif leftover.is_dir():
            shutil.rmtree(leftover)


def _remove_partial_downloads(downloads: Path) -> None:
    if downloads.is_symlink() or not downloads.is_dir():
        return
    for folder, _directories, files in os.walk(downloads, followlinks=False):
        for name in files:
            if name.endswith(".part"):
                os.unlink(os.path.join(folder, name))


class SandboxManager:
    def __init__(
        self,
        *,
        user_name: str,
        runtime_settings: ContainerRuntimeSettings,
        command_settings: WorkspaceCommandSettings,
        project_manager: "ProjectManager",
        library_root: Path,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.user_name = user_name
        self.runtime_settings = runtime_settings
        self.command_settings = command_settings
        self.project_manager = project_manager
        self.library_root = library_root.resolve()
        self._clock = clock
        self._runtime: ContainerRuntime | None = None
        self._container_lock = asyncio.Lock()
        self._last_used: dict[str, float] = {}
        self._idle_task: asyncio.Task | None = None
        # One pull or build per image, shared by every caller and kept
        # running if the caller that started it is cancelled.
        self._image_builds: dict[str, asyncio.Task] = {}
        self.service_start_check_seconds = 1.0
        self._status = self._result(False, "not_checked", "Sandbox has not been checked")

    def status(self) -> dict:
        return dict(self._status)

    def _result(self, available: bool, stage: str, message: str) -> dict:
        runtime = self._runtime
        return {
            "available": available,
            "stage": stage,
            "message": message,
            "runtime": "docker" if runtime else None,
            "rootless": runtime.rootless if runtime else None,
        }

    async def start(self) -> None:
        await self.check()
        if self._runtime is not None:
            try:
                async with self._container_lock:
                    # Nothing in a container outlives the server: commands,
                    # services and helpers all start fresh. Sandbox homes are
                    # host folders and are kept.
                    await self._remove_containers({"knoggin.owner": self.user_name})
            except Exception as exc:
                if self._status["available"]:
                    self._status = self._result(False, "container_failed", str(exc))
        if self._status["available"]:
            # After the leftover install containers are gone, so nothing is
            # still writing into a sandbox home.
            try:
                await asyncio.to_thread(_recover_sandbox_homes, self.library_root)
            except Exception:
                logger.exception("Sandbox home recovery failed")
        if self._status["available"] and self._idle_task is None:
            self._idle_task = asyncio.create_task(self._idle_loop())

    async def check(self) -> dict:
        try:
            return await self._check()
        except Exception as exc:
            self._status = self._result(False, "container_failed", str(exc))
            return self.status()

    async def _check(self) -> dict:
        if not self.command_settings.enabled:
            self._status = self._result(False, "disabled", "Workspace commands are disabled")
            return self.status()

        if not hasattr(os, "getuid"):
            # Discovery only knows Unix sockets.
            self._status = self._result(
                False,
                "unsupported_platform",
                "The sandbox is not supported on native Windows; run the server in Docker or WSL",
            )
            return self.status()

        if self._runtime is None:
            socket = self.runtime_settings.socket
            try:
                self._runtime = await discover(socket or None)
            except Exception as exc:
                self._status = self._result(False, "runtime_unreachable", str(exc))
                return self.status()
            if self._runtime is None:
                candidates = [Path(socket)] if socket else [Path("/var/run/docker.sock")]
                runtime_dir = os.environ.get("XDG_RUNTIME_DIR")
                if not socket and runtime_dir:
                    candidates.append(Path(runtime_dir) / "docker.sock")
                stage = "runtime_unreachable" if any(path.exists() for path in candidates) else "no_runtime"
                self._status = self._result(False, stage, "No reachable container runtime")
                return self.status()

        runtime = self._runtime
        if not runtime.rootless:
            self._status = self._result(False, "rootful_runtime", ROOTFUL_DOCKER_MESSAGE)
            self._runtime = None
            await runtime.close()
            return self.status()
        image = self.command_settings.default_image
        try:
            if not await runtime.image_exists(image):
                await asyncio.wait_for(
                    runtime.pull(image), timeout=self.command_settings.check_timeout_seconds
                )
        except asyncio.TimeoutError:
            self._status = self._result(False, "image_unavailable", "Image pull timed out")
            return self.status()
        except ContainerRuntimeError as exc:
            self._status = self._result(False, "image_unavailable", str(exc))
            return self.status()

        self.library_root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix="knoggin-sandbox-check-", dir=self.library_root
        ) as temp_dir:
            marker = uuid4().hex
            name = f"knoggin-check-{marker}"
            host_temp_dir = self._host_library_root() / Path(temp_dir).name
            config = {
                "Image": image,
                "Cmd": ["sh", "-c", f"printf {marker} > /check/probe"],
                "HostConfig": {
                    "NetworkMode": "none",
                    "Binds": [f"{host_temp_dir}:/check:rw"],
                    "CapDrop": ["ALL"],
                    "SecurityOpt": ["no-new-privileges"],
                    "Privileged": False,
                },
                "Labels": {
                    "knoggin.owner": self.user_name,
                    "knoggin.project": name,
                },
                "User": CONTAINER_USER,
            }
            container_id = None
            try:
                container_id = await runtime.create_container(name, config)
                await runtime.start(container_id)
                result = await asyncio.wait_for(
                    runtime.wait(container_id),
                    timeout=self.command_settings.check_timeout_seconds,
                )
                if result.get("StatusCode") != 0 or (Path(temp_dir) / "probe").read_text() != marker:
                    self._status = self._result(False, "mount_failed", "Sandbox mount write failed")
                else:
                    self._status = self._result(True, "ok", "Sandbox check passed")
            except asyncio.TimeoutError:
                self._status = self._result(False, "container_failed", "Sandbox check timed out")
            except OSError:
                self._status = self._result(False, "mount_failed", "Sandbox did not write to the mount")
            except ContainerRuntimeError as exc:
                self._status = self._result(False, "container_failed", str(exc))
            finally:
                if container_id is not None:
                    try:
                        await runtime.remove(container_id, force=True)
                    except ContainerRuntimeError as exc:
                        self._status = self._result(False, "container_failed", f"Check cleanup failed: {exc}")
        return self.status()

    async def shutdown(self) -> None:
        if self._idle_task is not None:
            self._idle_task.cancel()
            try:
                await self._idle_task
            except asyncio.CancelledError:
                pass
            self._idle_task = None
        if self._runtime is not None:
            async with self._container_lock:
                try:
                    await self._remove_containers({"knoggin.owner": self.user_name})
                except Exception:
                    logger.exception("Could not remove the sandbox containers")
                await self._runtime.close()
                self._runtime = None

    async def _idle_loop(self) -> None:
        while True:
            await asyncio.sleep(60)
            try:
                await self._stop_idle()
            except Exception:
                # A transient runtime failure should not end later idle checks.
                logger.exception("Sandbox idle stop failed")

    async def _stop_idle(self) -> None:
        async with self._container_lock:
            idle_seconds = self.command_settings.idle_minutes * 60
            for project_id, last_used in list(self._last_used.items()):
                if self._clock() - last_used < idle_seconds:
                    continue
                await self._remove_containers(self._project_labels(project_id), _SERVICE_ROLES)
                self._last_used.pop(project_id, None)

    def _project_labels(self, project_id: str) -> dict[str, str]:
        return {"knoggin.owner": self.user_name, "knoggin.project": project_id}

    async def _remove_containers(
        self, labels: dict[str, str], roles: frozenset[str] | None = None,
    ) -> None:
        """Remove the containers with these labels (and one of these roles).
        A service is asked to stop first, so a database can shut down cleanly."""
        for container in await self._runtime.list_containers(labels):
            found = container.get("Labels") or {}
            if any(found.get(key) != value for key, value in labels.items()):
                continue  # never trust the runtime's filter alone
            role = found.get("knoggin.role")
            if roles is not None and role not in roles:
                continue
            if role == "service" and container.get("State") == "running":
                try:
                    await self._runtime.stop(container["Id"], timeout=10)
                except ContainerRuntimeError:
                    pass  # removed by force below
            await self._runtime.remove(container["Id"], force=True)

    @staticmethod
    def _safe_id(project_id: str) -> str:
        if not project_id or project_id in {".", ".."} or any(
            char in project_id for char in "/\\\x00"
        ):
            raise ValueError("project_id must be one path component")
        return re.sub(r"[^A-Za-z0-9_.-]", "-", project_id)

    def _container_name(self, project_id: str) -> str:
        return f"knoggin-{self._safe_id(project_id)}"

    async def _owned_container(self, name: str, project_id: str) -> dict | None:
        try:
            existing = await self._runtime.inspect(name)
        except ContainerRuntimeError as exc:
            if exc.status_code == 404:
                return None
            raise
        labels = existing.get("Config", {}).get("Labels") or {}
        if labels.get("knoggin.owner") != self.user_name or labels.get("knoggin.project") != project_id:
            raise RuntimeError(f"Container name already belongs to another owner: {name}")
        return existing

    async def reset(self, project_id: str) -> None:
        """Remove every container of the project, services included."""
        if self._runtime is None:
            return
        async with self._container_lock:
            await self._remove_containers(self._project_labels(project_id))
            self._last_used.pop(project_id, None)

    async def remove_project(self, project_id: str) -> None:
        if self._runtime is None:
            return
        async with self._container_lock:
            await self._remove_containers(self._project_labels(project_id))
            volume_name = f"knoggin-home-{self._safe_id(project_id)}"
            volume = await self._runtime.inspect_volume(volume_name)
            if volume is not None:
                labels = volume.get("Labels") or {}
                if labels.get("knoggin.owner") != self.user_name or labels.get("knoggin.project") != project_id:
                    raise RuntimeError(f"Volume already belongs to another owner: {volume_name}")
                await self._runtime.remove_volume(volume_name)
            self._last_used.pop(project_id, None)

    async def _ensure_holder_locked(self, project_id: str) -> str:
        """The project's network holder: a tiny offline container whose
        loopback-only network its services and commands join, so commands
        reach services on localhost. It runs only while services may."""
        name = self._container_name(project_id)
        labels = {**self._project_labels(project_id), "knoggin.role": "holder"}
        config = {
            "Image": self.command_settings.default_image,
            "Cmd": ["sleep", "infinity"],
            "Labels": labels,
            "HostConfig": {
                "Init": True,
                "NetworkMode": "none",
                "CapDrop": ["ALL"],
                "SecurityOpt": ["no-new-privileges"],
                "Privileged": False,
                "ReadonlyRootfs": True,
                "Memory": 64 * 1024 * 1024,
                "PidsLimit": 16,
            },
        }
        self._run_as_host_user(config)
        config_hash = hashlib.sha256(
            json.dumps(config, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        config["Labels"]["knoggin.config"] = config_hash

        runtime = self._runtime
        existing = await self._owned_container(name, project_id)
        if existing is not None:
            stored = existing.get("Config", {}).get("Labels") or {}
            if stored.get("knoggin.config") == config_hash:
                if not existing.get("State", {}).get("Running", False):
                    await runtime.start(existing["Id"])
                return existing["Id"]
            # An older holder (or the old single project container). Services
            # on its network could not be reached from the new one.
            await self._remove_containers(self._project_labels(project_id), frozenset({"service"}))
            await runtime.remove(existing["Id"], force=True)
        container_id = await runtime.create_container(name, config)
        await runtime.start(container_id)
        return container_id

    async def _service_network(self, project_id: str) -> str:
        """Join the holder's network while it runs, so a command can reach
        the project's services; otherwise no network at all."""
        holder = await self._owned_container(self._container_name(project_id), project_id)
        if (
            holder is not None
            and (holder.get("Config", {}).get("Labels") or {}).get("knoggin.role") == "holder"
            and holder.get("State", {}).get("Running", False)
        ):
            return f"container:{holder['Id']}"
        return "none"

    def _run_as_host_user(self, config: dict) -> None:
        config["User"] = CONTAINER_USER

    async def _workspace_config(
        self, project_id: str, project: dict, role: str, *,
        visible_paths: list[str] | None, labels: dict[str, str] | None = None,
    ) -> dict:
        """A command or service container: the project's image and the
        workspaces this chat may see, on the services' network."""
        base = self._project_labels(project_id)
        await self._prepare_project_storage(project_id, base)
        config = self._project_config(
            project_id, project["workspaces"], {**base, "knoggin.role": role, **(labels or {})},
            image=await self._project_image(project), visible_paths=visible_paths,
        )
        config["HostConfig"]["NetworkMode"] = await self._service_network(project_id)
        return config

    async def run_command(
        self, project_id: str, workspace: str, command: str, *,
        cwd: str = ".", timeout_seconds: int = 300,
        on_event: Callable[[str, dict], None] | None = None,
        visible_paths: list[str] | None = None,
    ) -> dict:
        """Run one bounded command while holding the container lifecycle lock.

        ``visible_paths`` (project-relative) limits what the container mounts
        to those files and folders, for a restrictive document focus; None
        mounts every workspace."""
        if not isinstance(timeout_seconds, int) or isinstance(timeout_seconds, bool) or not 1 <= timeout_seconds <= 900:
            raise ValueError("timeout_seconds must be between 1 and 900")
        relative_cwd = _checked_command(workspace, command, cwd)
        return await self._run_in_workspace(
            project_id, workspace, ["sh", "-c", command], relative_cwd=relative_cwd,
            timeout_seconds=timeout_seconds, on_event=on_event,
            visible_paths=_checked_visible_paths(visible_paths, workspace),
        )

    async def run_approved(
        self, project_id: str, argv: list[str], *, timeout_seconds: int = 300,
        on_event: Callable[[str, dict], None] | None = None,
        env: dict[str, str] | None = None,
    ) -> dict:
        """Run one user-approved network command template in a temporary
        container that has network but sees only the sandbox home."""
        if not isinstance(argv, list) or not argv or not all(isinstance(part, str) for part in argv):
            raise ValueError("argv must be a non-empty list of strings")
        if not isinstance(timeout_seconds, int) or isinstance(timeout_seconds, bool) or not 1 <= timeout_seconds <= 900:
            raise ValueError("timeout_seconds must be between 1 and 900")
        return await self._run_networked(
            project_id, argv, timeout_seconds=timeout_seconds, on_event=on_event, env=env,
        )

    async def connection_env(
        self, project_id: str, service: str, *, required: bool,
    ) -> dict[str, str]:
        """The saved login a network command may use, as environment values.

        {} when the project does not allow the service or no login is saved,
        unless the command cannot work without one: then ValueError says what
        to set up.
        """
        project = await self.project_manager.get_project(project_id)
        allowed = project is not None and service in (project.get("connections") or [])
        values = credential_store.values(service) if allowed else {}
        if required and not values:
            label = credential_store.SERVICES[service].label
            raise ValueError(
                f"This command needs a {label} login. Save one in your profile and "
                f"allow {label} in this project's settings."
                if not allowed else
                f"This command needs a {label} login. Save one in your profile."
            )
        return values

    async def _run_in_workspace(
        self, project_id: str, workspace: str, argv: list[str], *, relative_cwd: Path,
        timeout_seconds: int, on_event: Callable[[str, dict], None] | None,
        visible_paths: list[str] | None = None,
    ) -> dict:
        """Run in a fresh container that is removed afterwards, so nothing a
        command leaves behind outlives it."""
        if not isinstance(workspace, str) or not workspace or workspace.startswith(".") or any(
            char in workspace for char in "/\\\x00"
        ):
            raise ValueError("workspace must name one configured workspace")
        if not self._status["available"] or self._runtime is None:
            raise RuntimeError(f"Sandbox unavailable: {self._status['message']}")
        await self._warm_project_image(project_id, on_event)

        async with self._container_lock:
            project = await self._active_project(project_id)
            if workspace not in project["workspaces"]:
                raise ValueError(f"Workspace not found: {workspace}")
            config = await self._workspace_config(
                project_id, project, "command", visible_paths=visible_paths,
            )
            project_root = self.library_root / project_id
            writable = _writable_mounts(project["workspaces"], visible_paths)
            host_run_before = _host_run_entries(project_root, writable)
            container_cwd = self._container_cwd(project_id, workspace, relative_cwd)
            runtime = self._runtime
            container_id = await runtime.create_container(
                f"knoggin-cmd-{self._safe_id(project_id)}-{uuid4().hex[:12]}", config,
            )
            try:
                await runtime.start(container_id)
                result = await self._exec_locked(
                    container_id,
                    argv,
                    workdir=container_cwd,
                    timeout_seconds=timeout_seconds,
                    on_event=on_event,
                )
            finally:
                try:
                    await runtime.remove(container_id, force=True)
                finally:
                    await self._clear_temporary_storage(project_id)
            # A mount cannot cover a folder that did not exist when the
            # container started, so one made by this command is moved out.
            set_aside = _set_aside_new_host_run_entries(project_root, writable, host_run_before)
            self._last_used[project_id] = self._clock()
            if set_aside:
                result = {
                    **result,
                    "set_aside": set_aside,
                    "stderr": (result.get("stderr") or "") + (
                        "\n[Knoggin] Moved out of the workspace: "
                        + ", ".join(set_aside)
                        + ". Agents cannot create these, since what they hold runs "
                        "on the user's machine. The user can create them."
                    ),
                }
            return {
                **result,
                "workspace": workspace,
                "cwd": container_cwd,
                "read_only": bool(project["workspaces"][workspace]["read_only"]),
            }

    async def _active_project(self, project_id: str) -> dict:
        project = await self.project_manager.get_project(project_id)
        if project is None or project.get("status") == "deleted":
            raise ValueError(f"Project not found: {project_id}")
        return project

    def _container_cwd(self, project_id: str, workspace: str, relative_cwd: Path) -> str:
        workspace_root = (self.library_root / project_id / workspace).resolve()
        real_cwd = (workspace_root / relative_cwd).resolve()
        if not real_cwd.is_relative_to(workspace_root) or not real_cwd.is_dir():
            raise ValueError("cwd must be an existing directory inside the workspace")
        container_cwd = f"/workspaces/{workspace}"
        if real_cwd != workspace_root:
            container_cwd += "/" + real_cwd.relative_to(workspace_root).as_posix()
        return container_cwd

    async def _exec_locked(
        self, container_id: str, command: list[str], *, workdir: str,
        timeout_seconds: int, on_event: Callable[[str, dict], None] | None,
        env: dict[str, str] | None = None,
    ) -> dict:
        """Run one exec while the caller owns the container lifecycle lock."""
        runtime = self._runtime
        min_free_mb = self.command_settings.min_free_disk_mb
        min_free_bytes = min_free_mb * 1024**2
        if shutil.disk_usage(self.library_root).free < min_free_bytes:
            raise RuntimeError(
                f"Sandbox command refused: less than {min_free_mb} MiB of host disk space remains"
            )
        exec_id = await runtime.exec_create(
            container_id,
            ["timeout", "--kill-after=5", str(timeout_seconds), *command],
            workdir,
            env,
        )
        output = {"stdout": bytearray(), "stderr": bytearray()}
        output_limit = 16 * 1024
        truncated = False
        disk_low = False

        async def watch_disk():
            nonlocal disk_low
            while True:
                await asyncio.sleep(self.command_settings.disk_check_interval_seconds)
                if shutil.disk_usage(self.library_root).free < min_free_bytes:
                    disk_low = True
                    await runtime.stop(container_id, timeout=1)
                    return

        async def status_notice():
            await asyncio.sleep(min(30, max(1, timeout_seconds // 2)))
            if on_event is not None:
                on_event("command_status", {"message": "Command is still running", "timeout_seconds": timeout_seconds})

        started = self._clock()
        notice_task = asyncio.create_task(status_notice())
        disk_task = asyncio.create_task(watch_disk())
        try:
            async for stream, payload in runtime.exec_stream(exec_id):
                remaining = max(0, output_limit - len(output[stream]))
                kept = payload[:remaining]
                output[stream].extend(kept)
                if len(kept) != len(payload):
                    truncated = True
                if kept and on_event is not None:
                    on_event("command_output", {"stream": stream, "text": kept.decode("utf-8", errors="replace")})
            result = await runtime.exec_inspect(exec_id)
            if disk_low:
                raise RuntimeError(
                    f"Sandbox command stopped: less than {min_free_mb} MiB of host disk space remains"
                )
            if result.get("Running") or result.get("ExitCode") is None:
                raise ContainerRuntimeError("Exec stream ended before the command exited")
            exit_code = result["ExitCode"]
            # `timeout` exits 124 when the limit hits, or 137 after --kill-after.
            # A SIGKILL (137) before the limit is not a timeout: in this
            # memory-capped container it is almost always the OOM killer.
            elapsed = self._clock() - started
            timed_out = exit_code == 124 or (exit_code == 137 and elapsed >= timeout_seconds)
            killed = exit_code == 137 and not timed_out
            payload = {
                "stdout": output["stdout"].decode("utf-8", errors="replace"),
                "stderr": output["stderr"].decode("utf-8", errors="replace"),
                "exit_code": exit_code,
                "timed_out": timed_out,
                "killed": killed,
                "output_truncated": truncated,
            }
            if killed:
                payload["kill_reason"] = (
                    "Command was killed before its time limit, most likely for exceeding "
                    f"the sandbox memory limit of {self.command_settings.memory_mb} MiB. "
                    "Use less memory instead of a longer timeout."
                )
            return payload
        finally:
            notice_task.cancel()
            disk_task.cancel()
            await asyncio.gather(notice_task, disk_task, return_exceptions=True)
            # The shell may have detached children even when it exits normally.
            # Stop the container after every exec so no work survives a call.
            await runtime.stop(container_id, timeout=1)

    async def list_workspaces(self, project_id: str) -> list[dict]:
        project = await self.project_manager.get_project(project_id)
        if project is None or project.get("status") == "deleted":
            raise ValueError(f"Project not found: {project_id}")
        return [
            {"name": name, "read_only": bool(settings["read_only"])}
            for name, settings in sorted(project["workspaces"].items())
        ]

    async def start_service(
        self, project_id: str, workspace: str, name: str, command: str, *,
        cwd: str = ".", visible_paths: list[str] | None = None,
    ) -> dict:
        """Start a long-running process (a database, a dev server) in its own
        container. It keeps running between commands, which reach it on
        localhost, and has no network beyond that."""
        services.check_service_name(name)
        relative_cwd = _checked_command(workspace, command, cwd)
        visible = _checked_visible_paths(visible_paths, workspace)
        if not self._status["available"] or self._runtime is None:
            raise RuntimeError(f"Sandbox unavailable: {self._status['message']}")
        await self._warm_project_image(project_id, None)

        async with self._container_lock:
            project = await self._active_project(project_id)
            if workspace not in project["workspaces"]:
                raise ValueError(f"Workspace not found: {workspace}")
            known = {
                (container.get("Labels") or {}).get("knoggin.service"): container
                for container in await self._service_containers(project_id)
            }
            current = known.get(name)
            if current is not None and current.get("State") == "running":
                raise ValueError(f"Service '{name}' is already running; stop it first")
            if current is None and len(known) >= services.MAX_SERVICES:
                raise ValueError(
                    f"A project can keep at most {services.MAX_SERVICES} services; "
                    "stop one first"
                )
            runtime = self._runtime
            if current is not None:
                await runtime.remove(current["Id"], force=True)  # it had exited
            holder_id = await self._ensure_holder_locked(project_id)
            memory_mb = self.command_settings.service_memory_mb
            config = await self._workspace_config(
                project_id, project, "service", visible_paths=visible,
                labels={
                    "knoggin.service": name,
                    "knoggin.workspace": workspace,
                    "knoggin.command": command[:2_000],
                    "knoggin.memory_mb": str(memory_mb),
                },
            )
            container_cwd = self._container_cwd(project_id, workspace, relative_cwd)
            config["Labels"]["knoggin.cwd"] = container_cwd
            config["Cmd"] = ["sh", "-c", command]
            config["WorkingDir"] = container_cwd
            config["HostConfig"]["NetworkMode"] = f"container:{holder_id}"
            config["HostConfig"]["Memory"] = memory_mb * 1024 * 1024
            container_id = await runtime.create_container(
                f"knoggin-svc-{self._safe_id(project_id)}-{name}", config,
            )
            try:
                await runtime.start(container_id)
            except BaseException:
                await runtime.remove(container_id, force=True)
                raise
            self._last_used[project_id] = self._clock()

        # Give it a moment, so a command that fails at once says so now.
        await asyncio.sleep(self.service_start_check_seconds)
        found = [
            service for service in await self.list_services(project_id)
            if service["name"] == name
        ]
        return found[0] if found else {"name": name, "status": "stopped"}

    async def list_services(self, project_id: str) -> list[dict]:
        """The project's services, each with its status and the end of its
        output. An exited one stays listed until it is stopped. This does not
        wait for a running command."""
        if self._runtime is None:
            return []
        containers = await self._service_containers(project_id)
        return [
            await self._describe_service(container)
            for container in sorted(
                containers, key=lambda item: (item.get("Labels") or {}).get("knoggin.service", ""),
            )
        ]

    async def stop_service(self, project_id: str, name: str) -> dict:
        """Stop one service (or clear an exited one). This does not wait for
        a running command."""
        services.check_service_name(name)
        found = [
            container for container in (
                await self._service_containers(project_id) if self._runtime is not None else []
            )
            if (container.get("Labels") or {}).get("knoggin.service") == name
        ]
        if not found:
            raise ValueError(f"No service named '{name}'")
        report = await self._describe_service(found[0])
        await self._remove_containers(
            {**self._project_labels(project_id), "knoggin.service": name}, frozenset({"service"}),
        )
        return {**report, "status": "stopped", "stopped": True}

    async def stop_services(self, project_id: str) -> None:
        """Stop every service of a project, e.g. when its last chat closes."""
        if self._runtime is None:
            return
        await self._remove_containers(self._project_labels(project_id), _SERVICE_ROLES)

    async def _service_containers(self, project_id: str) -> list[dict]:
        labels = {**self._project_labels(project_id), "knoggin.role": "service"}
        return [
            container for container in await self._runtime.list_containers(labels)
            if all((container.get("Labels") or {}).get(key) == value for key, value in labels.items())
        ]

    async def _has_running_services(self, project_id: str) -> bool:
        if self._runtime is None:
            return False
        return any(
            container.get("State") == "running"
            for container in await self._service_containers(project_id)
        )

    async def _describe_service(self, container: dict) -> dict:
        labels = container.get("Labels") or {}
        running = container.get("State") == "running"
        try:
            output = await self._runtime.logs(container["Id"], max_bytes=services.LOG_TAIL_BYTES)
        except ContainerRuntimeError:
            output = ""  # e.g. removed meanwhile
        report = {
            "name": labels.get("knoggin.service"),
            "status": "running" if running else "exited",
            "workspace": labels.get("knoggin.workspace"),
            "cwd": labels.get("knoggin.cwd"),
            "command": labels.get("knoggin.command"),
            "memory_mb": int(labels.get("knoggin.memory_mb") or 0),
            "started_at": datetime.fromtimestamp(
                container.get("Created") or 0, timezone.utc,
            ).isoformat(),
            "output": output,
        }
        if not running:
            try:
                report["exit_code"] = (await self._runtime.inspect(container["Id"]))["State"]["ExitCode"]
            except (ContainerRuntimeError, KeyError):
                pass
        return report

    async def _run_networked(
        self, project_id: str, argv: list[str], *, timeout_seconds: int,
        on_event: Callable[[str, dict], None] | None,
        env: dict[str, str] | None = None,
    ) -> dict:
        """Run in a temporary container with network that mounts only the
        sandbox home and temp folders, never a workspace."""
        if not self._status["available"] or self._runtime is None:
            raise RuntimeError(f"Sandbox unavailable: {self._status['message']}")
        await self._warm_project_image(project_id, on_event)

        async with self._container_lock:
            project = await self.project_manager.get_project(project_id)
            if project is None or project.get("status") == "deleted":
                raise ValueError(f"Project not found: {project_id}")
            labels = {
                "knoggin.owner": self.user_name,
                "knoggin.project": project_id,
                "knoggin.role": "install",
            }
            await self._prepare_project_storage(
                project_id, {"knoggin.owner": self.user_name, "knoggin.project": project_id}
            )
            config = self._project_config(
                project_id, project["workspaces"], labels,
                image=await self._project_image(project),
            )
            # Offline commands write the home without approval, so this
            # container must not run or read anything from it: its /tmp, HOME
            # and working folder are an empty folder no other container sees,
            # nothing from the home is on PYTHONPATH, and git ignores user and
            # system config. The templates start Python isolated (-I).
            await self._reset_network_temporary(project_id)
            config["HostConfig"]["Binds"] = [
                bind for bind in config["HostConfig"]["Binds"]
                if ":/home/sandbox:" in bind
            ] + [
                f"{self._host_library_root() / project_id / '.sandbox' / NETWORK_TMP}:/tmp:rw",
            ]
            config["HostConfig"].pop("NetworkMode")  # runtime default, only for this helper
            config["Env"] = [
                "HOME=/tmp/home",
                "PYTHONNOUSERSITE=1",
                "GIT_CONFIG_NOSYSTEM=1",
                "GIT_CONFIG_GLOBAL=/dev/null",
                "GIT_CEILING_DIRECTORIES=/",
                "npm_config_userconfig=/dev/null",
            ]
            config["WorkingDir"] = "/tmp"
            runtime = self._runtime
            container_id = await runtime.create_container(f"knoggin-install-{uuid4().hex}", config)
            try:
                await runtime.start(container_id)
                return await self._exec_locked(
                    container_id, argv, workdir="/tmp",
                    timeout_seconds=timeout_seconds, on_event=on_event, env=env,
                )
            finally:
                try:
                    await runtime.remove(container_id, force=True)
                finally:
                    await self._reset_network_temporary(project_id, recreate=False)

    async def _warm_project_image(
        self, project_id: str, on_event: Callable[[str, dict], None] | None,
    ) -> None:
        """Pull or build the project's image before taking the container
        lock, which every project's commands share; a build takes minutes."""
        project = await self.project_manager.get_project(project_id)
        if project is None or project.get("status") == "deleted":
            return  # the locked path reports it
        await self._project_image(project, on_event=on_event)

    async def _project_image(
        self, project: dict, *, on_event: Callable[[str, dict], None] | None = None,
    ) -> str:
        """The image of the project's sandbox profile, pulled or built first."""
        profile = project.get("sandbox_profile") or self.command_settings.default_profile
        ref, dockerfile = profile_image(profile, self.command_settings.default_image)
        runtime = self._runtime
        if await runtime.image_exists(ref):
            return ref
        task = self._image_builds.get(ref)
        if task is None or task.done():
            if on_event is not None:
                on_event("command_status", {
                    "message": f"Preparing the {profile} sandbox image. The first "
                               "time can take a few minutes.",
                })
            work = runtime.pull(ref) if dockerfile is None else runtime.build_image(ref, dockerfile)
            task = asyncio.create_task(asyncio.wait_for(
                work, timeout=self.command_settings.build_timeout_seconds,
            ))
            self._image_builds[ref] = task
            task.add_done_callback(lambda _done, ref=ref: self._image_builds.pop(ref, None))
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            raise  # the pull or build keeps going for the next command
        except Exception as exc:
            raise RuntimeError(f"Could not prepare the {profile} sandbox image: {exc}") from exc
        return ref

    def _project_config(
        self, project_id: str, workspaces: dict, labels: dict[str, str], *, image: str,
        visible_paths: list[str] | None = None,
    ) -> dict:
        project_root = self.library_root / project_id
        if project_root.is_symlink():
            raise ValueError("Project root must not be a symlink")
        binds = []
        host_root = self._host_library_root()
        for name, settings in sorted(workspaces.items()):
            if not name or name.startswith(".") or len(name) > 100 or any(
                char in name for char in "/\\\x00"
            ):
                raise ValueError(f"Invalid workspace name: {name}")
            source = project_root / name
            if source.is_symlink():
                raise ValueError(f"Workspace must not be a symlink: {name}")
            source.mkdir(parents=True, exist_ok=True)
            mode = "ro" if settings["read_only"] else "rw"
            if visible_paths is None:
                binds.append(f"{host_root / project_id / name}:/workspaces/{name}:{mode}")
                if mode == "rw":
                    binds.extend(_host_run_binds(project_root, host_root, project_id, name))
                continue
            # A restrictive focus: mount only the focused paths of this
            # workspace, keeping its mode, so commands cannot read the rest.
            for path in visible_paths:
                if path.split("/", 1)[0] != name:
                    continue
                _require_plain_path(project_root, path)
                path_mode = "ro" if host_run_part(path) is not None else mode
                binds.append(f"{host_root / project_id / path}:/workspaces/{path}:{path_mode}")
                if path_mode == "rw":
                    binds.extend(_host_run_binds(project_root, host_root, project_id, path))

        binds.extend([
            f"{host_root / project_id / '.sandbox' / 'home'}:/home/sandbox:rw",
            f"{host_root / project_id / '.sandbox' / 'tmp'}:/tmp:rw",
        ])
        commands = self.command_settings
        host_config = {
            "Binds": binds,
            "Init": True,
            "NetworkMode": "none",
            "CapDrop": ["ALL"],
            "SecurityOpt": ["no-new-privileges"],
            "Privileged": False,
            "Memory": commands.memory_mb * 1024 * 1024,
            "NanoCpus": int(commands.cpus * 1_000_000_000),
            "PidsLimit": commands.pids,
            "ReadonlyRootfs": True,
        }
        config = {
            "Image": image,
            "Cmd": ["sleep", "infinity"],
            "WorkingDir": "/workspaces",
            "Env": ["HOME=/home/sandbox", "PYTHONPATH=/home/sandbox/python"],
            "HostConfig": host_config,
            "Labels": dict(labels),
        }
        self._run_as_host_user(config)
        return config

    def _host_library_root(self) -> Path:
        host_root = (
            Path(self.runtime_settings.host_library_root).expanduser()
            if self.runtime_settings.host_library_root
            else self.library_root
        )
        if not host_root.is_absolute():
            raise ValueError("host_library_root must be absolute")
        return host_root

    async def _clear_temporary_storage(self, project_id: str) -> None:
        if await self._has_running_services(project_id):
            return  # a service may keep files in /tmp

        def clear() -> None:
            temporary = self.library_root / project_id / ".sandbox" / "tmp"
            if temporary.is_symlink():
                raise ValueError("Sandbox temporary storage must not be a symlink")
            shutil.rmtree(temporary)
            temporary.mkdir()

        task = asyncio.create_task(asyncio.to_thread(clear))
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            await task
            raise

    async def _reset_network_temporary(self, project_id: str, *, recreate: bool = True) -> None:
        """Empty the network command's private /tmp, and make its HOME."""

        def reset() -> None:
            temporary = self.library_root / project_id / ".sandbox" / NETWORK_TMP
            if temporary.is_symlink():
                raise ValueError("Sandbox temporary storage must not be a symlink")
            shutil.rmtree(temporary, ignore_errors=True)
            if recreate:
                (temporary / "home").mkdir(parents=True, exist_ok=True)

        task = asyncio.create_task(asyncio.to_thread(reset))
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            await task
            raise

    async def _prepare_project_storage(self, project_id: str, labels: dict[str, str]) -> None:
        project_root = self.library_root / project_id
        sandbox_root = project_root / ".sandbox"
        home = sandbox_root / "home"
        temporary = sandbox_root / "tmp"
        for path in (project_root, sandbox_root, home, temporary):
            if path.is_symlink():
                raise ValueError(f"Sandbox storage must not be a symlink: {path}")
            path.mkdir(parents=True, exist_ok=True)

        volume = f"knoggin-home-{self._safe_id(project_id)}"
        runtime = self._runtime
        existing = await runtime.inspect_volume(volume)
        if existing is None:
            return
        if any((existing.get("Labels") or {}).get(key) != value for key, value in labels.items()):
            raise RuntimeError(f"Volume already belongs to another owner: {volume}")
        old_container = await self._owned_container(self._container_name(project_id), project_id)
        if old_container is not None and any(
            bind.startswith(f"{volume}:/home/sandbox:")
            for bind in (old_container.get("HostConfig", {}).get("Binds") or [])
        ):
            if old_container.get("State", {}).get("Running", False):
                await runtime.stop(old_container["Id"])
            await runtime.remove(old_container["Id"])
        migrated_marker = sandbox_root / "home-volume-migrated"
        if migrated_marker.exists():
            await runtime.remove_volume(volume)
            return
        if any(home.iterdir()):
            raise RuntimeError("Cannot migrate the old sandbox home into a non-empty home directory")

        staging = sandbox_root / f"home-migrating-{uuid4().hex}"
        staging.mkdir()
        host_home = self._host_library_root() / project_id / ".sandbox" / staging.name
        config = {
            "Image": self.command_settings.default_image,
            "Cmd": ["cp", "-a", "/old/.", "/new/"],
            "WorkingDir": "/",
            "HostConfig": {
                "Binds": [f"{volume}:/old:ro", f"{host_home}:/new:rw"],
                "NetworkMode": "none",
                "ReadonlyRootfs": True,
                "CapDrop": ["ALL"],
                "SecurityOpt": ["no-new-privileges"],
                "Privileged": False,
            },
            "Labels": {**labels, "knoggin.migrate": "true"},
            "User": CONTAINER_USER,
        }
        try:
            helper_id = await runtime.create_container(f"knoggin-migrate-{uuid4().hex}", config)
            try:
                await runtime.start(helper_id)
                result = await runtime.wait(helper_id)
                if result.get("StatusCode") != 0:
                    raise RuntimeError("Sandbox home migration failed; old volume was kept")
            finally:
                await runtime.remove(helper_id, force=True)
            home.rmdir()
            staging.rename(home)
            migrated_marker.touch()
        except BaseException:
            if staging.exists():
                shutil.rmtree(staging)
            raise
        await runtime.remove_volume(volume)
