"""Agent commands in configured project workspaces."""

import hashlib

from common import credential_store
from common.exceptions import ToolExecutionError
from core.agent.tool_events import ask_user, emit_tool_event, finish_or_hand_off
from core.sandbox.approved_commands import get_approved_command

# Shares of the background report (capped at 4,000 characters in total).
_REPORT_STDOUT_CHARS = 2_000
_REPORT_STDERR_CHARS = 1_200


def _tail(text: str, limit: int) -> str:
    text = (text or "").strip()
    return text if len(text) <= limit else "..." + text[-limit:]


def describe_command_result(result: dict) -> str:
    """The text a background command reports to its chat: how it ended and
    the end of its output, which is where results and errors usually are."""

    lines = [f"Exit code: {result.get('exit_code')}"]
    if result.get("timed_out"):
        lines.append("The command hit its time limit.")
    if result.get("killed"):
        lines.append(result.get("kill_reason") or "The command was killed.")
    if result.get("output_truncated"):
        lines.append("Output was longer than the sandbox keeps; only its start was captured.")
    stdout = _tail(result.get("stdout", ""), _REPORT_STDOUT_CHARS)
    stderr = _tail(result.get("stderr", ""), _REPORT_STDERR_CHARS)
    if stdout:
        lines.append(f"stdout (end):\n{stdout}")
    if stderr:
        lines.append(f"stderr (end):\n{stderr}")
    return "\n".join(lines)


def _with_output_source(
    result: dict, *, command: str, network: bool, workspace: str | None = None,
    cwd: str | None = None,
) -> dict:
    """Record a finished command's output as a source the answer can cite.

    The excerpt is the same bounded summary a background command reports: the
    exit code and the end of each stream. The hash covers the whole captured
    output. Output is a point-in-time capture with nothing to re-read later.
    """

    if "exit_code" not in result:
        return result
    output = f"{result.get('stdout') or ''}\0{result.get('stderr') or ''}"
    metadata = {
        "command": " ".join(command.split())[:500] or "command",
        "network": network,
        "exit_code": result.get("exit_code"),
    }
    if workspace is not None:
        metadata["workspace"] = workspace
        metadata["cwd"] = cwd or "."
    return {
        **result,
        "source_context": {
            "source_kind": "command_output",
            "content_hash": hashlib.sha256(output.encode("utf-8")).hexdigest(),
            "locator": {"kind": "command_output"},
            "excerpt": describe_command_result(result),
            "metadata": metadata,
        },
    }


class WorkspaceCommandTools:
    sandbox = None

    async def list_command_workspaces(self) -> dict:
        if self.sandbox is None:
            raise ToolExecutionError("list_command_workspaces", "Workspace commands are unavailable")
        return {"workspaces": await self.sandbox.list_workspaces(self.project_id)}

    async def run_workspace_command(
        self, workspace: str, command: str, cwd: str = ".", timeout_seconds: int = 300,
    ) -> dict:
        if self.sandbox is None:
            raise ToolExecutionError("run_workspace_command", "Workspace commands are unavailable")
        # If the run stops because nobody is watching, the command keeps
        # going in the background and reports to the chat when it ends.
        result = await finish_or_hand_off(
            self.sandbox.run_command(
                self.project_id, workspace, command, cwd=cwd,
                timeout_seconds=timeout_seconds, on_event=emit_tool_event,
                visible_paths=self._focus_visible_paths(),
            ),
            tool="run_workspace_command",
            label=" ".join(command.split())[:80],
            describe=describe_command_result,
        )
        return _with_output_source(
            result, command=command, network=False, workspace=workspace, cwd=cwd,
        )

    async def start_service(
        self, name: str, workspace: str, command: str, cwd: str = ".",
    ) -> dict:
        if self.sandbox is None:
            raise ToolExecutionError("start_service", "Workspace commands are unavailable")
        return await self.sandbox.start_service(
            self.project_id, workspace, name, command, cwd=cwd,
            visible_paths=self._focus_visible_paths(),
        )

    async def list_services(self) -> dict:
        if self.sandbox is None:
            raise ToolExecutionError("list_services", "Workspace commands are unavailable")
        return {"services": await self.sandbox.list_services(self.project_id)}

    async def stop_service(self, name: str) -> dict:
        if self.sandbox is None:
            raise ToolExecutionError("stop_service", "Workspace commands are unavailable")
        return await self.sandbox.stop_service(self.project_id, name)

    def _focus_visible_paths(self) -> list[str] | None:
        """Under a restrictive document focus, the only path a command may
        see; None (every workspace) otherwise."""
        is_restrictive = getattr(self, "_focus_is_restrictive", None)
        if is_restrictive is None or not is_restrictive():
            return None
        focus = self.document_focus
        path = (
            focus.get("relative_path") if focus.get("target_type") == "document"
            else focus.get("path_prefix")
        )
        return [str(path or "").strip("/")]

    async def run_approved_command(
        self, name: str, args: dict | None = None, timeout_seconds: int = 300,
    ) -> dict:
        """Run one network command template after the user approves the exact
        filled-in command. It runs where no workspace is visible."""

        if self.sandbox is None:
            raise ToolExecutionError("run_approved_command", "Workspace commands are unavailable")
        template = get_approved_command(name)
        # Validate before asking, so the question names exactly what will run.
        argv, checked = template.build(args)
        if not isinstance(timeout_seconds, int) or isinstance(timeout_seconds, bool) or not 1 <= timeout_seconds <= 900:
            raise ValueError("timeout_seconds must be between 1 and 900")
        env = {}
        if template.connection is not None:
            env = await self.sandbox.connection_env(
                self.project_id, template.connection,
                required=template.connection_required,
            )
        using = (
            f", using your {credential_store.SERVICES[template.connection].label} login"
            if env else ""
        )
        choice = await ask_user(
            f"Allow the agent to run `{template.describe(checked)}` in a temporary "
            f"container WITH network access that cannot read your workspaces{using}?",
            ("approve", "deny"), timeout_seconds=120, default="deny",
        )
        if choice != "approve":
            return {"command": name, "approved": False}
        # From here the run may hold network content: files it writes count
        # as derived from the web, as after read_web_page.
        run = getattr(self, "agent_run", None)
        if run is not None:
            run.ran_network_command = True
        # Only the command moves to the background; the approval needs the run.
        result = await finish_or_hand_off(
            self.sandbox.run_approved(
                self.project_id, argv, timeout_seconds=timeout_seconds,
                on_event=emit_tool_event, env=env,
            ),
            tool="run_approved_command",
            label=template.describe(checked)[:80],
            describe=describe_command_result,
        )
        result = {**result, "command": name, "approved": True}
        if template.needs and result.get("exit_code") == 127:
            result["note"] = (
                f"{template.needs} is not installed in this project's sandbox image. "
                "The full, cpp and go sandbox profiles include it; the user can set "
                "the project's sandbox_profile."
            )
        return _with_output_source(
            result, command=template.describe(checked), network=True,
        )
