"""One project's sources as a portable zip, for export and import.

A bundle holds what the user made: the chats with their times, the project's
files, Context user notes, saved links, the domain and project settings.
Derived memory (Episodes, Context history, the graph) is left out; importing
feeds the chats through the normal chat import, so the new install builds its
memory again. Forgotten and replaced messages never enter a bundle.
"""

from __future__ import annotations

import fnmatch
import json
import zipfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Any, BinaryIO, Iterator

from pydantic import ValidationError

from common.schema.primitives import ImportedAssistantTurn, ImportedExchange
from common.scoping import require_scope_value
from core.knowledge.documents.scanning import normalize_relative_path
from core.project.project_files import is_controlled_context_file

FORMAT = "knoggin-project"
VERSION = 1
MANIFEST = "manifest.json"
FILES_PREFIX = "files/"
# The chats and settings beside the files; a larger manifest is refused
# before it is decompressed.
MAX_MANIFEST_BYTES = 256 * 1024 * 1024
# Atomic-write scratch the project filesystem may leave behind; it matches
# the pattern document file operations sweep.
_SCRATCH_PATTERN = ".knoggin-*.tmp"


class BundleError(ValueError):
    """A bundle that is not a readable Knoggin project export."""


@dataclass(frozen=True, slots=True)
class BundleFile:
    path: str
    size: int


@dataclass(slots=True)
class ProjectBundle:
    """The JSON part of a bundle; files are read from the zip one at a time."""

    project: dict[str, Any]
    sessions: list[dict[str, Any]] = field(default_factory=list)
    context_notes: list[dict[str, str]] = field(default_factory=list)
    links: list[dict[str, Any]] = field(default_factory=list)
    files: list[BundleFile] = field(default_factory=list)

    def counts(self) -> dict[str, int]:
        return {
            "sessions": len(self.sessions),
            "turns": sum(len(session["turns"]) for session in self.sessions),
            "context_notes": len(self.context_notes),
            "links": len(self.links),
            "files": len(self.files),
        }


def _time(timestamp_ms) -> str | None:
    if timestamp_ms is None:
        return None
    return datetime.fromtimestamp(int(timestamp_ms) / 1000, tz=timezone.utc).isoformat()


async def read_session_turns(pg, *, user_name: str, project_id: str) -> list[dict[str, Any]]:
    """Each open chat with its visible turns, in the shape chat import takes.

    A turn is a user message with the answer it got, or an answer with no
    user message (a background report). Messages that were forgotten,
    replaced by an edit, or still being answered are left out.
    """

    user_name = require_scope_value(user_name, "user_name", "read_session_turns")
    project_id = require_scope_value(project_id, "project_id", "read_session_turns")
    sessions = await pg.fetch_all(
        """SELECT session_id, model, enabled_tools, created_at
           FROM public.sessions
           WHERE user_name = %s AND project_id = %s AND status = 'open'
           ORDER BY created_at, session_id""",
        (user_name, project_id),
    )
    rows = await pg.fetch_all(
        """SELECT message.session_id, message.message_id, message.role,
                  message.content, message.timestamp_ms, message.user_msg_id,
                  message.exchange_state
           FROM public.messages AS message
           JOIN public.sessions AS session
             ON session.session_id = message.session_id
            AND session.user_name = message.user_name
           WHERE message.user_name = %s AND message.project_id = %s
             AND session.status = 'open'
             AND message.lifecycle_state = 'sealed'
             AND message.role IN ('user', 'assistant')
           ORDER BY message.session_id, message.message_id""",
        (user_name, project_id),
    )
    by_session: dict[str, list[dict]] = {}
    for row in rows:
        by_session.setdefault(row["session_id"], []).append(row)
    result = []
    for session in sessions:
        messages = by_session.get(session["session_id"], [])
        answers: dict[int, dict] = {}
        for row in messages:
            if row["role"] == "assistant" and row["user_msg_id"] is not None:
                answers[int(row["user_msg_id"])] = row  # one per exchange
        turns = []
        for row in messages:
            if row["role"] == "user":
                if row["exchange_state"] != "closed" or not str(row["content"]).strip():
                    continue
                turn = {
                    "user_content": row["content"],
                    "user_timestamp": _time(row["timestamp_ms"]),
                }
                answer = answers.get(int(row["message_id"]))
                if answer is not None and str(answer["content"]).strip():
                    turn["assistant_content"] = answer["content"]
                    turn["assistant_timestamp"] = _time(answer["timestamp_ms"])
                turns.append(turn)
            elif row["user_msg_id"] is None and str(row["content"]).strip():
                turns.append({
                    "assistant_content": row["content"],
                    "assistant_timestamp": _time(row["timestamp_ms"]),
                })
        tools = session["enabled_tools"]
        if isinstance(tools, str):
            tools = json.loads(tools)
        result.append({
            "model": session["model"],
            "enabled_tools": tools,
            "created_at": session["created_at"].isoformat(),
            "turns": turns,
        })
    return result


def exported_paths(filesystem, *, limit: int) -> Iterator[Any]:
    """The project's files that go in a bundle: all but the engine's own."""

    for path in filesystem.iter_paths(limit=limit + 1):
        name = PurePosixPath(path.relative_path).name
        if is_controlled_context_file(path.relative_path) or fnmatch.fnmatchcase(
            name, _SCRATCH_PATTERN
        ):
            continue
        yield path


def write_bundle(
    out: BinaryIO,
    bundle: ProjectBundle,
    filesystem,
    *,
    max_files: int,
    max_bytes: int,
) -> ProjectBundle:
    """Write the zip to ``out`` and return the bundle with its file list."""

    files: list[BundleFile] = []
    total = 0
    with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path in exported_paths(filesystem, limit=max_files):
            if len(files) >= max_files:
                raise BundleError(f"The project has more than {max_files} files")
            total += path.size_bytes
            if total > max_bytes:
                raise BundleError(f"The project's files exceed {max_bytes} bytes")
            content = filesystem.read_bytes(path.relative_path, max_bytes=max(1, path.size_bytes))
            archive.writestr(FILES_PREFIX + path.relative_path, content)
            files.append(BundleFile(path.relative_path, len(content)))
        bundle.files = files
        archive.writestr(MANIFEST, json.dumps({
            "format": FORMAT,
            "version": VERSION,
            "exported_at": datetime.now(timezone.utc).isoformat(),
            "counts": bundle.counts(),
            "project": bundle.project,
            "context_notes": bundle.context_notes,
            "links": bundle.links,
            "sessions": bundle.sessions,
            "files": [{"path": item.path, "size": item.size} for item in files],
        }, ensure_ascii=False, indent=1))
    return bundle


def open_bundle(archive: zipfile.ZipFile, *, max_files: int, max_bytes: int) -> ProjectBundle:
    """Read and check a bundle's manifest and file list before anything is made.

    Every file must be listed in the manifest with its size, sit under
    ``files/`` at a safe project path, and fit the limits, counted on the
    sizes the zip declares and checked again while reading.
    """

    try:
        if archive.getinfo(MANIFEST).file_size > MAX_MANIFEST_BYTES:
            raise BundleError("The export's manifest is too large")
        manifest = json.loads(archive.read(MANIFEST))
    except KeyError as exc:
        raise BundleError("The file is not a Knoggin project export") from exc
    except BundleError:
        raise
    except (ValueError, zipfile.BadZipFile) as exc:
        raise BundleError("The export's manifest cannot be read") from exc
    if not isinstance(manifest, dict) or manifest.get("format") != FORMAT:
        raise BundleError("The file is not a Knoggin project export")
    if manifest.get("version") != VERSION:
        raise BundleError(f"Export version {manifest.get('version')} is not supported")
    project = manifest.get("project")
    if not isinstance(project, dict) or not str(project.get("name") or "").strip():
        raise BundleError("The export names no project")
    members = {
        info.filename[len(FILES_PREFIX):]: info
        for info in archive.infolist()
        if info.filename.startswith(FILES_PREFIX) and not info.is_dir()
    }
    listed = manifest.get("files") or []
    if len(listed) > max_files or len(members) != len(listed):
        raise BundleError("The export's files do not match its manifest")
    files, total = [], 0
    for item in listed:
        path = item.get("path") if isinstance(item, dict) else None
        info = members.get(path) if isinstance(path, str) else None
        try:
            safe = normalize_relative_path(path, path) == path
        except (TypeError, ValueError):
            safe = False
        if info is None or not safe or is_controlled_context_file(path):
            raise BundleError("The export holds a file at an unsafe path")
        total += info.file_size
        if total > max_bytes:
            raise BundleError(f"The export's files exceed {max_bytes} bytes")
        files.append(BundleFile(path, info.file_size))
    sessions = manifest.get("sessions") or []
    notes = manifest.get("context_notes") or []
    links = manifest.get("links") or []
    if not all(isinstance(value, list) for value in (sessions, notes, links)):
        raise BundleError("The export's manifest is malformed")
    return ProjectBundle(
        project=project,
        sessions=[_session(session) for session in sessions],
        context_notes=[_note(note) for note in notes],
        links=[_link(link) for link in links],
        files=files,
    )


def _session(session) -> dict[str, Any]:
    """One exported chat, its turns parsed as chat import takes them."""

    if not isinstance(session, dict) or not isinstance(session.get("turns"), list):
        raise BundleError("The export holds a malformed chat")
    model, tools = session.get("model"), session.get("enabled_tools")
    if not (model is None or isinstance(model, str)) or not (
        tools is None
        or (isinstance(tools, list) and all(isinstance(tool, str) for tool in tools))
    ):
        raise BundleError("The export holds a malformed chat")
    turns: list[ImportedExchange | ImportedAssistantTurn] = []
    for turn in session["turns"]:
        if not isinstance(turn, dict):
            raise BundleError("The export holds a malformed chat turn")
        kind = ImportedExchange if "user_content" in turn else ImportedAssistantTurn
        try:
            turns.append(kind.model_validate(turn))
        except ValidationError as exc:
            raise BundleError("The export holds a malformed chat turn") from exc
    return {"model": model or None, "enabled_tools": tools, "turns": turns}


def _note(note) -> dict[str, str]:
    if not isinstance(note, dict) or not all(
        isinstance(note.get(key), str) and note[key].strip()
        for key in ("section_key", "markdown")
    ):
        raise BundleError("The export holds a malformed Context note")
    return {"section_key": note["section_key"], "markdown": note["markdown"]}


def _link(link) -> dict[str, Any]:
    if not isinstance(link, dict) or not isinstance(link.get("url"), str) or not all(
        link.get(key) is None or isinstance(link[key], str) for key in ("title", "summary")
    ):
        raise BundleError("The export holds a malformed saved link")
    return {"url": link["url"], "title": link.get("title"), "summary": link.get("summary")}


def read_file(archive: zipfile.ZipFile, item: BundleFile) -> bytes:
    """One bundled file, refused if it holds more than the zip declared."""

    with archive.open(FILES_PREFIX + item.path) as handle:
        content = handle.read(item.size + 1)
    if len(content) != item.size:
        raise BundleError("A file in the export does not match its declared size")
    return content
