"""Bounded agent tools for the current project's native file tree."""

from __future__ import annotations

from typing import Dict, List, Optional

from common.exceptions import ToolExecutionError
from common.host_run_paths import host_run_part
from core.knowledge.db.readers.project_reader import ProjectReader
from core.knowledge.documents.constants import SENSITIVE_FILE_PATTERNS
from core.knowledge.documents.scanning import matches_pattern, normalize_relative_path
from core.project.project_files import (
    CONTEXT_FILE_PATH,
    PROJECT_FILE_PATH,
    is_controlled_context_file,
    parse_workspaces,
)

PROJECT_FILE_TOOL_MAX_PATH_LENGTH = 512
PROJECT_FILE_TOOL_MAX_CONTENT_CHARACTERS = 20_000
PROJECT_FILE_TOOL_MAX_LIST_LIMIT = 100
PROJECT_FILE_TOOL_MAX_READ_CHARACTERS = 12_000
PROJECT_FILE_TOOL_MAX_READ_LINES = 200


def _normalize_tool_path(path: str) -> str:
    if not isinstance(path, str) or len(path) > PROJECT_FILE_TOOL_MAX_PATH_LENGTH:
        raise ValueError(
            "path must be a string no longer than "
            f"{PROJECT_FILE_TOOL_MAX_PATH_LENGTH} characters"
        )
    normalized = normalize_relative_path(path, path)
    if matches_pattern(normalized.lower(), SENSITIVE_FILE_PATTERNS):
        # Keys and credentials stay out of the index for the same reason: once
        # read, an injected instruction could carry them out in a search query.
        raise PermissionError(
            "This file may hold keys or credentials, so agents cannot open it. "
            "The user can open it themselves."
        )
    return normalized


def _editable_path(path: str) -> str:
    normalized = _normalize_tool_path(path)
    if normalized.casefold() == PROJECT_FILE_PATH.casefold():
        raise PermissionError(
            "PROJECT.md is user-owned and cannot be changed through ordinary "
            "project-file tools"
        )
    if is_controlled_context_file(normalized):
        raise PermissionError(
            f"{CONTEXT_FILE_PATH} is managed through the controlled Context importer"
        )
    if (part := host_run_part(normalized)) is not None:
        # Hooks, editor tasks and the like run on the user's machine, outside
        # the sandbox, so a write there could run code the user never saw.
        raise PermissionError(
            f"Agents cannot change {part}: what it holds can run on the user's "
            "machine. The user can change it themselves."
        )
    return normalized


def _file_source_context(
    document: Dict, *, excerpt: str, content_hash: str, start_line: int, end_line: int
) -> Optional[Dict]:
    """A document source for a passage read from disk, or None if unusable.

    The file is identified by its catalogued document; the hash is the version
    that was read, so the reader can tell when the file changes afterwards.
    """

    if not excerpt.strip() or not document.get("document_id") or not document.get("project_id"):
        return None
    relative_path = str(document.get("relative_path") or "")
    return {
        "source_kind": "text_document",
        "document_id": str(document["document_id"]),
        "source_project_id": document["project_id"],
        "content_hash": content_hash,
        "locator": {"kind": "text_lines", "start_line": start_line, "end_line": end_line},
        "excerpt": excerpt,
        "metadata": {
            "document_name": document.get("original_name")
            or relative_path.rsplit("/", 1)[-1]
            or "file",
            "relative_path": relative_path,
            "extension": str(document.get("extension") or ""),
        },
    }


class ProjectFileTools:
    """Agent-facing local-file operations scoped by the injected DocumentService."""

    document_service = None

    async def _focus_scope(self, path_prefix: Optional[str]) -> Optional[str]:
        """Keep a list or grep inside a restrictive document focus: no prefix
        means the focus itself, and any other prefix must lie inside it."""

        is_restrictive = getattr(self, "_focus_is_restrictive", None)
        if is_restrictive is None or not is_restrictive():
            return path_prefix
        if path_prefix is None:
            focus = self.document_focus
            return (
                focus.get("relative_path")
                if focus.get("target_type") == "document"
                else focus.get("path_prefix")
            )
        await self._require_focus_document(document_id=None, relative_path=path_prefix)
        return path_prefix

    @staticmethod
    def _files_unavailable(tool_name: str) -> None:
        raise ToolExecutionError(
            tool_name,
            "No project document service with local-file access is available",
        )

    async def list_project_files(
        self,
        path_prefix: Optional[str] = None,
        limit: int = PROJECT_FILE_TOOL_MAX_LIST_LIMIT,
    ) -> List[Dict]:
        if self.document_service is None:
            self._files_unavailable("list_project_files")
        if path_prefix is not None:
            if not isinstance(path_prefix, str) or len(path_prefix) > PROJECT_FILE_TOOL_MAX_PATH_LENGTH:
                raise ValueError("path_prefix must be a bounded string")
            path_prefix = (
                None
                if path_prefix.strip() in {"", "."}
                else normalize_relative_path(path_prefix, path_prefix)
            )
        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or not 1 <= limit <= PROJECT_FILE_TOOL_MAX_LIST_LIMIT
        ):
            raise ValueError(
                f"limit must be between 1 and {PROJECT_FILE_TOOL_MAX_LIST_LIMIT}"
            )
        return await self.document_service.list_project_files(
            path_prefix=await self._focus_scope(path_prefix),
            limit=limit,
        )

    async def read_project_file(
        self,
        path: str,
        start_line: int = 1,
        end_line: Optional[int] = None,
        max_characters: int = PROJECT_FILE_TOOL_MAX_READ_CHARACTERS,
    ) -> Dict:
        if self.document_service is None:
            self._files_unavailable("read_project_file")
        normalized_path = _normalize_tool_path(path)
        if is_controlled_context_file(normalized_path):
            raise PermissionError(
                f"{CONTEXT_FILE_PATH} is managed through the controlled Context importer"
            )
        unindexed = False
        if normalized_path.casefold() != PROJECT_FILE_PATH.casefold():
            # PROJECT.md is the brief every run already sees; anything else
            # must sit inside a restrictive focus.
            if getattr(self, "_focus_is_restrictive", lambda: False)():
                await self._require_focus_document(
                    document_id=None, relative_path=normalized_path
                )
            try:
                document = await self.document_service.get_document_info(
                    relative_path=normalized_path,
                )
            except FileNotFoundError:
                document = None
            except ValueError as exc:
                raise ToolExecutionError(
                    "read_project_file",
                    "This path has ambiguous managed-document identity; use "
                    "read_project_document with a document_id instead.",
                ) from exc
            active_project_id = getattr(self.document_service, "project_id", None)
            registered = document is not None and (
                active_project_id is None
                or document.get("project_id") == active_project_id
            )
            # A document waiting to be reindexed has no passage to cite yet,
            # and read_project_document refuses it; the file itself is current.
            unindexed = registered and document.get("status") in {
                "queued", "indexing", "failed", "skipped",
            }
            if registered and not unindexed:
                raise ToolExecutionError(
                    "read_project_file",
                    "This path is a registered evidence document. Use "
                    "read_project_document so the passage keeps source provenance.",
                )
        if not isinstance(start_line, int) or isinstance(start_line, bool) or start_line < 1:
            raise ValueError("start_line must be a positive integer")
        if end_line is not None and (
            not isinstance(end_line, int)
            or isinstance(end_line, bool)
            or end_line < start_line
            or end_line - start_line + 1 > PROJECT_FILE_TOOL_MAX_READ_LINES
        ):
            raise ValueError(
                "end_line must be at or after start_line and within the "
                f"{PROJECT_FILE_TOOL_MAX_READ_LINES}-line bound"
            )
        if (
            not isinstance(max_characters, int)
            or isinstance(max_characters, bool)
            or not 1 <= max_characters <= PROJECT_FILE_TOOL_MAX_READ_CHARACTERS
        ):
            raise ValueError(
                "max_characters must be between 1 and "
                f"{PROJECT_FILE_TOOL_MAX_READ_CHARACTERS}"
            )
        result = await self.document_service.read_project_file(
            normalized_path,
            start_line=start_line,
            end_line=end_line,
            max_characters=max_characters,
        )
        if unindexed:
            result = {
                **result,
                "indexed": False,
                "note": (
                    "Read from disk: code in a workspace is not indexed."
                    if document.get("status") == "skipped" else
                    "Read from disk: this document changed and is waiting to be "
                    "reindexed."
                ),
            }
            # The file is catalogued, so the passage read from disk can be cited.
            content = result.get("content") or ""
            content_hash = result.get("content_hash")
            source_context = content_hash and _file_source_context(
                document,
                excerpt=content,
                content_hash=content_hash,
                start_line=result["start_line"],
                end_line=result["start_line"] + content.rstrip("\n").count("\n"),
            )
            if source_context:
                result["source_context"] = source_context
        return result

    async def _writable_path(self, path: str) -> str:
        """An editable path outside every read-only workspace."""
        normalized = _editable_path(path)
        workspace = normalized.partition("/")[0] if "/" in normalized else None
        postgres = getattr(self, "postgres", None)
        if workspace is not None and postgres is not None:
            stored = await ProjectReader(postgres).workspaces(
                user_name=self.user_name, project_id=self.project_id
            )
            settings = parse_workspaces(stored if stored is not None else {}).get(workspace)
            if settings is not None and settings.read_only:
                raise PermissionError(
                    f"The {workspace} workspace is read-only for agents. The user can "
                    "change that in the workspace settings."
                )
        return normalized

    def _run_read_web(self) -> bool:
        """Whether this run has read web content, which a write may quote."""
        run = getattr(self, "agent_run", None)
        return bool(run is not None and run.read_web)

    async def grep_project_files(
        self,
        text: str,
        path_prefix: Optional[str] = None,
        case_sensitive: bool = False,
        max_results: int = 30,
    ) -> Dict:
        if self.document_service is None:
            self._files_unavailable("grep_project_files")
        if path_prefix is not None and path_prefix.strip() in {"", "."}:
            path_prefix = None
        if path_prefix is not None:
            path_prefix = normalize_relative_path(path_prefix, path_prefix)
        result = await self.document_service.grep_project_files(
            text, path_prefix=await self._focus_scope(path_prefix),
            case_sensitive=case_sensitive,
            max_matches=max_results,
        )
        return await self._with_match_sources(result)

    async def _with_match_sources(self, result: Dict) -> Dict:
        """Cite each match in a catalogued file; other files get no source.

        Files the catalog leaves out (ignored, generated, or oversized) are
        still searched, but a match in them is not recorded as a source.
        """

        matches = [dict(match) for match in result.get("matches", [])]
        lookup = getattr(self.document_service, "project_documents_for_paths", None)
        documents = (
            await lookup(list(dict.fromkeys(match["path"] for match in matches)))
            if matches and lookup is not None else {}
        )
        for match in matches:
            content_hash = match.pop("content_hash", None)
            document = documents.get(match["path"])
            if document is None or not content_hash:
                continue
            source_context = _file_source_context(
                document,
                excerpt=match["text"],
                content_hash=content_hash,
                start_line=match["line"],
                end_line=match["line"],
            )
            if source_context is not None:
                match["source_context"] = source_context
        return {**result, "matches": matches}

    async def create_project_file(self, path: str, content: str) -> Dict:
        if self.document_service is None:
            self._files_unavailable("create_project_file")
        return await self.document_service.create_project_file(
            await self._writable_path(path),
            _validate_content(content),
            derived_from_web=self._run_read_web(),
        )

    async def update_project_file(
        self,
        path: str,
        content: str,
        expected_content_hash: str,
    ) -> Dict:
        if self.document_service is None:
            self._files_unavailable("update_project_file")
        return await self.document_service.update_project_file(
            await self._writable_path(path),
            _validate_content(content),
            expected_content_hash=_validate_content_hash(expected_content_hash),
            derived_from_web=self._run_read_web(),
        )

    async def append_project_file(
        self,
        path: str,
        content: str,
        expected_content_hash: str,
    ) -> Dict:
        if self.document_service is None:
            self._files_unavailable("append_project_file")
        return await self.document_service.append_project_file(
            await self._writable_path(path),
            _validate_content(content),
            expected_content_hash=_validate_content_hash(expected_content_hash),
            derived_from_web=self._run_read_web(),
        )

    async def move_project_file(
        self,
        source_path: str,
        destination_path: str,
        expected_content_hash: str,
    ) -> Dict:
        if self.document_service is None:
            self._files_unavailable("move_project_file")
        return await self.document_service.move_project_file(
            await self._writable_path(source_path),
            await self._writable_path(destination_path),
            expected_content_hash=_validate_content_hash(expected_content_hash),
        )

    async def delete_project_file(self, path: str, expected_content_hash: str) -> Dict:
        if self.document_service is None:
            self._files_unavailable("delete_project_file")
        return await self.document_service.delete_project_file(
            await self._writable_path(path),
            expected_content_hash=_validate_content_hash(expected_content_hash),
        )

    async def create_project_folder(self, path: str) -> Dict:
        if self.document_service is None:
            self._files_unavailable("create_project_folder")
        return await self.document_service.create_project_folder(await self._writable_path(path))


def _validate_content(content: str) -> str:
    if (
        not isinstance(content, str)
        or not content
        or len(content) > PROJECT_FILE_TOOL_MAX_CONTENT_CHARACTERS
    ):
        raise ValueError(
            "content must be non-empty and no longer than "
            f"{PROJECT_FILE_TOOL_MAX_CONTENT_CHARACTERS} characters"
        )
    return content


def _validate_content_hash(content_hash: str) -> str:
    if (
        not isinstance(content_hash, str)
        or len(content_hash) != 64
        or any(character not in "0123456789abcdefABCDEF" for character in content_hash)
    ):
        raise ValueError("expected_content_hash must be a SHA-256 hexadecimal hash")
    return content_hash
