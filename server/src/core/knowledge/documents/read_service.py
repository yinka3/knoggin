"""Read-only document access for runtimes that must not mutate documents."""

from __future__ import annotations

from typing import Any, Dict, List

from core.knowledge.documents.service import DocumentService


class DocumentReadService:
    """Narrow document-read boundary backed by the normal document service.

    The underlying service remains the single implementation of document
    visibility, extraction, and hybrid search.  This adapter deliberately
    exposes only read methods so AAC composition cannot accidentally receive a
    document writer/indexing API.
    """

    def __init__(self, service: DocumentService) -> None:
        self._service = service

    async def list_documents(self, **kwargs: Any) -> List[Dict]:
        return await self._service.list_documents(**kwargs)

    async def get_document_info(self, **kwargs: Any) -> Dict:
        return await self._service.get_document_info(**kwargs)

    async def read_document(self, **kwargs: Any) -> Dict:
        return await self._service.read_document(**kwargs)

    async def list_saved_web_links(self, **kwargs: Any) -> List[Dict]:
        return await self._service.list_saved_web_links(**kwargs)

    async def search(self, query: str, **kwargs: Any) -> List[Dict]:
        return await self._service.search(query, **kwargs)

    async def list_documents_awaiting_index(self, **kwargs: Any) -> List[str]:
        return await self._service.list_documents_awaiting_index(**kwargs)

    async def list_project_files(self, **kwargs: Any) -> List[Dict]:
        return await self._service.list_project_files(**kwargs)

    async def grep_project_files(self, text: str, **kwargs: Any) -> Dict:
        return await self._service.grep_project_files(text, **kwargs)

    async def read_project_file(self, path: str, **kwargs: Any) -> Dict:
        return await self._service.read_project_file(path, **kwargs)

    async def project_documents_for_paths(self, paths: List[str]) -> Dict[str, Dict]:
        return await self._service.project_documents_for_paths(paths)

    async def excerpt_still_present(self, **kwargs: Any) -> bool | None:
        return await self._service.excerpt_still_present(**kwargs)
