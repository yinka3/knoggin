"""Saved web links of DocumentService: the bookmarks a project keeps, and promoting one into a project source."""
import uuid
from datetime import datetime
from typing import (
    Any,
    Dict,
    List,
)

from common.schema.document import (
    SavedWebLink,
)
from common.utils.time_utils import get_now_iso


class _UnsetSavedWebLinkField:
    """Distinguish an omitted bookmark update field from an explicit null."""


_UNSET_SAVED_WEB_LINK_FIELD = _UnsetSavedWebLinkField()


class SavedWebLinks:
    """Saved web links of DocumentService: the bookmarks a project keeps, and promoting one into a project source."""

    async def save_web_link(
        self,
        *,
        url: str,
        title: str | None = None,
        summary: str | None = None,
        source_ref_id: str | None = None,
    ) -> Dict:
        """Save one intentional project bookmark without indexing its content."""
        saved_at = get_now_iso()
        candidate = SavedWebLink(
            link_id=str(uuid.uuid4()),
            project_id=self.project_id,
            url=url,
            title=title,
            summary=summary,
            created_at=saved_at,
            updated_at=saved_at,
        )
        row = await self._writer.insert_saved_web_link(
            link_id=candidate.link_id,
            url=candidate.url,
            title=candidate.title,
            summary=candidate.summary,
            created_at=saved_at,
            source_ref_id=source_ref_id,
        )
        return self._public_saved_web_link(row)

    async def promote_source(
        self,
        source: Dict[str, Any] | Any,
        *,
        title: str | None = None,
        summary: str | None = None,
    ) -> Dict:
        """Explicitly promote an assistant-observed web source to a bookmark.

        Source provenance remains message-owned unless this method is called.
        Promotion stores only the URL bookmark; it never treats a transient
        search/read excerpt as durable document content.
        """
        from common.schema.source.references import SourceReferenceCandidate
        from common.web_url import normalize_public_web_url

        candidate = (
            source
            if isinstance(source, SourceReferenceCandidate)
            else SourceReferenceCandidate.model_validate(source)
        )
        if candidate.source_kind not in {
            "web_search_result",
            "news_search_result",
            "web_page",
            "web_pdf",
        }:
            raise ValueError("only assistant-observed web sources can be promoted")
        if not candidate.canonical_url:
            raise ValueError("assistant source is missing a canonical URL")
        safe_url = normalize_public_web_url(candidate.canonical_url)
        if title is None:
            candidate_title = candidate.metadata.get("title")
            title = candidate_title if isinstance(candidate_title, str) else None
        return await self.save_web_link(
            url=safe_url,
            title=title,
            summary=summary,
            # A persisted reference says which answer found the link.
            source_ref_id=getattr(candidate, "source_ref_id", None),
        )

    async def list_saved_web_links(
        self, *, limit: int = 50, before: tuple[datetime, uuid.UUID] | None = None
    ) -> List[Dict]:
        """List this project's durable bookmarks, newest update first."""
        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or not 1 <= limit <= 1000
        ):
            raise ValueError("limit must be between 1 and 1000")
        rows = await self._reader.list_saved_web_links(limit=limit, before=before)
        return [self._public_saved_web_link(row) for row in rows]

    async def update_saved_web_link(
        self,
        *,
        link_id: str,
        title: str | None | _UnsetSavedWebLinkField = _UNSET_SAVED_WEB_LINK_FIELD,
        summary: str | None | _UnsetSavedWebLinkField = _UNSET_SAVED_WEB_LINK_FIELD,
    ) -> Dict:
        """Update supplied bookmark presentation fields without replacing others."""
        if (
            title is _UNSET_SAVED_WEB_LINK_FIELD
            and summary is _UNSET_SAVED_WEB_LINK_FIELD
        ):
            raise ValueError("provide title or summary to update a saved web link")
        normalized_link_id = self._require_saved_web_link_id(link_id)
        existing = await self._reader.fetch_saved_web_link(link_id=normalized_link_id)
        if existing is None:
            raise FileNotFoundError("Saved web link not found")
        updated_at = get_now_iso()
        candidate_data = {**existing, "updated_at": updated_at}
        if title is not _UNSET_SAVED_WEB_LINK_FIELD:
            candidate_data["title"] = title
        if summary is not _UNSET_SAVED_WEB_LINK_FIELD:
            candidate_data["summary"] = summary
        candidate = SavedWebLink(
            **candidate_data,
        )
        row = await self._writer.update_saved_web_link(
            link_id=normalized_link_id,
            title=candidate.title,
            summary=candidate.summary,
            update_title=title is not _UNSET_SAVED_WEB_LINK_FIELD,
            update_summary=summary is not _UNSET_SAVED_WEB_LINK_FIELD,
            updated_at=updated_at,
        )
        if row is None:
            raise FileNotFoundError("Saved web link not found")
        return self._public_saved_web_link(row)

    async def delete_saved_web_link(self, *, link_id: str) -> Dict:
        """Delete a bookmark without changing prior source references."""
        normalized_link_id = self._require_saved_web_link_id(link_id)
        if not await self._writer.delete_saved_web_link(link_id=normalized_link_id):
            raise FileNotFoundError("Saved web link not found")
        return {"link_id": normalized_link_id, "deleted": True}

    @staticmethod
    def _require_saved_web_link_id(link_id: str) -> str:
        if not isinstance(link_id, str) or not (normalized := link_id.strip()):
            raise ValueError("link_id must not be empty")
        return normalized

    @staticmethod
    def _public_saved_web_link(row: Dict) -> Dict:
        """Normalize one database bookmark into the public service shape."""
        return SavedWebLink.model_validate(row).model_dump(mode="json")
