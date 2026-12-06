"""Let the agent say which sources an earlier answer in this chat used."""

from __future__ import annotations

from typing import Dict

from common.exceptions import ToolExecutionError

_MAX_EXCERPT_CHARS = 300
_ABOUT_SOURCES = (
    "excerpt is what the answer read; it is the evidence. location_hint is where "
    "that passage was when the answer read it. The hint is not checked against "
    "the source as it is now, so use it only as a place to start looking and "
    "find the passage by its excerpt. A historical source changed or was "
    "deleted after the answer used it: re-check it before relying on it. For a "
    "changed document, passage_still_present says whether the excerpt is still "
    "in its current text. used_in_answer marks the sources the answer said it "
    "relied on; the others were consulted but not relied on."
)


class AnswerSourceTools:
    async def list_answer_sources(self, answers_back: int = 1) -> Dict:
        """The sources saved with an earlier answer: 1 is the latest one."""

        if not isinstance(answers_back, int) or isinstance(answers_back, bool) or answers_back < 1:
            raise ValueError("answers_back must be a positive integer")
        run = getattr(self, "agent_run", None)
        answers = [
            turn for turn in (run.history if run is not None else [])
            if turn.get("role") == "assistant" and turn.get("message_id")
        ]
        if answers_back > len(answers):
            raise ToolExecutionError(
                "list_answer_sources",
                f"This chat shows {len(answers)} earlier answer(s) in the current history.",
            )
        answer = answers[-answers_back]
        sources = await self.knowledge_store.get_message_source_refs(
            int(answer["message_id"]),
            user_name=self.user_name,
            project_id=self.project_id,
            session_id=self.session_id,
        )
        listed = []
        for source in sources:
            item = {
                "kind": source.source_kind,
                "status": source.source_status,
                "excerpt": source.excerpt[:_MAX_EXCERPT_CHARS],
                "location_hint": source.locator.model_dump(
                    mode="json", exclude_none=True
                ),
            }
            if source.cited:
                item["used_in_answer"] = True
            if source.canonical_url:
                item["url"] = source.canonical_url
            if source.document_id:
                item["document"] = await self._document_path(source.document_id)
                if source.source_status == "historical":
                    present = await self._excerpt_still_present(
                        source.document_id, source.excerpt
                    )
                    if present is not None:
                        item["passage_still_present"] = present
            listed.append(item)
        return {
            "answer": str(answer.get("content") or "")[:_MAX_EXCERPT_CHARS],
            "about_sources": _ABOUT_SOURCES,
            "sources": listed,
        }

    async def _excerpt_still_present(self, document_id: str, excerpt: str) -> bool | None:
        service = getattr(self, "document_service", None)
        if service is None:
            return None
        return await service.excerpt_still_present(
            document_id=document_id, excerpt=excerpt
        )

    async def _document_path(self, document_id: str) -> str:
        service = getattr(self, "document_service", None)
        if service is not None:
            try:
                return (await service.get_document_info(document_id=document_id))["relative_path"]
            except (FileNotFoundError, KeyError, ValueError):
                pass
        return f"document {document_id}"
