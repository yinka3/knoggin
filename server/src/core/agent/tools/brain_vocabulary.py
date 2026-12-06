"""Apply the agent's learned vocabulary to searches over the user's material.

When a query uses a term the Brain has learned means something else here
("the DB" usually means Postgres), the search also looks for that meaning.
A meaning learned in the current project is preferred; one learned in
another project is used only when it is strong, since the same words can
mean different things in two projects.
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Sequence

from loguru import logger

from core.agent.brain_store import BrainStore

_MAX_EXPANSIONS = 2
# A meaning learned only in other projects must be this strong to apply.
_OTHER_PROJECT_STRENGTH = 0.6


def _mentions(query: str, term: str) -> bool:
    return re.search(rf"(?<!\w){re.escape(term)}(?!\w)", query, re.IGNORECASE) is not None


def choose_expansions(
    vocabulary: Sequence[Dict[str, Any]], query: str, project_id: str | None
) -> List[Dict[str, Any]]:
    """The learned meanings to add to this query, at most two."""

    by_term: Dict[str, List[Dict[str, Any]]] = {}
    for item in vocabulary:
        if _mentions(query, item["user_term"]) and not _mentions(query, item["canonical_term"]):
            by_term.setdefault(item["user_term"], []).append(item)
    chosen = []
    for items in by_term.values():
        here = [item for item in items if project_id in item["learned_in"]]
        elsewhere = [
            item for item in items
            if project_id not in item["learned_in"]
            and item["strength"] >= _OTHER_PROJECT_STRENGTH
        ]
        candidates = here or elsewhere
        if candidates:
            chosen.append(max(candidates, key=lambda item: item["strength"]))
    return sorted(chosen, key=lambda item: -item["strength"])[:_MAX_EXPANSIONS]


class BrainVocabularyTools:
    """Mixed into the agent's tools; needs postgres, user_name, agent_id, agent_run."""

    async def _vocabulary_expansions(self, tool_name: str, query: str) -> List[Dict[str, Any]]:
        run = getattr(self, "agent_run", None)
        if run is None or not isinstance(query, str) or not query.strip():
            return []
        if run.brain_vocabulary is None:
            run.brain_vocabulary = await self._load_vocabulary()
        chosen = choose_expansions(
            run.brain_vocabulary, query, getattr(self, "project_id", None)
        )
        for item in chosen:
            run.pending_vocabulary.append((tool_name, query, item["item_key"]))
        return chosen

    async def _load_vocabulary(self) -> tuple:
        postgres = getattr(self, "postgres", None)
        agent_id = getattr(self, "agent_id", None)
        user_name = getattr(self, "user_name", None)
        if postgres is None or not agent_id or agent_id == "AGENT_IDENTITY" or not user_name:
            return ()
        try:
            return tuple(
                await BrainStore(
                    postgres, user_name=user_name, agent_id=agent_id
                ).active_vocabulary()
            )
        except Exception:
            # Vocabulary only widens a search; searching without it is correct.
            logger.exception("Could not load the agent's learned vocabulary")
            return ()

    async def _expanded_query(self, tool_name: str, query: str) -> str:
        """The query with learned meanings appended, for keyword and vector search."""
        expansions = await self._vocabulary_expansions(tool_name, query)
        if not expansions:
            return query
        return " ".join([query, *(item["canonical_term"] for item in expansions)])

    async def _reworded_queries(self, tool_name: str, query: str) -> List[str]:
        """Rewordings with each learned term replaced by its meaning."""
        rewordings = []
        for item in await self._vocabulary_expansions(tool_name, query):
            pattern = re.compile(
                rf"(?<!\w){re.escape(item['user_term'])}(?!\w)", re.IGNORECASE
            )
            rewordings.append(pattern.sub(item["canonical_term"], query))
        return rewordings
