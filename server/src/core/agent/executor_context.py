"""Prompt context of AgentExecutor: building the bounded prompt and loading what it carries, from the project brief and documents to open loops and working memory."""
from __future__ import annotations

import asyncio
import json

from loguru import logger

from common.utils.time_utils import get_now
from core.agent.brain_store import BrainStore
from core.agent.formatters import (
    format_documents_context,
)
from core.agent.prompt_budget import (
    PromptBudgetExceeded,
    allocate_memory,
    token_count,
    trim_to_tokens,
)
from core.agent.prompt_context import (
    build_evidence_context,
    build_user_message,
    format_conversation_history,
)
from core.agent.system_prompt import (
    get_agent_prompt_parts,
)
from core.agent.working_memory import select_working_memory
from core.knowledge.context.render import render_context_model_input
from core.project.open_loops import OpenLoopStore
from core.project.salience import SalienceStore, cited_targets, focus_text


class PromptContext:
    """Prompt context of AgentExecutor: building the bounded prompt and loading what it carries, from the project brief and documents to open loops and working memory."""

    def _bounded_prompt(
        self, *, date, phase, gap_review, documents_context,
        document_focus_context, project_brief, project_context,
        runtime_instructions, tool_schemas, last_result,
    ) -> tuple[tuple[str, str], str]:
        """Fit every memory category around the actual fixed prompt for this step."""
        budget = self.ctx.memory_budget
        counter = getattr(self.llm, "count_tokens", None)
        counter = counter if callable(counter) else None
        parts = {
            "project_context": project_context,
            "run_notebook": (
                build_evidence_context(self.ctx, getattr(self, "_visibility_levels", None))
                if self.ctx.has_any() else ""
            ),
            "selected_notebook": (
                self.ctx.selected_notebook["context"] if self.ctx.selected_notebook else ""
            ),
            "conversation": format_conversation_history(self.ctx),
        }

        def system(context: str) -> tuple[str, str, str]:
            return get_agent_prompt_parts(
                user_name=self.ctx.user_name, current_time=date,
                persona=self.ctx.agent.persona, agent_name=self.ctx.agent.name,
                documents_context=documents_context,
                document_focus_context=document_focus_context,
                agent_brain=self.ctx.brain, project_brief=project_brief,
                open_loops=self._open_loops_text(),
                project_focus=self.ctx.project_focus,
                working_memory=self.ctx.working_memory,
                project_context=context, runtime_instructions=runtime_instructions,
                is_community=self.ctx.is_community,
                participants=self.ctx.current_participants, phase=phase,
                research_profile=self.ctx.research_profile, gap_review=gap_review,
            )

        def user(memory: dict[str, str]) -> str:
            return build_user_message(
                self.ctx, last_result,
                history_text=memory["conversation"],
                selected_notebook_text=memory["selected_notebook"],
                evidence_text=memory["run_notebook"],
            )

        empty = {key: "" for key in parts}
        tool_tokens = token_count(
            json.dumps(tool_schemas, sort_keys=True, default=str, separators=(",", ":")),
            counter,
        )
        # Covers provider message framing and small tool-envelope differences.
        framing_reserve = 64
        fixed_tokens = (
            token_count("".join(system("")), counter)
            + token_count(user(empty), counter)
            + tool_tokens + framing_reserve
        )
        memory = allocate_memory(parts, budget, budget.input_tokens - fixed_tokens, counter)
        for _ in range(16):
            system_prompt = system(memory["project_context"])
            user_message = user(memory)
            used = (
                token_count("".join(system_prompt), counter)
                + token_count(user_message, counter)
                + tool_tokens + framing_reserve
            )
            if used <= budget.input_tokens:
                stable, project, per_step = system_prompt
                # Providers such as Gemini cache the system message as one unit,
                # so per-step text (time, phase) leads the user message instead.
                return (stable, project), f"{per_step.strip()}\n\n{user_message}"
            overage = used - budget.input_tokens
            for key in reversed(budget.spare_priority):
                current = memory[key]
                if current:
                    allowance = max(0, token_count(current, counter) - overage - 1)
                    memory[key] = trim_to_tokens(
                        current, allowance, counter, tail=key == "conversation"
                    )
                    break
            else:
                break
        raise PromptBudgetExceeded("Prompt exceeds configured input budget")

    async def _ensure_project_briefing(self) -> tuple[str, str, str]:
        """Return run-cached persistent Project prompt material."""

        briefing = self.ctx.project_briefing
        if not briefing.needs_load:
            return briefing.brief, briefing.context, briefing.documents_context

        # return_exceptions so no sibling loader keeps running after one fails.
        outcomes = await asyncio.gather(
            self._load_project_brief(),
            self._load_project_context(),
            self._load_documents_context(),
            return_exceptions=True,
        )
        for outcome in outcomes:
            if isinstance(outcome, BaseException) and not isinstance(outcome, Exception):
                raise outcome
        failed = [item for item in outcomes if isinstance(item, Exception)]
        brief, context, documents_context = (
            "" if isinstance(item, Exception) else item for item in outcomes
        )
        if failed:
            # Left empty for this step only; the next step tries the load again.
            logger.warning(
                "AgentExecutor: Project briefing partly unavailable ({})",
                ", ".join(type(item).__name__ for item in failed),
            )
            return brief, context, documents_context
        self.ctx.record_project_briefing_loaded(
            brief=brief,
            context=context,
            documents_context=documents_context,
            content_token_count=self._count_project_briefing_tokens(
                brief,
                context,
                documents_context,
            ),
        )
        logger.info(
            "AgentExecutor: loaded Project briefing ({}, {} content tokens).",
            briefing.requested_reason,
            self.ctx.project_briefing.content_token_count,
        )
        return brief, context, documents_context

    def _count_project_briefing_tokens(self, *parts: str) -> int:
        """Measure the optional Project payload without requiring provider usage data."""

        counter = getattr(self.llm, "count_tokens", None)
        if not callable(counter):
            return 0
        try:
            count = counter("\n".join(part for part in parts if part))
        except Exception:
            return 0
        return count if isinstance(count, int) and count >= 0 else 0

    async def _load_project_brief(self) -> str:
        """Load the user-owned PROJECT.md brief without making a run block."""
        document_service = getattr(self.tools, "document_service", None)
        reader = getattr(document_service, "read_project_brief", None)
        if reader is None:
            return ""
        try:
            content = await reader()
        except FileNotFoundError:
            return ""
        if not isinstance(content, str):
            return ""
        return content

    async def _load_documents_context(self) -> str:
        """Load the indexed-document manifest only with persistent Project context."""

        if not getattr(self.tools, "document_service", None):
            return ""
        loader = getattr(self.tools, "get_document_manifest", None)
        if not callable(loader):
            return ""
        manifest = await loader()
        if not isinstance(manifest, list) or not manifest:
            return ""
        return format_documents_context(manifest)

    async def _load_project_context(self) -> str:
        """Render bounded current Context from canonical storage only."""

        knowledge_store = getattr(self.tools, "knowledge_store", None)
        domain = getattr(self.tools, "compiled_domain", None)
        if knowledge_store is None or domain is None:
            return ""
        try:
            revision = await knowledge_store.get_current_project_context_revision(
                user_name=self.ctx.user_name,
                project_id=self.ctx.project_id,
            )
            if revision is None:
                return ""
            snapshot = await knowledge_store.get_project_context_snapshot(
                revision.revision_id,
                user_name=self.ctx.user_name,
                project_id=self.ctx.project_id,
            )
            if snapshot is None or not snapshot.blocks:
                return ""
            supports_by_block = await knowledge_store.get_project_context_block_supports(
                [block.block_id for block in snapshot.blocks],
                user_name=self.ctx.user_name,
                project_id=self.ctx.project_id,
            )
            rendered = render_context_model_input(
                snapshot,
                domain,
                supports_by_block=supports_by_block,
            )
        except Exception as exc:
            logger.warning(
                "AgentExecutor: canonical Project Context unavailable ({})",
                type(exc).__name__,
            )
            raise
        return rendered

    async def _load_open_loops(self) -> None:
        """Fire this project's open loops for this run. Never fails the run.

        Every run checks them, even a quick conversational turn that skips the
        Project briefing: a follow-up owed in the next chat must come back on
        its first turn.
        """

        postgres = getattr(self.tools, "postgres", None)
        if postgres is None or self.ctx.is_community:
            return
        try:
            fired = await OpenLoopStore(
                postgres, user_name=self.ctx.user_name, project_id=self.ctx.project_id
            ).fire(query=self.ctx.user_query, session_id=self.ctx.session_id)
        except Exception:
            logger.exception("AgentExecutor: could not load open loops")
            return
        self.ctx.open_loops = fired
        for index, loop in enumerate(fired, start=1):
            self.ctx.open_loop_handles[f"L{index}"] = str(loop["loop_id"])

    def _salience_store(self) -> SalienceStore | None:
        postgres = getattr(self.tools, "postgres", None)
        # Community discussion is not the user's own focus.
        if postgres is None or self.ctx.is_community:
            return None
        return SalienceStore(
            postgres, user_name=self.ctx.user_name, project_id=self.ctx.project_id
        )

    async def _load_project_focus(self) -> None:
        """Name what this project has been about lately. Never fails the run."""

        store = self._salience_store()
        if store is None:
            return
        try:
            self.ctx.project_focus = focus_text(await store.focus())
        except Exception:
            logger.exception("AgentExecutor: could not load the project focus")

    async def _record_salience(self) -> None:
        """Count what this answer cited toward salience. Never fails the run."""

        store = self._salience_store()
        if store is None or not self.ctx.user_message_id or not self.ctx.cited_references:
            return
        try:
            message_ids, entity_ids = cited_targets(
                self.ctx.cited_references, self.ctx.notebook.research_record
            )
            await store.record_citations(
                agent_run_id=self.ctx.run_id,
                question_message_id=self.ctx.user_message_id,
                message_ids=message_ids, entity_ids=entity_ids,
            )
        except Exception:
            logger.exception("AgentExecutor: could not record citations for salience")

    async def _load_working_memory(self) -> None:
        """Pick what the agent's Brain has learned that bears on this question.

        Never fails the run: without it the agent answers as it did before.
        """

        postgres = getattr(self.tools, "postgres", None)
        agent_id = str(getattr(self.ctx.agent.config, "id", "") or "")
        if postgres is None or not agent_id or self.ctx.is_community:
            return
        try:
            store = BrainStore(postgres, user_name=self.ctx.user_name, agent_id=agent_id)
            await self._guess_question_type(store)
            items = await store.active_items()
            if not items:
                return
            projects = await store.project_labels(
                [project for item in items for project in item["learned_in"]]
            )
            memory = select_working_memory(
                items, query=self.ctx.user_query, project_id=self.ctx.project_id,
                projects=projects, question_type=self.ctx.question_type_guess,
            )
        except Exception:
            logger.exception("AgentExecutor: could not load working memory")
            return
        self.ctx.working_memory = memory.text()
        self.ctx.brain_items_shown = memory.shown_item_ids
        self.ctx.brain_handles = memory.handles
        self.ctx.brain_lesson_handles = memory.lesson_handles
        self.ctx.brain_lessons = memory.lessons

    async def _guess_question_type(self, store: BrainStore) -> None:
        """Embed the question once and guess its type from similar past ones.

        The vector is kept for the end of the run, when the agent's own label
        turns this question into an example for later guesses.
        """

        retrieval = getattr(self.tools, "knowledge_retrieval", None)
        embedder = getattr(retrieval, "embedding_service", None)
        if embedder is None:
            return
        try:
            embedding = await embedder.encode_query(self.ctx.user_query)
            fingerprint = embedder.configuration_fingerprint
        except Exception:
            logger.exception("AgentExecutor: could not embed the question")
            return
        self.ctx.question_embedding = list(embedding)
        self.ctx.embedding_fingerprint = fingerprint
        try:
            self.ctx.question_type_guess = await store.guess_question_type(
                embedding, fingerprint=fingerprint
            )
        except Exception:
            # Without a guess, working memory shows the best tools across kinds.
            logger.exception("AgentExecutor: could not guess the question type")

    def _open_loops_text(self) -> str:
        if not self.ctx.open_loops:
            return ""
        handles = {loop_id: handle for handle, loop_id in self.ctx.open_loop_handles.items()}
        now = get_now()
        lines = []
        for loop in self.ctx.open_loops:
            age = (now - loop["created_at"]).days if loop.get("created_at") else None
            when = "today" if age == 0 else f"{age} days ago" if age else "earlier"
            kind = loop["kind"].replace("_", "-")
            lines.append(
                f"- {handles[str(loop['loop_id'])]} ({kind}, {when}): {loop['statement']}"
            )
        return "\n".join(lines)
