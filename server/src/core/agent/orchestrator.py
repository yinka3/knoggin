from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from copy import deepcopy
from typing import TYPE_CHECKING, AsyncGenerator, Dict, List, Optional

from loguru import logger

from common.api_keys import jev_api_key
from common.exceptions import LLMBudgetExceededError, WorkspaceConflictError
from common.schema.agent.research import ResearchMode, resolve_research_profile
from common.schema.agent.settings import PromptMemoryBudget
from common.schema.agent.stream import (
    AgentExecutionEvent,
    validate_agent_execution_event,
)
from common.schema.document import (
    DocumentFocus,
    create_document_focus,
    dump_document_focus,
    parse_document_focus,
)
from common.schema.source.references import SourceReferenceCandidate
from core.agent.agent_manager import AgentManager
from core.agent.executor import AgentExecutor
from core.agent.notebook_visibility import NotebookVisibility
from core.agent.prompt_budget import fit_to_context
from core.agent.run import AgentIdentity, AgentRun, AgentRunLimits
from core.agent.run_capture import RunCapture
from core.agent.run_settings_choice import (
    DEPTH_MODES,
    SettingsChoice,
    choose_run_settings,
)
from core.agent.sources.document_selection import build_document_selection_candidate
from core.agent.sources.pasted_text import build_pasted_text_candidates
from core.agent.tool_preload import ToolPreload, choose_tool_preload
from core.agent.tools.registry import Tools
from core.knowledge.entity.maintenance_service import EntityMaintenanceService
from core.project.run_defaults import read_default_depth

if TYPE_CHECKING:
    from runtime.session_runtime import SessionRuntime


PUBLIC_AGENT_ERROR_MESSAGE = (
    "The agent couldn't complete this request. Please try again."
)

# Document focus applies only once a project has this many documents.
FOCUS_MIN_DOCUMENTS = 5


class AgentOrchestrator:
    """
    AgentOrchestrator manages the high-level flow of an agent run.
    It prepares the environment and delegates the reasoning loop to AgentExecutor.
    """

    def __init__(
        self,
        agent_manager: AgentManager,
        *,
        config_manager,
        entity_maintenance_service: EntityMaintenanceService | None = None,
        project_maintenance_service=None,
        sandbox=None,
        jev_client=None,
    ):
        self._agent_manager = agent_manager
        self._jev_client = jev_client
        self._config_manager = config_manager
        self._entity_maintenance_service = entity_maintenance_service
        self._project_maintenance_service = project_maintenance_service
        self._sandbox = sandbox

    async def resolve_run_policy(
        self, *, config, requested_agent_id: str | None,
        session_agent_id: str | None, requested_model: str | None,
        session_model: str | None, fallback_model: str, llm=None,
    ) -> tuple[AgentIdentity, str, PromptMemoryBudget]:
        """Freeze the identity, model, and prompt budget before accepting a run."""
        identity = deepcopy(await self._resolve_agent_identity(
            requested_agent_id if requested_agent_id is not None else session_agent_id
        ))
        selected_model = (
            requested_model or session_model or identity.config.model or fallback_model
        )
        budget = config.developer_settings.prompt_memory.for_run(
            identity.config.id, selected_model
        )
        if llm is not None and hasattr(llm, "context_window"):
            budget = fit_to_context(budget, await llm.context_window(selected_model))
        return identity, selected_model, budget

    @staticmethod
    async def _saved_depth(context) -> str | None:
        """The project's saved run depth. Never fails a run: unreadable, the
        run is the usual one."""

        postgres = getattr(getattr(context, "resources", None), "postgres", None)
        if postgres is None or not context.project_id:
            return None
        try:
            return await read_default_depth(postgres, context.user_name, context.project_id)
        except Exception:
            logger.opt(exception=True).warning(
                "Run settings: the project's saved depth could not be read."
            )
            return None

    async def _choose_run_settings(
        self, config, message: str, pasted_text_spans, *, saved_depth: str | None = None,
    ) -> SettingsChoice | None:
        """JEV's depth for a run the user set no mode for, when that is on.
        Never fails a run: without JEV the run is the usual one."""

        jev = getattr(config, "jev", None)
        if (
            self._jev_client is None
            or jev is None
            or getattr(jev, "settings_mode", "disabled") == "disabled"
            or not jev_api_key(jev.endpoint)
        ):
            return None
        try:
            return await choose_run_settings(
                self._jev_client, jev.capture_policy(), message,
                pasted_text_spans=pasted_text_spans, saved_depth=saved_depth,
            )
        except Exception:
            logger.opt(exception=True).warning(
                "Run settings: JEV choice failed; using the usual run."
            )
            return None

    async def _choose_tool_preload(
        self, config, run: AgentRun, message: str, pasted_text_spans,
    ) -> ToolPreload | None:
        """The listed tools JEV loads before a tiered run's first step, when
        that is on. Never fails a run: without JEV the step loads them."""

        jev = getattr(config, "jev", None)
        if (
            not run.tiered_tools
            or self._jev_client is None
            or jev is None
            or getattr(jev, "tool_preload_mode", "disabled") == "disabled"
            or not jev_api_key(jev.endpoint)
        ):
            return None
        try:
            return await choose_tool_preload(
                self._jev_client, jev.capture_policy(), message,
                [schema["function"]["name"] for schema in run.tool_runtime.schemas],
                pasted_text_spans=pasted_text_spans,
            )
        except Exception:
            logger.opt(exception=True).warning(
                "Tool preload: JEV choice failed; the run loads tools itself."
            )
            return None

    @staticmethod
    def _tiered_tools(config) -> bool:
        """Whether working steps list most tools one line each."""

        tools = getattr(getattr(config, "developer_settings", None), "tools", None)
        return getattr(tools, "disclosure", "full") == "tiered"

    def _notebook_visibility(self, config, llm) -> NotebookVisibility | None:
        """Per-question notebook levels for this run, when JEV visibility is on."""

        jev = getattr(config, "jev", None)
        if (
            self._jev_client is None
            or jev is None
            or getattr(jev, "visibility_mode", "disabled") != "active"
            or not jev_api_key(jev.endpoint)
        ):
            return None
        counter = getattr(llm, "count_tokens", None)
        return NotebookVisibility(
            self._jev_client, jev.capture_policy(),
            token_counter=counter if callable(counter) else None,
        )

    @staticmethod
    def _run_capture(config, context, tools, run, run_settings) -> RunCapture | None:
        """A recorder for this run, for offline replay, when captures are on."""

        settings = getattr(config.developer_settings, "run_capture", None)
        postgres = getattr(tools, "postgres", None)
        if settings is None or not settings.enabled or postgres is None:
            return None
        readable = getattr(run_settings, "readable_project_ids", None)
        if readable is None:
            readable = getattr(getattr(context, "project", None), "readable_project_ids", ())
        return RunCapture(
            postgres,
            run_id=run.run_id,
            user_name=run.user_name,
            project_id=run.project_id,
            session_id=run.session_id,
            readable_project_ids=list(readable or ()),
            max_bytes=settings.max_bytes_per_run,
            max_runs_per_project=settings.max_runs_per_project,
            max_age_days=settings.max_age_days,
        )

    async def run_stream(
        self,
        user_query: str,
        context: SessionRuntime,
        user_timezone: Optional[str] = None,
        model: Optional[str] = None,
        agent_id: Optional[str] = None,
        enabled_tools: Optional[List[str]] = None,
        conversation_history: Optional[List[Dict]] = None,
        history_summary: str = "",
        user_message_id: Optional[int] = None,
        pasted_text_spans: Optional[List[Dict]] = None,
        request_document_focus: Optional[DocumentFocus] = None,
        # None: the user chose no mode, and their words may (Proposal C).
        research_mode: ResearchMode | None = None,
        selected_notebook: dict | None = None,
        run_settings=None,
        run_id: str | None = None,
        take_steer: Callable[[], Awaitable[dict | None]] | None = None,
    ) -> AsyncGenerator[AgentExecutionEvent, None]:
        """
        Main entry point for agent execution. Uses modular helpers for initialization.
        """
        tools = None
        try:
            incoming_user_query = user_query
            run_id = run_id or str(uuid.uuid4())
            if request_document_focus is not None:
                request_document_focus = parse_document_focus(request_document_focus)

            # Configuration
            config = (
                run_settings.config
                if run_settings is not None
                else self._config_manager.config
            )
            defaults = run_settings if run_settings is not None else context
            limits = config.developer_settings.limits
            # An explicit mode wins, then what the message's words ask for,
            # then the project's saved depth, then the usual run.
            saved_depth = (
                await self._saved_depth(context) if research_mode is None else None
            )
            settings_choice = (
                await self._choose_run_settings(
                    config, incoming_user_query, pasted_text_spans, saved_depth=saved_depth,
                )
                if research_mode is None else None
            )
            if research_mode is not None:
                mode, quick = research_mode, False
            elif settings_choice is not None and settings_choice.applied:
                mode, quick = settings_choice.research_mode, settings_choice.quick
            elif saved_depth is not None:
                mode, quick = DEPTH_MODES[saved_depth], saved_depth == "quick"
            else:
                mode, quick = "normal", False
            research_profile = resolve_research_profile(mode)

            # Identity & Persona
            if run_settings is not None and getattr(run_settings, "resolved_identity", None) is not None:
                identity = run_settings.resolved_identity
                effective_model = run_settings.resolved_model
                memory_budget = run_settings.prompt_memory_budget
            else:
                identity, effective_model, memory_budget = await self.resolve_run_policy(
                    config=config,
                    requested_agent_id=agent_id,
                    session_agent_id=defaults.agent_id,
                    requested_model=model,
                    session_model=defaults.model,
                    fallback_model=context.llm.agent_model,
                    llm=context.llm,
                )
            agent_cfg = identity.config
            run_limits = AgentRunLimits.from_settings(
                limits, memory_budget
            ).for_research_profile(research_profile).with_extra_web_reads(
                getattr(run_settings, "extra_web_reads", 0)
            )
            if quick:
                run_limits = run_limits.for_quick_answer()
            effective_temperature = (
                agent_cfg.temperature
                if agent_cfg and agent_cfg.temperature is not None
                else 0.7
            )
            effective_brain = agent_cfg.brain if agent_cfg else ""

            # Services (Session-Aware)
            effective_document_focus = await self._resolve_document_focus(
                context,
                request_document_focus or defaults.document_focus,
            )
            document_selection_context = await self._resolve_document_selection_context(
                context,
                effective_document_focus,
            )
            tools = await self._bootstrap_services(
                context,
                agent_cfg.id if agent_cfg else None,
                effective_document_focus,
                config=config,
            )
            effective_enabled_tools = (
                enabled_tools
                if enabled_tools is not None
                else (
                    list(defaults.enabled_tools)
                    if defaults.enabled_tools is not None
                    else agent_cfg.enabled_tools
                )
            )
            if effective_enabled_tools is None:
                effective_enabled_tools = list(config.developer_settings.tools.default_groups)
            visibility = self._notebook_visibility(config, context.llm)
            run = AgentRun.open(
                user_name=context.user_name,
                project_id=context.project_id or "",
                session_id=context.session_id,
                user_query=user_query,
                run_id=run_id,
                agent=identity,
                limits=run_limits,
                research_profile=research_profile,
                model=effective_model,
                temperature=effective_temperature,
                brain=effective_brain,
                enabled_tools=effective_enabled_tools,
                history=conversation_history or [],
                history_summary=history_summary,
                document_focus=effective_document_focus,
                document_selection_context=document_selection_context,
                selected_notebook=selected_notebook,
                memory_budget=memory_budget,
                user_message_id=user_message_id,
                initial_source_candidates=self._initial_source_candidates(
                    context=context,
                    run_id=run_id,
                    user_message_id=user_message_id,
                    message_content=incoming_user_query,
                    pasted_text_spans=pasted_text_spans,
                    selection_context=document_selection_context,
                ),
                **({"notebook_visibility": True} if visibility is not None else {}),
                **({"quick_answer": True} if quick else {}),
                **({"tiered_tools": True} if self._tiered_tools(config) else {}),
            )
            if settings_choice is not None:
                run.settings_choice = settings_choice.record
            if saved_depth is not None:
                run.settings_choice = {**(run.settings_choice or {}), "saved_depth": saved_depth}
            preload = await self._choose_tool_preload(
                config, run, incoming_user_query, pasted_text_spans
            )
            if preload is not None:
                run.tool_preload = preload.record
                run.loaded_tools.update(preload.tools)

            # Execution via AgentExecutor
            capture = self._run_capture(config, context, tools, run, run_settings)
            executor = AgentExecutor(
                run,
                context.llm,
                tools,
                **({"take_steer": take_steer} if take_steer is not None else {}),
                **({"capture": capture} if capture is not None else {}),
                **({"visibility": visibility} if visibility is not None else {}),
            )

            if settings_choice is not None and settings_choice.applied:
                chosen = {
                    "depth": settings_choice.depth,
                    "research_mode": settings_choice.research_mode,
                    "confidence": float(settings_choice.record.get("confidence") or 0),
                }
                if settings_choice.record.get("proposed_default"):
                    chosen["proposed_default"] = settings_choice.record["proposed_default"]
                yield validate_agent_execution_event(
                    {"event": "run_settings_chosen", "data": chosen}
                )

            yield validate_agent_execution_event({
                "event": "prompt_budget_selected",
                "data": {
                    "agent_id": agent_cfg.id,
                    "model": effective_model,
                    "budget": memory_budget.model_dump(mode="json"),
                },
            })

            async for event in executor.execute(user_timezone=user_timezone):
                validated_event = validate_agent_execution_event(event)
                if validated_event["event"] == "response":
                    yield validate_agent_execution_event(
                        {
                            "event": "response",
                            "data": {
                                **validated_event["data"],
                                "resolved_agent_id": identity.config.id,
                            },
                        }
                    )
                else:
                    yield validated_event

        except LLMBudgetExceededError:
            logger.info(
                "Agent orchestration stopped because the LLM budget is exhausted"
            )
            yield validate_agent_execution_event(
                {
                    "event": "error",
                    "data": {
                        "message": "The model budget is exhausted.",
                        "code": "llm_budget_exhausted",
                        "retryable": False,
                    },
                }
            )
        except WorkspaceConflictError:
            logger.info("Agent orchestration stopped because the workspace changed")
            yield validate_agent_execution_event(
                {
                    "event": "error",
                    "data": {
                        "message": "The workspace changed before the request could be applied.",
                        "code": "workspace_conflict",
                        "retryable": False,
                    },
                }
            )
        except Exception as e:
            logger.exception(f"Agent orchestration error: {e}")
            yield validate_agent_execution_event(
                {
                    "event": "error",
                    "data": {"message": PUBLIC_AGENT_ERROR_MESSAGE},
                }
            )
        finally:
            if tools:
                try:
                    await tools.close()
                except Exception:
                    logger.exception("Failed to close agent tools")

    async def mark_turn_completed(self, agent_id: str | None) -> bool:
        """Record a durable session answer after its owner has committed it."""

        identity = await self._resolve_agent_identity(agent_id)
        return await self._agent_manager.mark_turn_completed(identity.config.id)

    async def _resolve_agent_identity(
        self,
        agent_id: Optional[str],
    ) -> AgentIdentity:
        """Resolve the durable Postgres agent used for this run."""
        resolved_id = agent_id or await self._agent_manager.get_default_agent_id()
        agent_cfg = await self._agent_manager.get_agent(resolved_id)
        if agent_cfg is None:
            raise ValueError(f"Agent identity not found: {resolved_id}")

        return AgentIdentity(
            config=agent_cfg,
            name=agent_cfg.name,
            persona=(
                agent_cfg.persona_markdown
                or "A helpful and thorough personal intelligence assistant."
            ),
        )

    async def _bootstrap_services(
        self,
        context: SessionRuntime,
        agent_id: Optional[str] = None,
        document_focus: Optional[DocumentFocus] = None,
        config=None,
    ) -> Tools:
        """Retrieve context services and instantiate the agent tool suite."""
        # The run's settings snapshot, so a mid-run config change is not seen.
        if config is None:
            config = self._config_manager.config
        search_cfg = config.search.model_dump()

        tools = Tools(
            user_name=context.user_name,
            project_id=context.project.project_id,
            session_id=context.session_id,
            compiled_domain=context.project.compiled_domain,
            search_config=search_cfg,
            document_service=context.document_service,
            document_focus=(
                dump_document_focus(document_focus)
                if document_focus is not None
                else None
            ),
            knowledge_retrieval=context.project.knowledge_retrieval,
            knowledge_store=context.knowledge_store,
            postgres=context.resources.postgres,
            agent_id=agent_id,
            health_service=getattr(context, "health_service", None),
            entity_maintenance_service=self._entity_maintenance_service,
            project_maintenance_service=self._project_maintenance_service,
            background_tasks=getattr(context, "background_tasks", None),
            sandbox=self._sandbox,
        )

        return tools

    @staticmethod
    def _initial_source_candidates(
        *,
        context: SessionRuntime,
        run_id: str,
        user_message_id: Optional[int],
        message_content: str,
        pasted_text_spans: Optional[List[Dict]],
        selection_context: Optional[Dict],
    ) -> List[SourceReferenceCandidate]:
        candidates = (
            build_pasted_text_candidates(
                project_id=context.project_id or "",
                session_id=context.session_id,
                source_message_id=user_message_id,
                message_content=message_content,
                agent_run_id=run_id,
                spans=pasted_text_spans,
            )
            if user_message_id is not None
            else []
        )
        if selection_context is not None:
            candidates.append(
                build_document_selection_candidate(
                    project_id=context.project_id or "",
                    session_id=context.session_id,
                    agent_run_id=run_id,
                    selection_context=selection_context,
                )
            )
        return candidates

    async def _resolve_document_focus(
        self,
        context: SessionRuntime,
        focus: Optional[DocumentFocus],
    ) -> Optional[DocumentFocus]:
        """Recheck the run's focus against current document state."""
        if focus is None:
            return None
        persisted = parse_document_focus(focus)
        try:
            if context.document_service is None:
                raise FileNotFoundError("Document service is unavailable")
            target = await context.document_service.resolve_focus_target(
                document_id=(
                    persisted.document_id
                    if persisted.target_type == "document"
                    else None
                ),
                path_prefix=(
                    persisted.path_prefix
                    if persisted.target_type == "subtree"
                    else None
                ),
            )
            if persisted.target_type == "document" and persisted.selection is not None:
                target["selection"] = persisted.selection
            behavior = persisted.behavior
            # With only a few documents the agent can search them all, so
            # focus would only hide the rest. A quoted passage still reaches
            # the agent, without the restriction.
            if len(await context.document_service.list_documents(
                limit=FOCUS_MIN_DOCUMENTS
            )) < FOCUS_MIN_DOCUMENTS:
                if "selection" not in target:
                    return None
                behavior = "prefer"
            return create_document_focus(
                mode=("request" if persisted.mode == "request" else "pinned"),
                behavior=behavior,
                created_at=persisted.created_at,
                **target,
            )
        except (FileNotFoundError, ValueError) as exc:
            if persisted.behavior == "restrict":
                raise WorkspaceConflictError("Document focus target changed") from exc
            logger.warning(
                "Ignoring invalid or inaccessible document focus for session "
                f"{context.session_id}: {exc}"
            )
            return None

    async def _resolve_document_selection_context(
        self,
        context: SessionRuntime,
        focus: Optional[DocumentFocus],
    ) -> Optional[Dict]:
        """Read the request-selected passage for prompt context.

        The focus model carries only versioned identity and coordinates. The
        excerpt is loaded from the document service for this run and is never
        accepted from the public request.
        """
        if (
            focus is None
            or focus.target_type != "document"
            or focus.selection is None
            or context.document_service is None
        ):
            return None
        result = await context.document_service.resolve_document_selection(
            document_id=focus.document_id,
            selection=focus.selection,
        )
        return {
            "document_id": result["document_id"],
            "project_id": result["project_id"],
            "relative_path": result["relative_path"],
            "document_name": result["document_name"],
            "extension": result["extension"],
            "chunk_index": result.get("chunk_index"),
            "content_hash": result["content_hash"],
            "parse_snapshot_id": result["parse_snapshot_id"],
            "locator": result["locator"],
            "excerpt": result["content"],
        }
