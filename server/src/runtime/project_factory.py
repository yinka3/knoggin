"""Composition of project-scoped live runtime state."""

from __future__ import annotations

import asyncio
from functools import partial
from typing import Callable, cast

from loguru import logger

from common.conf.manager import ConfigManager
from common.schema.settings import DeveloperSettings, RootConfig
from common.scoping import (
    IDENTITY_ENTITY_ID,
    require_scope_value,
    require_visible_project_ids,
)
from core.agent.brain_consolidation import BrainConsolidator
from core.ingestion.entity_build import EntityBuildService
from core.ingestion.project_semantic_processor import ProjectSemanticProcessor
from core.ingestion.relationship_extractor import RelationshipExtractor
from core.ingestion.semantic_window_admission import SemanticWindowAdmission
from core.ingestion.text_processor import TextProcessor
from core.knowledge.context.addition_check import ContextAdditionChecker
from core.knowledge.context.maintainer import ContextMaintainer
from core.knowledge.context.projection import ContextProjection
from core.knowledge.context.updater import ContextUpdater
from core.knowledge.db.readers.document_reader import DocumentReader
from core.knowledge.db.readers.project_context_reader import ProjectContextReader
from core.knowledge.db.writers.document_writer import DocumentWriter
from core.knowledge.db.writers.project_context_writer import ProjectContextWriter
from core.knowledge.documents import (
    DocumentIndexer,
    DocumentIndexPolicy,
    DocumentService,
    ProjectFilesystemFactory,
)
from core.knowledge.entity.resolver import EntityResolver
from core.knowledge.episodes.generator import EpisodeGenerator
from core.knowledge.jobs.conflict_discovery_job import ConflictDiscoveryJob
from core.knowledge.jobs.forget_erase_job import ForgetEraseJob
from core.knowledge.jobs.relationship_advisory_job import RelationshipAdvisoryJob
from core.knowledge.retrieval import KnowledgeRetrieval
from core.project.domain_config_store import DomainConfigStore
from core.project.maintenance_service import ProjectMaintenanceService
from infrastructure.job.base import JobContext
from infrastructure.job.scheduler import Scheduler
from runtime.project_runtime import ProjectRuntime
from runtime.resources import ReadyRuntimeResources, RuntimeResources


class ProjectRuntimeFactory:
    """Build a complete project runtime from explicit engine-wide resources."""

    def __init__(
        self,
        *,
        resources: RuntimeResources,
        user_name: str,
        maintenance_service: ProjectMaintenanceService | None = None,
        config_manager: ConfigManager | None = None,
        filesystem_factory: ProjectFilesystemFactory | None = None,
        invalidate_reading_entity_caches: Callable[[str, tuple[int, ...]], None] | None = None,
    ) -> None:
        self.resources = resources
        self.user_name = user_name
        self._maintenance_service = maintenance_service
        self._config_manager = config_manager
        self._filesystem_factory = filesystem_factory
        self._invalidate_reading_entity_caches = invalidate_reading_entity_caches

    @property
    def dev_settings(self):
        return self._config().config.developer_settings

    def _config(self) -> ConfigManager:
        return self._config_manager or ConfigManager.get()

    async def create(
        self,
        *,
        project_id: str,
        readable_project_ids: list[str],
    ) -> ProjectRuntime:
        """Construct, register, and start all project-scoped runtime services."""

        require_scope_value(project_id, "project_id", "ProjectRuntimeFactory")
        require_visible_project_ids(readable_project_ids, "ProjectRuntimeFactory")
        resources = self.resources.require_ready()
        config_manager = self._config()
        runtime_config = config_manager.config
        developer_settings = runtime_config.developer_settings

        domain_store = DomainConfigStore(resources.postgres)
        domain_config = await domain_store.load(self.user_name, project_id)
        compiled_domain = domain_config.compile()
        entity_settings = developer_settings.entity_resolution
        entities = EntityResolver(
            project_id=project_id,
            readable_project_ids=readable_project_ids,
            knowledge_store=resources.knowledge_store,
            candidate_fuzzy_threshold=entity_settings.candidate_fuzzy_threshold,
            jev_client=getattr(resources, "jev_client", None),
        )
        await self._verify_user_entity(entities)

        retrieval = KnowledgeRetrieval(
            project_id=project_id,
            readable_project_ids=readable_project_ids,
            user_name=self.user_name,
            entities=entities,
            embedding_service=resources.embedding,
            knowledge_store=resources.knowledge_store,
            search_settings=developer_settings.search,
        )

        text_processor = await asyncio.get_running_loop().run_in_executor(
            resources.executor,
            partial(
                TextProcessor,
                get_known_aliases=entities.get_known_aliases,
                get_alias_version=entities.get_alias_version,
                get_profile=entities.get_profile,
                spacy=resources.spacy,
                settings=developer_settings.extraction,
                llm=resources.llm_service,
                user_name=self.user_name,
                model_work=resources.model_work,
            ),
        )
        scheduler = Scheduler(
            self.user_name,
            project_id,
            background_work=resources.background_work,
        )
        document_service = self._create_document_service(
            project_id,
            readable_project_ids=readable_project_ids,
            resources=resources,
            runtime_config=runtime_config,
            config_manager=config_manager,
        )
        runtime = ProjectRuntime(
            project_id=project_id,
            entities=entities,
            knowledge_retrieval=retrieval,
            text_processor=text_processor,
            scheduler=scheduler,
            user_name=self.user_name,
            readable_project_ids=readable_project_ids,
            domain_config=domain_config,
            compiled_domain=compiled_domain,
            document_service=document_service,
            domain_config_store=domain_store,
            config_manager=config_manager,
            background_work=resources.background_work,
        )
        try:
            # Creating the processor subscribes to config, so it must be inside
            # the cleanup that unsubscribes on failure.
            project_semantic_processor = self._create_project_semantic_processor(
                runtime,
                resources=resources,
                developer_settings=developer_settings,
                config_manager=config_manager,
            )
            runtime.project_semantic_processor = project_semantic_processor
            conflict_discovery_job = self._create_conflict_discovery_job(
                resources=resources,
                developer_settings=developer_settings,
            )
            runtime.conflict_discovery_job = conflict_discovery_job
            await project_semantic_processor.synchronize_context_file(
                JobContext(user_name=self.user_name, project_id=project_id),
                allow_user_edit=True,
            )
            await runtime.document_service.indexer.start()
            self._register_background_jobs(
                runtime,
                entities=entities,
                processor=text_processor,
                project_semantic_processor=project_semantic_processor,
                conflict_discovery_job=conflict_discovery_job,
                config_manager=config_manager,
            )
            await scheduler.start()
        except Exception:
            try:
                await runtime.shutdown()
            except Exception:
                logger.exception(
                    "ProjectRuntime cleanup also failed after bootstrap failure"
                )
            raise
        return runtime

    def _create_document_service(
        self,
        project_id: str,
        *,
        readable_project_ids: list[str],
        resources: ReadyRuntimeResources | None = None,
        runtime_config: RootConfig | None = None,
        config_manager: ConfigManager | None = None,
    ) -> DocumentService:
        """Build the project document boundary from one captured config snapshot.

        Document parser/indexing policy, reranking, project-library location,
        and reconciliation cadence intentionally change only when the project
        runtime is rebuilt. They are not registered as live config subscribers.
        """
        resources = resources or cast(ReadyRuntimeResources, self.resources)
        config_manager = config_manager or self._config()
        runtime_config = runtime_config or config_manager.config
        document_settings = runtime_config.developer_settings.documents
        filesystem_factory = self._filesystem_factory or ProjectFilesystemFactory(
            config_manager.resolve_path(document_settings.project_library_root)
        )
        reader = DocumentReader(
            resources.postgres,
            project_id,
            readable_project_ids=readable_project_ids,
        )
        writer = DocumentWriter(resources.postgres, project_id)
        indexer = DocumentIndexer(
            project_id=project_id,
            reader=reader,
            writer=writer,
            embedding_service=resources.embedding,
            policy=DocumentIndexPolicy.capture(),
            blocking_runner=asyncio.to_thread,
            background_work=resources.background_work,
            filesystem=filesystem_factory.for_project(project_id),
        )
        document_service = DocumentService(
            project_id=project_id,
            postgres_client=resources.postgres,
            embedding_service=resources.embedding,
            background_work=resources.background_work,
            readable_project_ids=readable_project_ids,
            reader=reader,
            writer=writer,
            indexer=indexer,
            blocking_runner=asyncio.to_thread,
            document_rerank_enabled=document_settings.rerank_enabled,
            document_rerank_candidates=document_settings.rerank_candidates,
            max_document_upload_bytes=lambda: (
                config_manager.config.developer_settings.documents.max_document_upload_bytes
            ),
            max_reconciled_files=lambda: (
                config_manager.config.developer_settings.documents.max_reconciled_files
            ),
            filesystem_factory=filesystem_factory,
            reconciliation_interval_seconds=(
                runtime_config.developer_settings.jobs.document_indexing.reconciliation_interval_seconds
            ),
        )
        return document_service

    async def _verify_user_entity(self, entities: EntityResolver) -> None:
        user_id = await entities.get_id(self.user_name)
        if user_id != IDENTITY_ENTITY_ID:
            raise RuntimeError(
                f"Configured user '{self.user_name}' did not resolve to reserved "
                f"entity ID {IDENTITY_ENTITY_ID}"
            )

    def _create_project_semantic_processor(
        self,
        runtime: ProjectRuntime,
        *,
        resources: ReadyRuntimeResources | None = None,
        developer_settings: DeveloperSettings | None = None,
        config_manager: ConfigManager | None = None,
    ) -> ProjectSemanticProcessor:
        resources = resources or cast(ReadyRuntimeResources, self.resources)
        config_manager = config_manager or self._config()
        developer_settings = developer_settings or config_manager.config.developer_settings
        token_counter = getattr(resources.llm_service, "count_tokens", None)
        if not callable(token_counter):
            raise RuntimeError(
                "LLM service must provide count_tokens for semantic windows"
            )
        admission = SemanticWindowAdmission(
            resources.knowledge_store,
            developer_settings.ingestion,
            token_counter=token_counter,
            token_counter_batch=getattr(resources.llm_service, "count_tokens_batch", None),
            episode_settings=developer_settings.jobs.episode,
            model_context_window=self._extraction_context_window(resources.llm_service),
        )
        episode_generator = EpisodeGenerator(
            llm=resources.llm_service,
            embedding_service=resources.embedding,
        )
        filesystem_factory = self._filesystem_factory or ProjectFilesystemFactory(
            config_manager.resolve_path(
                developer_settings.documents.project_library_root
            )
        )
        context_filesystem = filesystem_factory.for_project(runtime.project_id)
        context_projection = ContextProjection(
            reader=ProjectContextReader(resources.postgres),
            writer=ProjectContextWriter(resources.postgres),
            filesystem=context_filesystem,
        )
        relationship_extractor = RelationshipExtractor(
            user_name=self.user_name,
            llm=resources.llm_service,
            entities=runtime.entities,
            settings=developer_settings.extraction,
        )
        runtime.add_config_unsubscriber(
            config_manager.subscribe(
                relationship_extractor.update_settings, "developer_settings.extraction",
            )
        )
        return ProjectSemanticProcessor(
            admission,
            resources.knowledge_store,
            episode_generator,
            exchange_embedding_service=resources.embedding,
            settings=developer_settings.ingestion,
            capture_semantic_policy=runtime.capture_semantic_policy,
            jev_client=getattr(resources, "jev_client", None),
            context_updater=ContextUpdater(
                llm=resources.llm_service,
                model=developer_settings.ingestion.context.update_model,
                addition_checker=(
                    ContextAdditionChecker(
                        llm=resources.llm_service,
                        model=developer_settings.ingestion.context.check_model,
                        max_candidates=developer_settings.ingestion.context.check_candidates,
                    )
                    if developer_settings.ingestion.context.check_additions
                    else None
                ),
            ),
            context_maintainer=ContextMaintainer(
                llm=resources.llm_service,
                model=developer_settings.ingestion.context.maintenance_model,
            ),
            brain_consolidator=(
                BrainConsolidator(
                    resources.llm_service,
                    postgres=resources.postgres,
                    model=developer_settings.brain.model,
                    embedder=resources.embedding,
                )
                if developer_settings.brain.consolidation_enabled
                else None
            ),
            context_projection=context_projection,
            entity_builder=EntityBuildService(
                processor=runtime.text_processor,
                resolver=runtime.entities,
                allocate_entity_id=resources.knowledge_store.allocate_entity_id,
            ),
            relationship_extractor=relationship_extractor,
            publish_committed_entity_ids=partial(self._publish_entity_ids, runtime),
            signal_relationship_advisories=lambda: runtime.scheduler.wake_job(
                "relationship_advisories"
            ),
        )

    async def _publish_entity_ids(self, runtime, entity_ids: tuple[int, ...]) -> None:
        await runtime.entities.publish_committed_entity_ids(entity_ids)
        if self._invalidate_reading_entity_caches is not None:
            self._invalidate_reading_entity_caches(runtime.project_id, entity_ids)

    @staticmethod
    def _extraction_context_window(llm):
        lookup = getattr(llm, "context_window", None)
        if lookup is None:
            return None

        async def window():
            # Read the model at admission time; settings can change it.
            return await lookup(llm.extraction_model)

        return window

    def _create_conflict_discovery_job(
        self,
        *,
        resources: ReadyRuntimeResources | None = None,
        developer_settings: DeveloperSettings | None = None,
    ) -> ConflictDiscoveryJob | None:
        if self._maintenance_service is None:
            return None
        resources = resources or cast(ReadyRuntimeResources, self.resources)
        developer_settings = developer_settings or self.dev_settings
        return ConflictDiscoveryJob(
            self._maintenance_service,
            developer_settings.jobs.conflict_discovery,
            llm=resources.llm_service,
        )

    def _register_background_jobs(
        self,
        runtime: ProjectRuntime,
        *,
        entities: EntityResolver,
        processor: TextProcessor,
        project_semantic_processor: ProjectSemanticProcessor,
        conflict_discovery_job: ConflictDiscoveryJob | None = None,
        config_manager: ConfigManager | None = None,
    ) -> None:
        scheduler = runtime.scheduler
        config_manager = config_manager or self._config()

        def update_entity_resolution(settings):
            entities.update_settings(settings)

        runtime.add_config_unsubscriber(
            config_manager.subscribe(
                update_entity_resolution,
                "developer_settings.entity_resolution",
            )
        )
        runtime.add_config_unsubscriber(
            config_manager.subscribe(
                processor.update_settings,
                "developer_settings.extraction",
            )
        )
        scheduler.register(project_semantic_processor)
        forget_erase = ForgetEraseJob(
            self.resources.knowledge_store, config_manager.config.developer_settings.ingestion.forget,
        )
        scheduler.register(forget_erase)
        runtime.add_config_unsubscriber(config_manager.subscribe(
            forget_erase.update_settings, 'developer_settings.ingestion.forget',
        ))
        if self._maintenance_service is not None:
            scheduler.register(RelationshipAdvisoryJob(self._maintenance_service))
        runtime.add_config_unsubscriber(
            config_manager.subscribe(
                project_semantic_processor.update_settings,
                "developer_settings.ingestion",
            )
        )
        runtime.add_config_unsubscriber(
            config_manager.subscribe(
                project_semantic_processor.update_episode_settings,
                "developer_settings.jobs.episode",
            )
        )
        if conflict_discovery_job is not None:
            scheduler.register(conflict_discovery_job)
            runtime.add_config_unsubscriber(
                config_manager.subscribe(
                    conflict_discovery_job.update_settings,
                    "developer_settings.jobs.conflict_discovery",
                )
            )
