import asyncio
from types import SimpleNamespace
from uuid import uuid4

import pytest

from common.conf.domain_config import DomainConfig
from common.exceptions import LLMBudgetExceededError, LLMProviderError
from common.schema.context import (
    AssertionKind,
    ContextAdd,
    ContextBlockRecord,
    ContextReplace,
    ContextRevisionOrigin,
    ContextSnapshot,
)
from common.schema.episode.models import EpisodeCard
from common.schema.semantic_window import (
    SemanticWindowOrigin,
    SemanticWindowRecord,
    SemanticWindowStage,
)
from common.schema.settings import (
    EntityResolutionSettings,
    ExtractionSettings,
    IngestionSettings,
)
from core.ingestion.policy import IngestionPolicy
from core.ingestion.project_semantic_processor import ProjectSemanticProcessor
from core.knowledge.context.maintainer import ContextMaintenanceResult
from core.knowledge.context.models import (
    ContextMaintenanceState,
    ContextRevisionConflictError,
    ContextUserEditSynchronizationError,
)
from core.knowledge.context.projection import ContextProjectionResult
from core.knowledge.context.render import apply_context_edits, context_block_hash
from core.knowledge.context.updater import ContextUpdateResult
from infrastructure.job.base import JobContext, JobResult
from infrastructure.job.scheduler import Scheduler


def _domain(version=1):
    return DomainConfig(version=version, topics=(), entity_types=()).compile()


def _policy(domain=None):
    return IngestionPolicy.capture(
        extraction=ExtractionSettings(),
        entity_resolution=EntityResolutionSettings(),
        compiled_domain=domain or _domain(),
    )


def _window(domain=None):
    domain = domain or _domain()
    return SemanticWindowRecord(
        window_id=uuid4(),
        user_name="ada",
        project_id="project-1",
        origin=SemanticWindowOrigin.CONVERSATION,
        stage=SemanticWindowStage.CLAIMED,
        domain_version=domain.version,
        policy_snapshot={
            "compiled_domain": domain.to_dict(),
            "ingestion_policy": _policy(domain).semantic_window_snapshot(),
        },
        source_token_count=1,
        token_estimator="test",
        token_estimator_version="1",
        episode_result_recorded=True,
    )


def _block(markdown: str) -> ContextBlockRecord:
    return ContextBlockRecord(
        block_id=uuid4(),
        project_id="project-1",
        section_key="current_state",
        markdown=markdown,
        content_hash=context_block_hash(markdown),
        assertion_kind=AssertionKind.AGENT_DERIVED,
    )


def _snapshot(
    *blocks: ContextBlockRecord,
    window_id=None,
    domain_version=1,
) -> ContextSnapshot:
    return ContextSnapshot(
        revision_id=uuid4(),
        project_id="project-1",
        revision_number=1,
        window_id=window_id,
        origin=ContextRevisionOrigin.CONVERSATION,
        domain_version=domain_version,
        content_hash="a" * 64,
        blocks=list(blocks),
    )


class _Admission:
    def update_settings(self, _settings):
        pass


class _ContextStore:
    def __init__(self, window, *, current_snapshot=None, committed_snapshot=None):
        self.window = window
        self.current_snapshot = current_snapshot
        self.committed_snapshot = committed_snapshot
        self.commit_calls = []
        self.advance_calls = []
        self.failures = []
        self.fail_commit_once = False
        self.external_snapshot_on_conflict = None
        self.window_episodes = []
        self.maintenance_state = ContextMaintenanceState(0, {})
        self.recent_episodes = []
        self.recent_limits = []

    async def get_active_project_semantic_window(self, **_kwargs):
        return (
            None
            if self.window.stage is SemanticWindowStage.COMPLETED
            else self.window
        )

    async def get_project_semantic_window_context_snapshot(self, _window_id, **_kwargs):
        return self.committed_snapshot

    async def get_current_project_context_revision(self, **_kwargs):
        if self.current_snapshot is None:
            return None
        return SimpleNamespace(revision_id=self.current_snapshot.revision_id)

    async def get_project_context_snapshot(self, _revision_id, **_kwargs):
        return self.current_snapshot

    async def get_project_context_revision_impact_block_ids(self, _revision_id, **_kwargs):
        return frozenset()

    async def get_project_context_block_supports(self, _block_ids, **_kwargs):
        return {}

    async def get_project_context_maintenance_state(self, _revision_id, **_kwargs):
        return self.maintenance_state

    async def get_project_semantic_window_episode_result(self, _window_id, **_kwargs):
        return self.window_episodes

    async def get_recent_project_episodes(self, *, limit, **_kwargs):
        self.recent_limits.append(limit)
        return self.recent_episodes[:limit]

    async def get_project_semantic_window_evidence_messages(self, _window_id, **_kwargs):
        return [
            {
                "message_id": 1,
                "session_id": "session-1",
                "role": "user",
                "content": "Use the new Context stage.",
                "timestamp_ms": 10,
            }
        ]

    async def get_project_semantic_window_assistant_source_refs(self, _window_id, **_kwargs):
        return []

    async def forget_messages(self, **kwargs):
        self.__dict__.setdefault("forget_calls", []).append(kwargs)
        return []

    async def get_notes_with_forgotten_support(self, **kwargs):
        return []

    async def get_episodes_with_forgotten_sources(self, **kwargs):
        return self.__dict__.get("forgotten_episodes", [])

    async def forget_graph(self, **kwargs):
        return []

    async def complete_forget_cleanup(self, **kwargs):
        pass

    async def forget_in_episode(self, **kwargs):
        self.__dict__.setdefault("episode_forgets", []).append(kwargs)
        return True

    async def commit_project_context_revision(self, **kwargs):
        self.commit_calls.append(kwargs)
        if self.fail_commit_once:
            self.fail_commit_once = False
            self.current_snapshot = self.external_snapshot_on_conflict
            raise ContextRevisionConflictError("Context changed before this revision could be committed")
        materialization = kwargs["materialization"]
        parent = self.current_snapshot
        self.current_snapshot = ContextSnapshot(
            revision_id=uuid4(),
            project_id="project-1",
            revision_number=1 if parent is None else parent.revision_number + 1,
            parent_revision_id=None if parent is None else parent.revision_id,
            window_id=kwargs["window_id"],
            origin=ContextRevisionOrigin.CONVERSATION,
            domain_version=kwargs["domain_version"],
            edit_summary=kwargs["edit_summary"],
            content_hash=materialization.content_hash,
            blocks=list(materialization.blocks),
        )
        self.committed_snapshot = self.current_snapshot
        return self.current_snapshot

    async def advance_project_semantic_window_stage(self, **kwargs):
        self.advance_calls.append(kwargs)
        if kwargs["expected_stage"] is SemanticWindowStage.CLAIMED:
            stage = SemanticWindowStage.CONTEXT_COMMITTED
            context_revision_id = kwargs["context_revision_id"]
        else:
            assert kwargs["expected_stage"] is SemanticWindowStage.KNOWLEDGE_COMMITTED
            assert kwargs["next_stage"] is SemanticWindowStage.COMPLETED
            stage = SemanticWindowStage.COMPLETED
            context_revision_id = self.window.context_revision_id
        self.window = self.window.model_validate(
            self.window.model_dump()
            | {
                "stage": stage,
                "context_revision_id": context_revision_id,
                "attempt_count": 0,
                "last_failure_stage": None,
                "last_failure_code": None,
                "last_failure_at_ms": None,
                "last_error_summary": None,
                "next_retry_at_ms": None,
            }
        )
        return True

    async def commit_project_semantic_knowledge(self, _build):
        self.window = self.window.model_validate(
            self.window.model_dump()
            | {
                "stage": SemanticWindowStage.KNOWLEDGE_COMMITTED,
                "attempt_count": 0,
                "last_failure_stage": None,
                "last_failure_code": None,
                "last_failure_at_ms": None,
                "last_error_summary": None,
                "next_retry_at_ms": None,
            }
        )
        return SimpleNamespace(resumed=False, relationships_written=0)

    async def get_project_semantic_window_committed_entity_ids(self, _window_id, **_kwargs):
        return ()

    async def enrich_project_semantic_window_episodes(self, **_kwargs):
        return {"entities": 0, "relationships": 0}

    async def record_project_semantic_window_failure(self, **kwargs):
        self.failures.append(kwargs)
        self.window = self.window.model_validate(
            self.window.model_dump()
            | {
                "attempt_count": self.window.attempt_count
                + (1 if kwargs.get("consume_attempt", True) else 0),
                "last_failure_stage": kwargs["failure_stage"],
                "last_failure_code": kwargs["failure_code"],
                "last_failure_at_ms": kwargs["failed_at_ms"],
                "last_error_summary": kwargs["error_summary"],
                "next_retry_at_ms": kwargs["next_retry_at_ms"],
            }
        )
        return self.window


class _Updater:
    def __init__(self):
        self.calls = []

    async def update(self, *, snapshot, domain, **kwargs):
        self.calls.append({"snapshot": snapshot, **kwargs})
        materialization = apply_context_edits(
            snapshot,
            [
                ContextAdd(
                    section_key="current_state",
                    markdown="The Context stage is active.",
                    evidence=[{"handle": "M1"}],
                )
            ],
            domain,
            project_id="project-1",
        )
        return ContextUpdateResult(
            materialization=materialization,
            edit_summary="Activated Context stage",
            operation_count=1,
        )


class _NoopUpdater(_Updater):
    async def update(self, *, snapshot, **kwargs):
        self.calls.append({"snapshot": snapshot, **kwargs})
        return ContextUpdateResult(
            materialization=None,
            edit_summary="No durable Context change",
            operation_count=0,
        )


class _FailingProjection:
    def __init__(self):
        self.calls = 0

    async def synchronize(self, **_kwargs):
        self.calls += 1
        raise OSError("local projection temporarily unavailable")


class _BlockedUserEditProjection:
    async def synchronize(self, **_kwargs):
        raise ContextUserEditSynchronizationError("user edit requires retry")


class _RetryingUserEditProjection:
    def __init__(self, store, human_window):
        self.store = store
        self.human_window = human_window
        self.calls = 0

    async def synchronize(self, **_kwargs):
        self.calls += 1
        if self.calls == 1:
            raise ContextUserEditSynchronizationError("user edit requires retry")
        if self.calls == 2:
            self.store.window = self.human_window
            return ContextProjectionResult(
                snapshot=None,
                changed=True,
                reconciliation_window_id=self.human_window.window_id,
            )
        return ContextProjectionResult(snapshot=None, changed=False)


class _IdleAdmission:
    def update_settings(self, _settings):
        pass

    async def claim_next(self, **_kwargs):
        return None


class _IdleStore:
    async def get_active_project_semantic_window(self, **_kwargs):
        return None


class _RecordingProjection:
    def __init__(self):
        self.called = asyncio.Event()
        self.allow_user_edit = None
        self.ingestion_policy = None

    async def synchronize(self, **kwargs):
        self.allow_user_edit = kwargs["allow_user_edit"]
        self.ingestion_policy = kwargs["ingestion_policy"]
        self.called.set()
        return ContextProjectionResult(snapshot=None, changed=False)


class _NoopProjection:
    async def synchronize(self, **_kwargs):
        return ContextProjectionResult(snapshot=None, changed=False)


class _UnexpectedBuilder:
    async def build(self, _build):
        raise AssertionError("empty Context impact must not rebuild entities")


class _UnexpectedRelationships:
    async def extract(self, _build):
        raise AssertionError("empty Context impact must not rebuild relationships")


async def _publish_nothing(_entity_ids):
    return None


def _job(
    store, updater, *, now_ms=lambda: 1_000, projection=None, policy=None,
    exchange_embedding_service=None, maintainer=None,
):
    async def capture_semantic_policy():
        return policy or _policy()

    return ProjectSemanticProcessor(
        _Admission(),
        store,
        object(),
        exchange_embedding_service=exchange_embedding_service,
        settings=IngestionSettings(semantic_window_tokens=1),
        capture_semantic_policy=capture_semantic_policy,
        context_updater=updater,
        context_projection=projection or _NoopProjection(),
        entity_builder=_UnexpectedBuilder(),
        relationship_extractor=_UnexpectedRelationships(),
        publish_committed_entity_ids=_publish_nothing,
        now_ms=now_ms,
        context_maintainer=maintainer,
    )


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    "missing",
    [
        "context_updater",
        "context_projection",
        "entity_builder",
        "relationship_extractor",
    ],
)
def test_semantic_processor_rejects_a_missing_required_collaborator(missing):
    async def capture_semantic_policy():
        return _policy()

    collaborators = {
        "context_updater": _NoopUpdater(),
        "context_projection": _NoopProjection(),
        "entity_builder": _UnexpectedBuilder(),
        "relationship_extractor": _UnexpectedRelationships(),
    }
    collaborators[missing] = None

    with pytest.raises(TypeError, match=f"requires {missing}"):
        ProjectSemanticProcessor(
            _Admission(),
            object(),
            object(),
            settings=IngestionSettings(semantic_window_tokens=1),
            capture_semantic_policy=capture_semantic_policy,
            publish_committed_entity_ids=_publish_nothing,
            **collaborators,
        )


@pytest.mark.unit
@pytest.mark.no_network
def test_semantic_processor_requires_an_entity_publication_callback():
    async def capture_semantic_policy():
        return _policy()

    with pytest.raises(TypeError, match="publish_committed_entity_ids must be callable"):
        ProjectSemanticProcessor(
            _Admission(),
            object(),
            object(),
            settings=IngestionSettings(semantic_window_tokens=1),
            capture_semantic_policy=capture_semantic_policy,
            context_updater=_NoopUpdater(),
            context_projection=_NoopProjection(),
            entity_builder=_UnexpectedBuilder(),
            relationship_extractor=_UnexpectedRelationships(),
            publish_committed_entity_ids=None,
        )


@pytest.mark.unit
@pytest.mark.no_network
async def test_context_stage_commits_then_checkpoints_even_if_file_projection_needs_repair():
    store = _ContextStore(_window())
    updater = _Updater()
    projection = _FailingProjection()
    job = _job(store, updater, projection=projection)
    context = JobContext(user_name="ada", project_id="project-1")

    assert await job.should_run(context)
    result = await job.execute(context)

    assert result.success
    assert len(updater.calls) == 1
    assert len(store.commit_calls) == 1
    assert store.window.stage is SemanticWindowStage.COMPLETED
    assert store.window.context_revision_id == store.current_snapshot.revision_id
    assert projection.calls == 1


@pytest.mark.unit
@pytest.mark.no_network
async def test_scheduler_cadence_runs_context_sync_without_semantic_work():
    projection = _RecordingProjection()
    policy = _policy()

    async def capture_semantic_policy():
        return policy

    job = ProjectSemanticProcessor(
        _IdleAdmission(),
        _IdleStore(),
        object(),
        settings=IngestionSettings(semantic_window_tokens=1),
        capture_semantic_policy=capture_semantic_policy,
        context_updater=_NoopUpdater(),
        context_projection=projection,
        entity_builder=_UnexpectedBuilder(),
        relationship_extractor=_UnexpectedRelationships(),
        publish_committed_entity_ids=_publish_nothing,
    )
    scheduler = Scheduler("ada", "project-1")
    scheduler.register(job)

    await scheduler.start()
    try:
        await asyncio.wait_for(projection.called.wait(), timeout=1)
    finally:
        await scheduler.stop()

    assert projection.allow_user_edit is True
    assert projection.ingestion_policy is policy


@pytest.mark.unit
@pytest.mark.no_network
async def test_readiness_does_not_select_and_claim_uses_one_captured_policy():
    policy = _policy()
    policy_captures = 0

    class ClaimingAdmission:
        def update_settings(self, _settings):
            pass

        async def claim_next(self, **kwargs):
            self.kwargs = kwargs
            return None

    class NoActiveWindowStore:
        async def get_active_project_semantic_window(self, **_kwargs):
            return None

    async def capture_semantic_policy():
        nonlocal policy_captures
        policy_captures += 1
        return policy

    admission = ClaimingAdmission()
    job = ProjectSemanticProcessor(
        admission,
        NoActiveWindowStore(),
        object(),
        settings=IngestionSettings(semantic_window_tokens=1),
        capture_semantic_policy=capture_semantic_policy,
        context_updater=_NoopUpdater(),
        context_projection=_NoopProjection(),
        entity_builder=_UnexpectedBuilder(),
        relationship_extractor=_UnexpectedRelationships(),
        publish_committed_entity_ids=_publish_nothing,
    )

    context = JobContext(user_name="ada", project_id="project-1")

    assert await job.should_run(context) is False
    assert policy_captures == 0

    result = await job.execute(context)

    assert result.success
    assert policy_captures == 1
    assert admission.kwargs["ingestion_policy"] is policy
    assert admission.kwargs["domain"] is policy.domain


@pytest.mark.unit
@pytest.mark.no_network
async def test_projection_failure_does_not_block_new_semantic_admission():
    class RecordingAdmission(_IdleAdmission):
        def __init__(self):
            self.calls = 0

        async def claim_next(self, **_kwargs):
            self.calls += 1
            return None

    admission = RecordingAdmission()

    async def capture_policy():
        return _policy()

    job = ProjectSemanticProcessor(
        admission,
        _IdleStore(),
        object(),
        settings=IngestionSettings(semantic_window_tokens=1),
        capture_semantic_policy=capture_policy,
        context_updater=_NoopUpdater(),
        context_projection=_FailingProjection(),
        entity_builder=_UnexpectedBuilder(),
        relationship_extractor=_UnexpectedRelationships(),
        publish_committed_entity_ids=_publish_nothing,
    )

    result = await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert result.success is True
    assert result.summary == "No semantic window is due"
    assert admission.calls == 1


@pytest.mark.unit
@pytest.mark.no_network
async def test_unresolved_user_edit_blocks_new_semantic_admission():
    class UnexpectedAdmission(_IdleAdmission):
        async def claim_next(self, **_kwargs):
            raise AssertionError("blocked user steering must prevent admission")

    async def capture_policy():
        return _policy()

    job = ProjectSemanticProcessor(
        UnexpectedAdmission(),
        _IdleStore(),
        object(),
        settings=IngestionSettings(semantic_window_tokens=1),
        capture_semantic_policy=capture_policy,
        context_updater=_NoopUpdater(),
        context_projection=_BlockedUserEditProjection(),
        entity_builder=_UnexpectedBuilder(),
        relationship_extractor=_UnexpectedRelationships(),
        publish_committed_entity_ids=_publish_nothing,
    )

    result = await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert result.success is True
    assert "admission deferred" in result.summary


@pytest.mark.unit
@pytest.mark.no_network
async def test_successful_user_edit_retry_finishes_before_conversation_admission():
    human_window = _window().model_copy(
        update={
            "window_id": uuid4(),
            "origin": SemanticWindowOrigin.HUMAN_EDIT,
            "stage": SemanticWindowStage.KNOWLEDGE_COMMITTED,
            "source_token_count": 0,
            "token_estimator": "context-file",
        }
    )

    class Store(_IdleStore):
        def __init__(self):
            self.window = None

        async def get_active_project_semantic_window(self, **_kwargs):
            if (
                self.window is not None
                and self.window.stage is not SemanticWindowStage.COMPLETED
            ):
                return self.window
            return None

        async def get_project_semantic_window_committed_entity_ids(
            self, _window_id, **_kwargs
        ):
            return ()

        async def enrich_project_semantic_window_episodes(self, **_kwargs):
            return {"entities": 0, "relationships": 0}

        async def advance_project_semantic_window_stage(self, **kwargs):
            assert kwargs["window_id"] == str(human_window.window_id)
            self.window = self.window.model_copy(
                update={"stage": kwargs["next_stage"]}
            )
            return True

    class RecordingAdmission(_IdleAdmission):
        def __init__(self):
            self.calls = 0

        async def claim_next(self, **_kwargs):
            self.calls += 1
            return None

    async def capture_policy():
        return _policy()

    store = Store()
    admission = RecordingAdmission()
    projection = _RetryingUserEditProjection(store, human_window)
    job = ProjectSemanticProcessor(
        admission,
        store,
        object(),
        settings=IngestionSettings(semantic_window_tokens=1),
        capture_semantic_policy=capture_policy,
        context_updater=_NoopUpdater(),
        context_projection=projection,
        entity_builder=_UnexpectedBuilder(),
        relationship_extractor=_UnexpectedRelationships(),
        publish_committed_entity_ids=_publish_nothing,
    )
    context = JobContext(user_name="ada", project_id="project-1")

    blocked = await job.execute(context)
    imported = await job.execute(context)
    conversation = await job.execute(context)

    assert "admission deferred" in blocked.summary
    assert "finalization" in imported.summary
    assert conversation.summary == "No semantic window is due"
    assert admission.calls == 1
    assert store.window.stage is SemanticWindowStage.COMPLETED


@pytest.mark.unit
@pytest.mark.no_network
async def test_active_window_continues_when_context_user_edit_is_blocked():
    store = _ContextStore(_window())
    updater = _Updater()
    projection = _BlockedUserEditProjection()
    job = _job(store, updater, projection=projection)

    result = await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert result.success is True
    assert store.window.stage is SemanticWindowStage.COMPLETED
    assert len(store.commit_calls) == 1


@pytest.mark.unit
@pytest.mark.no_network
async def test_context_stage_resumes_a_durable_revision_without_recalling_the_llm():
    window = _window()
    committed = _snapshot(_block("Already durable."), window_id=window.window_id)
    store = _ContextStore(window, current_snapshot=committed, committed_snapshot=committed)
    updater = _Updater()
    job = _job(store, updater)

    result = await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert result.success
    assert updater.calls == []
    assert store.commit_calls == []
    assert store.advance_calls[0]["context_revision_id"] == str(committed.revision_id)
    assert store.window.stage is SemanticWindowStage.COMPLETED


@pytest.mark.unit
@pytest.mark.no_network
async def test_context_noop_records_the_current_revision_without_creating_a_child():
    current = _snapshot(
        _block("Current Context is already sufficient."), window_id=uuid4()
    )
    store = _ContextStore(_window(), current_snapshot=current)
    updater = _NoopUpdater()
    job = _job(store, updater)

    result = await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert result.success
    assert len(updater.calls) == 1
    assert store.commit_calls == []
    assert store.advance_calls[0]["context_revision_id"] == str(current.revision_id)
    assert store.window.stage is SemanticWindowStage.COMPLETED


@pytest.mark.unit
@pytest.mark.no_network
async def test_context_noop_rebases_revision_when_window_domain_version_changes():
    current = _snapshot(
        _block("Current Context is already sufficient."), window_id=uuid4()
    )
    new_domain = _domain(version=2)
    store = _ContextStore(_window(new_domain), current_snapshot=current)
    updater = _NoopUpdater()
    job = _job(store, updater, policy=_policy(new_domain))

    result = await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert result.success
    assert len(updater.calls) == 1
    assert len(store.commit_calls) == 1
    commit = store.commit_calls[0]
    assert commit["expected_parent_revision_id"] == str(current.revision_id)
    assert commit["domain_version"] == 2
    assert commit["materialization"].blocks == tuple(current.blocks)
    assert commit["materialization"].impacted_block_ids == frozenset()
    assert store.current_snapshot.domain_version == 2
    assert store.window.context_revision_id == store.current_snapshot.revision_id
    assert store.window.stage is SemanticWindowStage.COMPLETED


@pytest.mark.unit
@pytest.mark.no_network
async def test_first_context_noop_commits_an_explicit_empty_revision_for_the_checkpoint():
    store = _ContextStore(_window())
    updater = _NoopUpdater()
    job = _job(store, updater)

    result = await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert result.success
    assert len(store.commit_calls) == 1
    assert store.commit_calls[0]["materialization"].blocks == ()
    assert store.window.context_revision_id == store.current_snapshot.revision_id


@pytest.mark.unit
@pytest.mark.no_network
async def test_stale_parent_conflict_retries_with_the_same_window_evidence_and_reloaded_context():
    now = [1_000]
    store = _ContextStore(_window())
    store.fail_commit_once = True
    store.external_snapshot_on_conflict = _snapshot(_block("Concurrent Context revision."))
    updater = _Updater()
    job = _job(store, updater, now_ms=lambda: now[0])
    context = JobContext(user_name="ada", project_id="project-1")

    first = await job.execute(context)

    assert not first.success
    assert store.failures[0]["failure_stage"] == "context_update"
    assert store.window.stage is SemanticWindowStage.CLAIMED
    assert updater.calls[0]["messages"][0]["message_id"] == 1

    now[0] = 31_000
    second = await job.execute(context)

    assert second.success
    assert len(updater.calls) == 2
    assert updater.calls[1]["snapshot"].blocks[0].markdown == "Concurrent Context revision."
    assert store.window.stage is SemanticWindowStage.COMPLETED


class _RaisingUpdater(_Updater):
    def __init__(self, error):
        super().__init__()
        self.error = error

    async def update(self, **kwargs):
        self.calls.append(kwargs)
        raise self.error


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("error", "consumes_attempt", "retry_delay_ms"),
    [
        (LLMProviderError("provider down", transient=True), False, 300_000),
        (LLMBudgetExceededError("spending cap reached"), False, 300_000),
        (LLMProviderError("context too long"), True, 30_000),
        (ValueError("invalid model output"), True, 30_000),
    ],
)
async def test_only_non_transient_failures_consume_window_attempts(
    error, consumes_attempt, retry_delay_ms
):
    store = _ContextStore(_window())
    job = _job(store, _RaisingUpdater(error), now_ms=lambda: 1_000)

    result = await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert not result.success
    failure = store.failures[0]
    assert failure.get("consume_attempt", True) is consumes_attempt
    assert failure["next_retry_at_ms"] == 1_000 + retry_delay_ms
    assert store.window.attempt_count == (1 if consumes_attempt else 0)


class _ExchangeStore(_ContextStore):
    def __init__(self, window):
        super().__init__(window)
        self.written = []

    async def get_exchanges_without_embeddings(self, **_kwargs):
        return [{
            "user_message_id": 7, "session_id": "session-1",
            "user_content": "Which queue?", "assistant_content": "The durable one.",
        }]

    async def write_exchange_embeddings(self, *, project_id, rows):
        self.written.append((project_id, rows))
        return len(rows)


class _Embedder:
    def __init__(self, *, fail=False):
        self.fail = fail
        self.texts = []

    def split_for_embedding(self, text):
        return [text]

    async def encode(self, texts):
        if self.fail:
            raise RuntimeError("embedding model unavailable")
        self.texts.extend(texts)
        return [[0.5] * 768 for _ in texts]


@pytest.mark.unit
@pytest.mark.no_network
async def test_closed_exchanges_get_search_vectors_before_window_work():
    store = _ExchangeStore(_window())
    embedder = _Embedder()
    job = _job(store, _Updater(), exchange_embedding_service=embedder)

    result = await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert result.success
    assert embedder.texts == ["USER: Which queue?\n\nASSISTANT: The durable one."]
    project_id, rows = store.written[0]
    assert project_id == "project-1"
    assert rows[0]["user_message_id"] == 7 and len(rows[0]["embedding"]) == 768


@pytest.mark.unit
@pytest.mark.no_network
async def test_exchange_embedding_failure_never_blocks_semantic_windows():
    store = _ExchangeStore(_window())
    job = _job(store, _Updater(), exchange_embedding_service=_Embedder(fail=True))

    result = await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert result.success
    assert store.written == []
    assert store.window.stage is SemanticWindowStage.COMPLETED


@pytest.mark.unit
@pytest.mark.no_network
async def test_save_now_flushes_admission_until_nothing_is_left():
    class RecordingAdmission(_IdleAdmission):
        def __init__(self):
            self.flushes = []

        async def claim_next(self, **kwargs):
            self.flushes.append(kwargs["force_flush"])
            return None

    admission = RecordingAdmission()

    async def capture_policy():
        return _policy()

    job = ProjectSemanticProcessor(
        admission,
        _IdleStore(),
        object(),
        settings=IngestionSettings(semantic_window_tokens=1),
        capture_semantic_policy=capture_policy,
        context_updater=_NoopUpdater(),
        context_projection=_RecordingProjection(),
        entity_builder=_UnexpectedBuilder(),
        relationship_extractor=_UnexpectedRelationships(),
        publish_committed_entity_ids=_publish_nothing,
    )
    context = JobContext(user_name="ada", project_id="project-1")

    await job.execute(context)
    job.request_flush()
    await job.execute(context)
    # Nothing was left to claim, so the request is spent.
    await job.execute(context)

    assert admission.flushes == [False, True, False]


@pytest.mark.unit
@pytest.mark.no_network
async def test_flush_requested_during_an_unflushed_claim_is_kept():
    class MidClaimFlushAdmission(_IdleAdmission):
        def __init__(self):
            self.flushes = []
            self.job = None

        async def claim_next(self, **kwargs):
            self.flushes.append(kwargs["force_flush"])
            if len(self.flushes) == 1:
                self.job.request_flush()
            return None

    admission = MidClaimFlushAdmission()

    async def capture_policy():
        return _policy()

    job = ProjectSemanticProcessor(
        admission,
        _IdleStore(),
        object(),
        settings=IngestionSettings(semantic_window_tokens=1),
        capture_semantic_policy=capture_policy,
        context_updater=_NoopUpdater(),
        context_projection=_RecordingProjection(),
        entity_builder=_UnexpectedBuilder(),
        relationship_extractor=_UnexpectedRelationships(),
        publish_committed_entity_ids=_publish_nothing,
    )
    admission.job = job
    context = JobContext(user_name="ada", project_id="project-1")

    await job.execute(context)
    assert job.flush_pending
    await job.execute(context)

    assert admission.flushes == [False, True]
    assert not job.flush_pending


@pytest.mark.unit
@pytest.mark.no_network
async def test_context_stage_reads_earlier_episodes_oldest_first_without_this_windows():
    store = _ContextStore(_window())
    store.window_episodes = [SimpleNamespace(episode_id="now", summary="now", messages=[])]
    store.recent_episodes = [
        EpisodeCard(episode_id=episode_id, project_id="project-1", summary=episode_id)
        for episode_id in ("now", "third", "second", "first")
    ]
    updater = _Updater()
    job = _job(store, updater)
    job.update_settings(
        IngestionSettings(semantic_window_tokens=1, context={"earlier_episodes": 2})
    )

    assert (await job.execute(JobContext(user_name="ada", project_id="project-1"))).success

    call = updater.calls[0]
    assert [episode.summary for episode in call["earlier_episodes"]] == ["second", "third"]
    assert call["budget_tokens"] == 40_000


class _Maintainer:
    count_tokens = None

    def __init__(self, *, fail=False):
        self.builds = []
        self.fail = fail

    async def maintain(self, *, user_name, build):
        self.builds.append(build)
        if self.fail:
            raise RuntimeError("maintainer model unavailable")
        return ContextMaintenanceResult(
            materialization=apply_context_edits(
                build.snapshot,
                [ContextReplace(
                    section_key="current_state", target={"handle": "C1"},
                    markdown="Old fact, short.",
                )],
                build.domain,
                project_id="project-1",
            ),
            summary="Compressed an old fact",
        )


def _maintenance_case(*, every, episodes_since=0, fail=False):
    old = _block("An old fact that nobody has touched in a long while.")
    store = _ContextStore(_window(), current_snapshot=_snapshot(old))
    store.window_episodes = [SimpleNamespace(episode_id="now", summary="now", messages=[])]
    store.maintenance_state = ContextMaintenanceState(episodes_since, {old.block_id: 9})
    maintainer = _Maintainer(fail=fail)
    job = _job(store, _Updater(), maintainer=maintainer)
    job.update_settings(IngestionSettings(
        semantic_window_tokens=1, context={"maintain_every_episodes": every},
    ))
    return store, maintainer, job, old


@pytest.mark.unit
@pytest.mark.no_network
async def test_maintainer_runs_once_enough_episodes_pass_and_shares_the_revision():
    store, maintainer, job, old = _maintenance_case(every=12, episodes_since=11)

    assert (await job.execute(JobContext(user_name="ada", project_id="project-1"))).success

    build = maintainer.builds[0]
    # The window's own Episode ages every block it did not write.
    assert build.ages[old.block_id] == 10
    assert [build.ages[b.block_id] for b in build.snapshot.blocks if b is not old] == [0]
    commit = store.commit_calls[0]
    assert commit["maintained"] is True
    assert [b.markdown for b in commit["materialization"].blocks] == [
        "Old fact, short.", "The Context stage is active.",
    ]


@pytest.mark.unit
@pytest.mark.no_network
async def test_maintainer_waits_until_it_is_due():
    store, maintainer, job, _ = _maintenance_case(every=12, episodes_since=10)

    assert (await job.execute(JobContext(user_name="ada", project_id="project-1"))).success

    assert maintainer.builds == []
    assert store.commit_calls[0]["maintained"] is False


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_failed_maintainer_is_skipped_and_the_update_still_commits():
    store, maintainer, job, _ = _maintenance_case(every=1, fail=True)

    assert (await job.execute(JobContext(user_name="ada", project_id="project-1"))).success

    assert len(maintainer.builds) == 1
    assert store.commit_calls[0]["maintained"] is False
    assert len(store.commit_calls[0]["materialization"].blocks) == 2


class _ForgetStore:
    """No window is open; a forget made outside a chat left work behind."""

    def __init__(self, work):
        self.work = work
        self.work_reads = 0
        self.completed = 0
        self.active = None

    async def get_active_project_semantic_window(self, **_kwargs):
        return self.active

    async def get_forget_cleanup_work(self, **_kwargs):
        self.work_reads += 1
        return self.work

    async def get_episodes_with_forgotten_sources(self, **_kwargs):
        return []

    async def get_notes_with_forgotten_support(self, **_kwargs):
        return []

    async def forget_graph(self, **_kwargs):
        return []

    async def complete_forget_cleanup(self, **_kwargs):
        self.completed += 1


class _ForgettingProjection(_NoopProjection):
    def __init__(self, *, fail=False):
        self.removed = []
        self.fail = fail

    async def remove_forgotten_blocks(self, **kwargs):
        if self.fail:
            raise RuntimeError("Context is busy")
        self.removed.append(kwargs["block_ids"])


class _CountingAdmission(_IdleAdmission):
    def __init__(self):
        self.claims = 0

    async def claim_next(self, **_kwargs):
        self.claims += 1
        return None


def _forget_job(store, projection, admission, clock):
    async def capture_semantic_policy():
        return _policy()

    return ProjectSemanticProcessor(
        admission,
        store,
        object(),
        settings=IngestionSettings(semantic_window_tokens=1),
        capture_semantic_policy=capture_semantic_policy,
        context_updater=_NoopUpdater(),
        context_projection=projection,
        entity_builder=_UnexpectedBuilder(),
        relationship_extractor=_UnexpectedRelationships(),
        publish_committed_entity_ids=_publish_nothing,
        now_ms=lambda: clock[0],
    )


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_forget_outside_a_chat_is_finished_before_new_conversation():
    block = uuid4()
    store = _ForgetStore({"block_ids": [block], "pending": True})
    projection = _ForgettingProjection()
    admission = _CountingAdmission()
    job = _forget_job(store, projection, admission, [1_000])

    result = await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert projection.removed == [frozenset({block})]
    assert store.completed == 1
    # Conversation is still saved in the same run.
    assert admission.claims == 1 and result.success


@pytest.mark.unit
@pytest.mark.no_network
async def test_with_nothing_left_to_forget_the_run_only_claims_conversation():
    store = _ForgetStore({"block_ids": [], "pending": False})
    projection = _ForgettingProjection()
    admission = _CountingAdmission()
    job = _forget_job(store, projection, admission, [1_000])

    await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert projection.removed == [] and store.completed == 0
    assert admission.claims == 1


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_failed_forget_cleanup_backs_off_without_holding_back_conversation():
    store = _ForgetStore({"block_ids": [uuid4()], "pending": True})
    projection = _ForgettingProjection(fail=True)
    admission = _CountingAdmission()
    clock = [1_000]
    job = _forget_job(store, projection, admission, clock)
    context = JobContext(user_name="ada", project_id="project-1")

    await job.execute(context)
    assert store.work_reads == 1 and store.completed == 0
    assert admission.claims == 1

    # Within the 30-second backoff the cleanup is not tried again.
    clock[0] += 29_000
    await job.execute(context)
    assert store.work_reads == 1 and admission.claims == 2

    # After it, the cleanup runs, and a success resets the backoff.
    clock[0] += 2_000
    projection.fail = False
    await job.execute(context)
    assert store.work_reads == 2 and store.completed == 1
    assert job._forget_failures == 0


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_chat_forget_with_no_context_left_still_rewrites_episodes():
    store = _ForgetStore({"block_ids": [], "pending": True})
    projection = _ForgettingProjection()
    admission = _CountingAdmission()
    job = _forget_job(store, projection, admission, [1_000])

    await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert projection.removed == [] and store.completed == 1
    assert admission.claims == 1


class _WindowOpeningProjection(_ForgettingProjection):
    """Removing blocks commits a Context revision in its own window."""

    def __init__(self, store):
        super().__init__()
        self.store = store

    async def remove_forgotten_blocks(self, **kwargs):
        await super().remove_forgotten_blocks(**kwargs)
        self.store.active = object()


@pytest.mark.unit
@pytest.mark.no_network
async def test_the_window_removing_forgotten_blocks_finishes_before_any_claim():
    store = _ForgetStore({"block_ids": [uuid4()], "pending": True})
    projection = _WindowOpeningProjection(store)
    admission = _CountingAdmission()
    job = _forget_job(store, projection, admission, [1_000])
    drained = []
    finished = JobResult(success=True, summary="forget revision committed")

    async def drain(window, ctx):
        drained.append(window)
        return finished

    job._drain_window = drain

    result = await job.execute(JobContext(user_name="ada", project_id="project-1"))

    assert result is finished
    assert drained == [store.active]
    assert admission.claims == 0
