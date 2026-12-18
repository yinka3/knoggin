from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from common.schema.settings import SearchSettings
from core.agent.agent_manager import AgentManager
from core.community.aac_store import AACStore
from core.community.read_context import AACReadContext
from core.community.runtime import AACAdmission, AACAdmissionOutcome, AACRuntime
from core.community.seeding import SeedDecision
from core.community.token_budget import AACTokenBudget
from tests.fixtures.fakes import FakeResources


def _provider(*, enabled: bool = True):
    community = SimpleNamespace(
        enabled=enabled,
        interval_minutes=30,
        token_budget=100,
    )
    config = SimpleNamespace(
        search=SimpleNamespace(model_dump=lambda: {}),
        developer_settings=SimpleNamespace(
            search=SearchSettings(),
            community=community,
        ),
    )
    return SimpleNamespace(get=staticmethod(lambda: SimpleNamespace(config=config)))


class ConfigBus:
    def __init__(self, *, enabled: bool) -> None:
        self.community = SimpleNamespace(
            enabled=enabled,
            interval_minutes=30,
            token_budget=100,
        )
        self.config = SimpleNamespace(
            search=SimpleNamespace(model_dump=lambda: {}),
            developer_settings=SimpleNamespace(
                search=SearchSettings(),
                community=self.community,
            ),
        )
        self.callback = None

    def get(self):
        return self

    def subscribe(self, callback, _path):
        self.callback = callback
        callback(self.community)

        def unsubscribe():
            self.callback = None

        return unsubscribe

    def set_enabled(self, enabled: bool) -> None:
        self.community.enabled = enabled
        if self.callback is not None:
            self.callback(self.community)


class FakeSeeder:
    def __init__(self, decision):
        self.decision = decision
        self.budgets = []

    async def decide(self, *, budget):
        self.budgets.append(budget)
        return self.decision


@pytest.mark.runtime
@pytest.mark.no_network
async def test_aac_search_policy_changes_only_on_context_refresh():
    resources = FakeResources()
    config = ConfigBus(enabled=False)
    config.config.developer_settings.search = SearchSettings(default_entity_limit=3)

    def forbid_web_settings():
        raise AssertionError("Internal retrieval must not consume web settings")

    config.config.search.model_dump = forbid_web_settings
    # More name matches than any limit: the search trims to the limit.
    resources.knowledge_store.search_entity = AsyncMock(return_value=[
        {"entity_id": entity_id, "canonical_name": "E", "aliases": []}
        for entity_id in range(1, 31)
    ])
    resources.knowledge_store.entity_salience = AsyncMock(return_value={})
    runtime = await AACRuntime.create(
        user_name="ada", resources=resources,
        agent_manager=AgentManager(resources, user_name="ada"),
        config_provider=config,
    )
    previous = runtime.read_context
    config.config.developer_settings.search.default_entity_limit = 7
    assert len(await previous.knowledge_retrieval.search_entities("query")) == 3

    await runtime._refresh_read_context()
    assert runtime.read_context is not previous
    assert len(await runtime.read_context.knowledge_retrieval.search_entities("query")) == 7
    assert len(await previous.knowledge_retrieval.search_entities("query")) == 3


@pytest.mark.runtime
@pytest.mark.no_network
async def test_repeated_start_does_not_interrupt_owned_discussion():
    resources = FakeResources()
    manager = AgentManager(resources, user_name="ada")
    context = await AACReadContext.create(
        user_name="ada", postgres=resources.postgres,
        knowledge_store=resources.knowledge_store,
        embedding_service=resources.embedding,
    )
    runtime = AACRuntime(
        user_name="ada", resources=resources, agent_manager=manager,
        read_context=context, store=AACStore(resources.postgres),
        config_provider=_provider(enabled=False),
    )
    calls = 0

    async def interrupt(**_):
        nonlocal calls
        calls += 1

    runtime.store.interrupt_active_discussions = interrupt
    await runtime.start()
    first = runtime._opportunity_task
    await runtime.start()
    assert calls == 1
    assert runtime._opportunity_task is first
    await runtime.shutdown()


@pytest.mark.runtime
@pytest.mark.no_network
async def test_shutdown_waits_for_cancelled_admission_write_to_publish():
    resources = FakeResources()
    manager = AgentManager(resources, user_name="ada")
    agent = await manager.create_agent("Researcher", "Careful")
    await manager.set_aac_enabled(agent.id, True)
    context = await AACReadContext.create(
        user_name="ada", postgres=resources.postgres,
        knowledge_store=resources.knowledge_store,
        embedding_service=resources.embedding,
    )
    runtime = AACRuntime(
        user_name="ada", resources=resources, agent_manager=manager,
        read_context=context, store=AACStore(resources.postgres),
        config_provider=_provider(), seeder=FakeSeeder(SeedDecision("START", "Topic")),
    )
    entered, release, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def write(**_):
        entered.set()
        await release.wait()

    async def discussion(**_):
        finished.set()

    runtime.store.create_discussion = write
    runtime._run_discussion = discussion
    admission = asyncio.create_task(runtime.trigger_discussion())
    await entered.wait()
    admission.cancel()
    shutdown = asyncio.create_task(runtime.shutdown())
    await asyncio.sleep(0)
    assert not shutdown.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await admission
    await shutdown
    assert finished.is_set()
    assert runtime._discussion_task is None or runtime._discussion_task.done()


@pytest.mark.runtime
@pytest.mark.no_network
async def test_shutdown_during_seeding_does_not_persist_discussion():
    resources = FakeResources()
    manager = AgentManager(resources, user_name="ada")
    agent = await manager.create_agent("Researcher", "Careful")
    await manager.set_aac_enabled(agent.id, True)
    context = await AACReadContext.create(
        user_name="ada", postgres=resources.postgres,
        knowledge_store=resources.knowledge_store,
        embedding_service=resources.embedding,
    )
    runtime = AACRuntime(
        user_name="ada", resources=resources, agent_manager=manager,
        read_context=context, store=AACStore(resources.postgres), config_provider=_provider(),
        seeder=FakeSeeder(SeedDecision("START", "Topic")),
    )
    entered, release = asyncio.Event(), asyncio.Event()

    async def decide(*, budget):
        entered.set()
        await release.wait()
        return SeedDecision("START", "Topic")

    runtime.seeder.decide = decide
    write = runtime.store.create_discussion = AsyncMock()
    admission = asyncio.create_task(runtime.trigger_discussion())
    await entered.wait()
    shutdown = asyncio.create_task(runtime.shutdown())
    release.set()
    assert (await admission).reason == "shutting_down"
    await shutdown
    write.assert_not_awaited()


@pytest.mark.runtime
@pytest.mark.no_network
async def test_aac_runtime_owns_local_discussion_admission_and_stop():
    resources = FakeResources()
    manager = AgentManager(resources, user_name="ada")
    agent = await manager.create_agent("Researcher", "Careful")
    await manager.set_aac_enabled(agent.id, True)
    context = await AACReadContext.create(
        user_name="ada",
        postgres=resources.postgres,
        knowledge_store=resources.knowledge_store,
        embedding_service=resources.embedding,
    )
    seeder = FakeSeeder(SeedDecision("START", "Compare evidence"))
    runtime = AACRuntime(
        user_name="ada",
        resources=resources,
        agent_manager=manager,
        read_context=context,
        store=AACStore(resources.postgres),
        config_provider=_provider(),
        seeder=seeder,
    )

    async def finish_discussion(**_kwargs):
        await asyncio.sleep(0)

    runtime._run_discussion = finish_discussion
    admission = await runtime.trigger_discussion()

    assert admission.outcome is AACAdmissionOutcome.STARTED
    assert admission.discussion_id == runtime.active_discussion_id
    assert seeder.budgets[0].token_budget == 100
    assert await runtime.request_stop() is True
    await runtime.shutdown()


@pytest.mark.runtime
@pytest.mark.no_network
async def test_aac_runtime_skips_without_enabled_participants():
    resources = FakeResources()
    manager = AgentManager(resources, user_name="ada")
    context = await AACReadContext.create(
        user_name="ada",
        postgres=resources.postgres,
        knowledge_store=resources.knowledge_store,
        embedding_service=resources.embedding,
    )
    runtime = AACRuntime(
        user_name="ada",
        resources=resources,
        agent_manager=manager,
        read_context=context,
        store=AACStore(resources.postgres),
        config_provider=_provider(),
        seeder=FakeSeeder(SeedDecision("START", "Unused")),
    )

    admission = await runtime.trigger_discussion()

    assert admission.outcome is AACAdmissionOutcome.SKIPPED
    assert admission.reason == "no_enabled_agents"


@pytest.mark.runtime
@pytest.mark.no_network
async def test_aac_runtime_reconciles_durable_participation_and_records_events():
    resources = FakeResources()
    manager = AgentManager(resources, user_name="ada")
    first = await manager.create_agent("Researcher", "Careful")
    second = await manager.create_agent("Critic", "Skeptical")
    await manager.set_aac_enabled(first.id, True)
    context = await AACReadContext.create(
        user_name="ada",
        postgres=resources.postgres,
        knowledge_store=resources.knowledge_store,
        embedding_service=resources.embedding,
    )
    runtime = AACRuntime(
        user_name="ada",
        resources=resources,
        agent_manager=manager,
        read_context=context,
        store=AACStore(resources.postgres),
        config_provider=_provider(),
        seeder=FakeSeeder(SeedDecision("SKIP")),
    )
    runtime._discussion_id = "discussion-1"
    runtime._participants = [first.id]

    promoted = await runtime.set_participation(second.id, True)
    assert promoted is not None
    assert runtime._participants == sorted([first.id, second.id])

    removed = await runtime.set_participation(first.id, False)
    assert removed is not None
    assert runtime._participants == [second.id]

    timeline_writes = [
        params
        for kind, query, params in resources.postgres.calls
        if kind == "execute" and "INSERT INTO public.aac_timeline" in query
    ]
    assert [write["content"] for write in timeline_writes] == [
        f"Agent {second.id} joined the discussion.",
        f"Agent {first.id} left the discussion.",
    ]


@pytest.mark.runtime
@pytest.mark.no_network
async def test_aac_runtime_ignores_stop_when_no_discussion_is_active():
    resources = FakeResources()
    manager = AgentManager(resources, user_name="ada")
    context = await AACReadContext.create(
        user_name="ada",
        postgres=resources.postgres,
        knowledge_store=resources.knowledge_store,
        embedding_service=resources.embedding,
    )
    runtime = AACRuntime(
        user_name="ada",
        resources=resources,
        agent_manager=manager,
        read_context=context,
        store=AACStore(resources.postgres),
        config_provider=_provider(),
        seeder=FakeSeeder(SeedDecision("SKIP")),
    )

    assert await runtime.request_stop() is False
    assert runtime._discussion_stop_event.is_set() is False


@pytest.mark.runtime
@pytest.mark.no_network
async def test_aac_runtime_persists_terminal_end_reason_and_user_stop_event():
    resources = FakeResources()
    manager = AgentManager(resources, user_name="ada")
    context = await AACReadContext.create(
        user_name="ada",
        postgres=resources.postgres,
        knowledge_store=resources.knowledge_store,
        embedding_service=resources.embedding,
    )
    runtime = AACRuntime(
        user_name="ada",
        resources=resources,
        agent_manager=manager,
        read_context=context,
        store=AACStore(resources.postgres),
        config_provider=_provider(),
        seeder=FakeSeeder(SeedDecision("SKIP")),
    )
    runtime._discussion_id = "discussion-1"
    task = asyncio.create_task(
        runtime._run_discussion(
            discussion_id="discussion-1",
            topic="Review evidence",
            participants=[],
            budget=AACTokenBudget(0),
        )
    )
    runtime._discussion_task = task

    assert await runtime.request_stop() is True
    await task

    timeline_writes = [
        params
        for kind, query, params in resources.postgres.calls
        if kind == "execute" and "INSERT INTO public.aac_timeline" in query
    ]
    finish_params = next(
        params
        for kind, query, params in resources.postgres.calls
        if kind == "execute" and "UPDATE public.aac_discussions" in query
    )
    assert "Discussion stopped by user." in [item["content"] for item in timeline_writes]
    assert finish_params["status"] == "stopped"
    assert finish_params["end_reason"] == "user_stopped"


@pytest.mark.runtime
@pytest.mark.no_network
async def test_aac_runtime_wakes_when_community_is_enabled_after_startup():
    resources = FakeResources()
    manager = AgentManager(resources, user_name="ada")
    context = await AACReadContext.create(
        user_name="ada",
        postgres=resources.postgres,
        knowledge_store=resources.knowledge_store,
        embedding_service=resources.embedding,
    )
    config = ConfigBus(enabled=False)
    runtime = AACRuntime(
        user_name="ada",
        resources=resources,
        agent_manager=manager,
        read_context=context,
        store=AACStore(resources.postgres),
        config_provider=config,
        seeder=FakeSeeder(SeedDecision("SKIP")),
    )
    admitted = asyncio.Event()

    async def trigger() -> AACAdmission:
        admitted.set()
        return AACAdmission(AACAdmissionOutcome.SKIPPED, "no_seed")

    runtime.trigger_discussion = trigger
    await runtime.start()
    await asyncio.sleep(0)
    assert admitted.is_set() is False

    config.set_enabled(True)
    await asyncio.wait_for(admitted.wait(), timeout=0.5)
    await runtime.shutdown()


@pytest.mark.runtime
@pytest.mark.no_network
async def test_aac_runtime_refreshes_project_read_scope_before_admission():
    resources = FakeResources()
    resources.postgres.upsert_project("existing")
    manager = AgentManager(resources, user_name="ada")
    agent = await manager.create_agent("Researcher", "Careful")
    await manager.set_aac_enabled(agent.id, True)
    context = await AACReadContext.create(
        user_name="ada",
        postgres=resources.postgres,
        knowledge_store=resources.knowledge_store,
        embedding_service=resources.embedding,
    )
    runtime = AACRuntime(
        user_name="ada",
        resources=resources,
        agent_manager=manager,
        read_context=context,
        store=AACStore(resources.postgres),
        config_provider=_provider(),
        seeder=FakeSeeder(SeedDecision("SKIP")),
    )
    resources.postgres.upsert_project("created-after-runtime")

    admission = await runtime.trigger_discussion()

    assert admission.reason == "no_seed"
    assert runtime.read_context.readable_project_ids == (
        "__identity__",
        "created-after-runtime",
        "existing",
    )


@pytest.mark.runtime
@pytest.mark.no_network
async def test_private_specialists_cannot_publish_or_spawn_without_promotion(monkeypatch):
    resources = FakeResources()
    manager = AgentManager(resources, user_name="ada")
    parent = await manager.create_agent("Parent", "Careful")
    specialist = await manager.create_specialist(
        parent_id=parent.id,
        name="Evidence checker",
        persona={
            "attention_bias": "evidence",
            "reasoning_style": "careful",
            "social_temperament": "curious",
            "communication_signature": "concise",
            "productive_flaw": "overchecks",
        },
    )
    context = await AACReadContext.create(
        user_name="ada",
        postgres=resources.postgres,
        knowledge_store=resources.knowledge_store,
        embedding_service=resources.embedding,
    )
    runtime = AACRuntime(
        user_name="ada",
        resources=resources,
        agent_manager=manager,
        read_context=context,
        store=AACStore(resources.postgres),
        config_provider=_provider(),
        seeder=FakeSeeder(SeedDecision("SKIP")),
    )
    captured = {}

    class CapturingExecutor:
        def __init__(self, run, *_args, **_kwargs):
            captured["run"] = run

        async def execute(self):
            yield {"event": "response", "data": {"content": "Checked dates."}}

    monkeypatch.setattr("core.community.runtime.AgentExecutor", CapturingExecutor)

    result = await runtime._specialist_runner(
        discussion_id="discussion-1",
        topic="Check conflicting dates",
        budget=AACTokenBudget(100),
    )(specialist, "Which source is newer?")

    visible_tools = {
        schema["function"]["name"] for schema in captured["run"].tool_runtime.schemas
    }
    assert result == "Checked dates."
    assert captured["run"].is_community is False
    assert {"save_community_insight", "vote_community_insight", "remove_community_insight_vote", "spawn_community_specialist", "consult_community_specialist"}.isdisjoint(visible_tools)
    assert {"search_project_documents", "search_community_insights", "edit_agent_brain"}.issubset(visible_tools)


@pytest.mark.runtime
@pytest.mark.no_network
@pytest.mark.parametrize("empty_tools", [False, True])
async def test_aac_participants_cannot_reexpose_project_tools_from_agent_settings(
    monkeypatch, empty_tools,
):
    resources = FakeResources()
    manager = AgentManager(resources, user_name="ada")
    agent = await manager.create_agent(
        "Researcher",
        "Careful",
        enabled_tools=[] if empty_tools else [
            "search_project_documents",
            "create_project_file",
            "update_project_file",
            "append_project_file",
        ],
    )
    context = await AACReadContext.create(
        user_name="ada",
        postgres=resources.postgres,
        knowledge_store=resources.knowledge_store,
        embedding_service=resources.embedding,
    )
    runtime = AACRuntime(
        user_name="ada",
        resources=resources,
        agent_manager=manager,
        read_context=context,
        store=AACStore(resources.postgres),
        config_provider=_provider(),
        seeder=FakeSeeder(SeedDecision("SKIP")),
    )
    captured = {}

    class CapturingExecutor:
        def __init__(self, run, *_args, **_kwargs):
            captured["run"] = run

        async def execute(self):
            yield {"event": "response", "data": {"content": "Reviewed."}}

    monkeypatch.setattr("core.community.runtime.AgentExecutor", CapturingExecutor)

    await runtime._agent_turn(
        discussion_id="discussion-1",
        topic="Review evidence",
        agent=agent,
        history=[],
        participants=[agent.id],
        budget=AACTokenBudget(100),
    )

    visible_tools = {
        schema["function"]["name"] for schema in captured["run"].tool_runtime.schemas
    }
    if empty_tools:
        assert visible_tools == {"submit_answer", "request_clarification", "set_research_plan"}
    else:
        assert "search_project_documents" in visible_tools
    assert {
        "create_project_file",
        "update_project_file",
        "append_project_file",
    }.isdisjoint(visible_tools)


@pytest.mark.runtime
@pytest.mark.no_network
async def test_shutdown_does_not_wait_for_a_slow_seeder_answer():
    resources = FakeResources()
    manager = AgentManager(resources, user_name="ada")
    agent = await manager.create_agent("Researcher", "Careful")
    await manager.set_aac_enabled(agent.id, True)
    context = await AACReadContext.create(
        user_name="ada", postgres=resources.postgres,
        knowledge_store=resources.knowledge_store,
        embedding_service=resources.embedding,
    )
    runtime = AACRuntime(
        user_name="ada", resources=resources, agent_manager=manager,
        read_context=context, store=AACStore(resources.postgres), config_provider=_provider(),
        seeder=FakeSeeder(SeedDecision("START", "Topic")),
    )
    entered, cancelled = asyncio.Event(), asyncio.Event()

    async def never_answers(*, budget):
        entered.set()
        try:
            await asyncio.Event().wait()  # a model call that does not return
        except asyncio.CancelledError:
            cancelled.set()
            raise

    runtime.seeder.decide = never_answers
    admission = asyncio.create_task(runtime.trigger_discussion())
    await entered.wait()

    await asyncio.wait_for(runtime.shutdown(), 2)  # no release needed

    assert (await admission).reason == "shutting_down"
    assert cancelled.is_set()
