import pytest

from common.schema.agent.tool_contracts import TOOL_SCHEMAS
from common.schema.agent.tool_names import ALWAYS_SHOWN_TOOL_NAMES
from common.schema.jev import (
    JevPolicy,
    JevResponse,
    JevResult,
    JevSettings,
    JevUsage,
    NoulAnswer,
)
from common.schema.settings import ToolSettings
from core.agent.tool_preload import TOOL_GROUPS, choose_tool_preload
from tests.unit.core.agent.test_orchestrator import FakeConfig, FakeExecutor
from tests.unit.core.agent.test_run_settings_choice import (  # noqa: F401 (fixture)
    context,
    jev_orchestrator,
    run_events,
)

pytestmark = pytest.mark.no_network

_ALL = {
    schema["function"]["name"]
    for schema in (TOOL_SCHEMAS.values() if isinstance(TOOL_SCHEMAS, dict) else TOOL_SCHEMAS)
}


class FakeJev:
    """Answers each group's question with the given likelihood (default 0.1)."""

    def __init__(self, scores=None, *, outcome="available"):
        self.scores = scores or {}
        self.outcome = outcome
        self.requests = []

    async def evaluate(self, *, state, questions, capability, policy, work_budget):
        assert capability == "tool_preload"
        assert work_budget.take()
        self.requests.append({"state": state, "questions": set(questions)})
        if self.outcome != "available":
            return JevResult(outcome="unavailable", reason=self.outcome)
        answers = {
            key: NoulAnswer(type="noul", noul=self.scores.get(key, 0.1)) for key in questions
        }
        return JevResult(outcome="available", response=JevResponse(
            model="jev", answers=answers, usage=JevUsage(input_tokens=1, output_tokens=1),
        ))


def policy(mode="active", **updates):
    return JevPolicy(tool_preload_mode=mode, **updates)


def test_every_listed_tool_is_in_one_group():
    listed = _ALL - ALWAYS_SHOWN_TOOL_NAMES
    grouped = [name for _, tools in TOOL_GROUPS.values() for name in tools]
    assert sorted(grouped) == sorted(set(grouped)), "a tool is in two groups"
    assert listed - set(grouped) == set(), "a new listed tool needs a group"
    assert set(grouped) - _ALL == set(), "a group names a tool that does not exist"


async def test_disabled_asks_nothing():
    jev = FakeJev()
    assert await choose_tool_preload(jev, policy("disabled"), "move the file", _ALL) is None
    assert jev.requests == []


async def test_active_loads_the_likely_groups_tools_that_the_run_may_call():
    jev = FakeJev({"project_files": 0.9, "brain": 0.88, "commands": 0.8})
    callable_tools = _ALL - {"delete_project_file"}

    choice = await choose_tool_preload(
        jev, policy(), "Move notes.md into archive/ and tell me what you know about me",
        callable_tools,
    )

    assert choice.applied is True
    assert choice.record["groups"] == ["brain", "project_files"]
    assert "move_project_file" in choice.tools and "read_agent_brain" in choice.tools
    # Not callable in this run, so not loaded; a group under the bar is not either.
    assert "delete_project_file" not in choice.tools
    assert "run_workspace_command" not in choice.tools
    # Only groups with a callable tool are asked about, in one request.
    [request] = jev.requests
    assert request["questions"] == set(TOOL_GROUPS)


async def test_observe_logs_the_groups_without_loading_them():
    choice = await choose_tool_preload(
        FakeJev({"project_files": 0.9}), policy("observe"), "Move notes.md", _ALL,
    )
    assert (choice.applied, choice.tools) == (False, frozenset())
    assert choice.record["groups"] == ["project_files"]
    assert choice.record["reason"] == "observed"


async def test_a_group_with_no_callable_tool_is_not_asked_about():
    jev = FakeJev()
    await choose_tool_preload(jev, policy(), "hello", {"list_project_files", "list_events"})
    assert jev.requests[0]["questions"] == {"project_files", "activity"}


async def test_nothing_is_asked_without_the_users_own_words_or_callable_groups():
    jev = FakeJev()
    empty = await choose_tool_preload(jev, policy(), "", _ALL)
    no_groups = await choose_tool_preload(jev, policy(), "move it", {"search_web"})
    assert (empty.record["reason"], no_groups.record["reason"]) == ("no_words", "no_groups")
    assert jev.requests == []


async def test_jev_unavailable_loads_nothing():
    choice = await choose_tool_preload(
        FakeJev(outcome="timeout"), policy(), "Move notes.md", _ALL,
    )
    assert (choice.applied, choice.tools) == (False, frozenset())
    assert choice.record["reason"] == "unavailable:timeout"


# --- the orchestrator --------------------------------------------------------

class TieredPreloadConfig(FakeConfig):
    jev = JevSettings(tool_preload_mode="active")
    developer_settings = type("DeveloperSettings", (), {
        **{
            name: getattr(FakeConfig.developer_settings, name)
            for name in ("limits", "prompt_memory", "search")
        },
        "tools": ToolSettings(disclosure="tiered"),
    })()


async def test_a_tiered_run_starts_with_the_preloaded_tools_and_records_why(context):  # noqa: F811
    orchestrator = jev_orchestrator(context, FakeJev({"project_files": 0.9}))
    orchestrator._config_manager.config = TieredPreloadConfig()

    await run_events(orchestrator, context, user_query="Move notes.md into archive/")

    run = FakeExecutor.instances[0].ctx
    assert run.tiered_tools
    assert "move_project_file" in run.loaded_tools
    assert run.tool_preload["groups"] == ["project_files"]


async def test_a_run_showing_every_tool_asks_nothing(context):  # noqa: F811
    jev = FakeJev({"project_files": 0.9})
    orchestrator = jev_orchestrator(context, jev)
    config = TieredPreloadConfig()
    config.developer_settings = FakeConfig.developer_settings
    orchestrator._config_manager.config = config

    await run_events(orchestrator, context, user_query="Move notes.md into archive/")

    assert jev.requests == []
    assert FakeExecutor.instances[0].ctx.tool_preload is None
