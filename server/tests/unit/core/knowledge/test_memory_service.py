import pytest

from common.exceptions import (
    AgentBrainConflictError,
    ToolExecutionError,
)
from common.utils.agent_identity import MAX_BRAIN_CHARS, MAX_BRAIN_SECTION_CHARS
from core.agent.tools.memory import MemoryTools


class RecordingPostgres:
    def __init__(self, rows=None, execute_result=1):
        self.rows = list(rows or [])
        self.execute_result = execute_result
        self.calls = []

    async def fetch_all(self, query, params=None):
        self.calls.append(("fetch_all", query, params))
        return self.rows.pop(0) if self.rows else []

    async def execute(self, query, params=None):
        self.calls.append(("execute", query, params))
        return self.execute_result


class StatefulBrainPostgres:
    def __init__(self, row=None, snapshot=None):
        self.row = dict(row) if row is not None else brain_row(revision=1)
        self.snapshot = snapshot
        self.calls = []

    async def fetch_all(self, query, params=None):
        self.calls.append(("fetch_all", query, params))
        if "FROM public.agent_brain_snapshots" in query:
            return [{"content": self.snapshot}] if self.snapshot is not None else []
        return [dict(self.row)]

    async def execute(self, query, params=None):
        self.calls.append(("execute", query, params))
        self.row["brain"] = params["content"]
        self.row["brain_revision"] += 1
        return 1


class BrainHarness(MemoryTools):
    def __init__(self, postgres, agent_id="agent-1"):
        self.postgres = postgres
        self.agent_id = agent_id
        self.user_name = "ada"


def brain_row(*, revision=3):
    return {
        "brain": (
            "# Self-Conception\nEvidence-focused agent.\n\n"
            "# Behavioral Directives\nOld context\n\n"
            "# User Preferences & Lessons Learned\nOld lesson\n"
        ),
        "persona": "Evidence-focused",
        "brain_revision": revision,
    }


@pytest.mark.no_network
async def test_read_agent_brain_returns_durable_content_and_revision():
    postgres = RecordingPostgres([[brain_row()]])

    result = await BrainHarness(postgres).read_agent_brain()

    assert result["revision"] == 3
    assert "Old context" in result["content"]
    assert "Behavioral Directives" in result["editable_sections"]
    assert "every 5 revisions" in result["snapshot_policy"]
    assert postgres.calls[0][2] == {
        "user_name": "ada",
        "agent_id": "agent-1",
    }


@pytest.mark.no_network
@pytest.mark.parametrize(
    "legacy_brain",
    [
        brain_row()["brain"] + "x" * MAX_BRAIN_CHARS,
        brain_row()["brain"] + "\n# Behavioral Directives\nDuplicate directive",
    ],
)
async def test_legacy_invalid_brain_remains_readable_for_repair(legacy_brain):
    row = {**brain_row(), "brain": legacy_brain}
    postgres = RecordingPostgres([[row]])

    result = await BrainHarness(postgres).read_agent_brain()

    assert result["revision"] == row["brain_revision"]
    assert result["content"] == legacy_brain.strip()
    assert not any(call[0] == "execute" for call in postgres.calls)


@pytest.mark.no_network
async def test_legacy_invalid_brain_still_rejects_a_section_write():
    row = brain_row()
    row["brain"] += "x" * MAX_BRAIN_CHARS
    postgres = RecordingPostgres([[row]])

    with pytest.raises(ToolExecutionError, match="Brain exceeds"):
        await BrainHarness(postgres).edit_agent_brain(
            "Behavioral Directives", "Replacement context", expected_revision=3,
        )

    assert not any(call[0] == "execute" for call in postgres.calls)


@pytest.mark.no_network
async def test_edit_agent_brain_can_repair_legacy_oversized_section():
    row = brain_row(revision=1)
    row["brain"] = row["brain"].replace(
        "Old context", "x" * (MAX_BRAIN_SECTION_CHARS + 1)
    )
    postgres = StatefulBrainPostgres(row)
    tools = BrainHarness(postgres)

    before = await tools.read_agent_brain()
    edited = await tools.edit_agent_brain(
        "Behavioral Directives", "Repaired context", expected_revision=before["revision"]
    )
    after = await tools.read_agent_brain()

    assert "x" * (MAX_BRAIN_SECTION_CHARS + 1) in before["content"]
    assert edited["revision"] == 2
    assert after["revision"] == 2
    assert "# Behavioral Directives\nRepaired context" in after["content"]
    assert len(postgres.row["brain"]) <= MAX_BRAIN_CHARS


@pytest.mark.no_network
async def test_restore_agent_brain_can_repair_legacy_oversized_section():
    row = brain_row(revision=3)
    row["brain"] = row["brain"].replace(
        "Old context", "x" * (MAX_BRAIN_SECTION_CHARS + 1)
    )
    snapshot = brain_row(revision=1)["brain"].replace(
        "Old context", "Restored context"
    ).replace("Old lesson", "y" * (MAX_BRAIN_SECTION_CHARS + 1))
    postgres = StatefulBrainPostgres(row, snapshot=snapshot)
    tools = BrainHarness(postgres)

    restored = await tools.restore_agent_brain_section(
        "Behavioral Directives", from_snapshot_revision=1, expected_current_revision=3
    )
    after = await tools.read_agent_brain()

    assert restored["revision"] == 4
    assert after["revision"] == 4
    assert "# Behavioral Directives\nRestored context" in after["content"]
    assert len(postgres.row["brain"]) <= MAX_BRAIN_CHARS


@pytest.mark.no_network
async def test_read_edit_read_agent_brain_round_trip_uses_durable_agent_row():
    postgres = StatefulBrainPostgres()
    tools = BrainHarness(postgres)

    before = await tools.read_agent_brain()
    edited = await tools.edit_agent_brain(
        "Behavioral Directives",
        "New durable context",
        expected_revision=before["revision"],
    )
    after = await tools.read_agent_brain()

    assert before["revision"] == 1
    assert edited["revision"] == 2
    assert after["revision"] == 2
    assert "New durable context" in after["content"]
    assert "Old context" not in after["content"]
    assert "Old lesson" in after["content"]


@pytest.mark.no_network
async def test_brain_tools_require_active_durable_agent_identity():
    postgres = RecordingPostgres()
    tools = BrainHarness(postgres, agent_id=None)

    calls = [
        lambda: tools.read_agent_brain(),
        lambda: tools.list_agent_brain_snapshots(),
        lambda: tools.read_agent_brain_snapshot(1),
        lambda: tools.edit_agent_brain("Behavioral Directives", "new", expected_revision=1),
        lambda: tools.restore_agent_brain_section(
            "Behavioral Directives", from_snapshot_revision=1, expected_current_revision=1,
        ),
    ]
    for call in calls:
        with pytest.raises(ToolExecutionError, match="No durable agent identity is active") as failure:
            await call()
        assert failure.value.code == "tool_error"
    assert postgres.calls == []


@pytest.mark.no_network
async def test_edit_agent_brain_rejects_stale_revision_without_writing():
    postgres = RecordingPostgres([[brain_row(revision=4)]])

    with pytest.raises(AgentBrainConflictError, match="Brain changed since it was read") as failure:
        await BrainHarness(postgres).edit_agent_brain(
            "Behavioral Directives", "New context", expected_revision=3,
        )
    assert failure.value.code == "workspace_conflict"
    assert "read_agent_brain" in failure.value.message
    assert "as expected_revision" in failure.value.message
    assert failure.value.details == {"current_revision": 4}
    assert [call[0] for call in postgres.calls] == ["fetch_all"]


@pytest.mark.no_network
async def test_edit_agent_brain_updates_one_section_without_snapshot_before_boundary():
    postgres = RecordingPostgres([[brain_row(revision=3)]])

    result = await BrainHarness(postgres).edit_agent_brain(
        "Behavioral Directives",
        "Investigate graph drift.",
        expected_revision=3,
    )

    assert result == {
        "success": True,
        "section": "Behavioral Directives",
        "revision": 4,
        "message": "Brain section updated.",
        "snapshot_created": False,
    }
    write = postgres.calls[1]
    assert write[0] == "execute"
    assert "UPDATE public.agents" in write[1]
    assert "INSERT INTO public.agent_brain_snapshots" not in write[1]
    assert "Investigate graph drift." in write[2]["content"]
    assert "Old lesson" in write[2]["content"]
    assert write[2]["expected_revision"] == 3


@pytest.mark.no_network
async def test_edit_agent_brain_records_snapshot_at_boundary_with_summary():
    postgres = RecordingPostgres([[brain_row(revision=4)]])

    result = await BrainHarness(postgres).edit_agent_brain(
        "Behavioral Directives",
        "Investigate graph drift.",
        expected_revision=4,
        change_note="Removed stale queue note",
    )

    assert result == {
        "success": True,
        "section": "Behavioral Directives",
        "revision": 5,
        "message": "Brain section updated.",
        "snapshot_created": True,
    }
    write = postgres.calls[1]
    assert "INSERT INTO public.agent_brain_snapshots" in write[1]
    assert write[2]["changed_section"] == "Behavioral Directives"
    assert write[2]["change_summary"] == (
        "Edited Behavioral Directives: Removed stale queue note"
    )


@pytest.mark.no_network
async def test_edit_agent_brain_rejects_noneditable_section():
    postgres = RecordingPostgres([[brain_row()]])

    with pytest.raises(ToolExecutionError, match="not agent-editable"):
        await BrainHarness(postgres).edit_agent_brain(
            "Birth Persona", "Rewrite identity", expected_revision=3,
        )
    assert not any(call[0] == "execute" for call in postgres.calls)


@pytest.mark.no_network
async def test_list_agent_brain_snapshots_returns_metadata_without_content():
    postgres = RecordingPostgres(
        [
            [{"brain_revision": 7}],
            [
                {
                    "revision": 5,
                    "edited_by": "agent",
                    "change_type": "section_edit",
                    "changed_section": "Behavioral Directives",
                    "change_summary": "Edited Behavioral Directives",
                    "restored_from_revision": None,
                    "created_at": "2026-01-01T00:00:00Z",
                }
            ],
        ]
    )

    result = await BrainHarness(postgres).list_agent_brain_snapshots()

    assert result["current_revision"] == 7
    assert result["snapshot_interval"] == 5
    assert "every 5 revisions" in result["snapshot_policy"]
    assert result["snapshots"][0]["revision"] == 5
    assert "content" not in result["snapshots"][0]


@pytest.mark.no_network
async def test_read_agent_brain_snapshot_returns_owned_snapshot_content():
    postgres = RecordingPostgres(
        [
            [
                {
                    "revision": 5,
                    "content": brain_row(revision=5)["brain"],
                    "edited_by": "agent",
                    "change_type": "section_edit",
                    "changed_section": "Behavioral Directives",
                    "change_summary": "Edited Behavioral Directives",
                    "restored_from_revision": None,
                    "created_at": "2026-01-01T00:00:00Z",
                }
            ]
        ]
    )

    result = await BrainHarness(postgres).read_agent_brain_snapshot(5)

    assert result["revision"] == 5
    assert "Old context" in result["content"]
    assert postgres.calls[0][2]["revision"] == 5


@pytest.mark.no_network
async def test_legacy_oversized_brain_snapshot_remains_readable():
    legacy_brain = brain_row()["brain"] + "x" * MAX_BRAIN_CHARS
    postgres = RecordingPostgres([[{"revision": 1, "content": legacy_brain}]])

    result = await BrainHarness(postgres).read_agent_brain_snapshot(1)

    assert result["revision"] == 1
    assert result["content"] == legacy_brain.strip()


@pytest.mark.no_network
async def test_restore_agent_brain_section_restores_one_section_and_snapshots():
    current = brain_row(revision=7)
    snapshot = brain_row(revision=5)
    snapshot["brain"] = snapshot["brain"].replace("Old context", "Snapshot context")
    postgres = RecordingPostgres(
        [
            [current],
            [{"content": snapshot["brain"]}],
        ]
    )

    result = await BrainHarness(postgres).restore_agent_brain_section(
        "Behavioral Directives",
        from_snapshot_revision=5,
        expected_current_revision=7,
        change_note="Undo bad context compaction",
    )

    assert result == {
        "success": True,
        "section": "Behavioral Directives",
        "revision": 8,
        "restored_from_revision": 5,
        "snapshot_created": True,
        "message": "Brain section restored from snapshot.",
    }
    write = postgres.calls[2]
    assert "INSERT INTO public.agent_brain_snapshots" in write[1]
    assert "Snapshot context" in write[2]["content"]
    assert "Old lesson" in write[2]["content"]
    assert write[2]["changed_section"] == "Behavioral Directives"
    assert write[2]["restored_from_revision"] == 5
    assert write[2]["change_summary"] == (
        "Restored Behavioral Directives from snapshot 5: Undo bad context compaction"
    )


@pytest.mark.no_network
async def test_restore_agent_brain_section_rejects_stale_current_revision():
    postgres = RecordingPostgres([[brain_row(revision=8)]])

    with pytest.raises(AgentBrainConflictError, match="Brain changed since it was read") as failure:
        await BrainHarness(postgres).restore_agent_brain_section(
            "Behavioral Directives", from_snapshot_revision=5, expected_current_revision=7,
        )
    assert failure.value.code == "workspace_conflict"
    assert "read_agent_brain" in failure.value.message
    assert "as expected_current_revision" in failure.value.message
    assert failure.value.details == {"current_revision": 8}
    assert [call[0] for call in postgres.calls] == ["fetch_all"]


@pytest.mark.no_network
async def test_brain_writes_that_lose_the_commit_race_report_the_latest_revision():
    edit_postgres = RecordingPostgres(
        [[brain_row(revision=3)], [brain_row(revision=5)]], execute_result=0
    )
    with pytest.raises(AgentBrainConflictError, match="could be committed") as edit:
        await BrainHarness(edit_postgres).edit_agent_brain(
            "Behavioral Directives", "New context", expected_revision=3,
        )
    assert "as expected_revision" in edit.value.message
    assert edit.value.details == {"current_revision": 5}

    restore_postgres = RecordingPostgres(
        [
            [brain_row(revision=7)],
            [{"content": brain_row(revision=5)["brain"]}],
            [brain_row(revision=9)],
        ],
        execute_result=0,
    )
    with pytest.raises(AgentBrainConflictError, match="could be committed") as restore:
        await BrainHarness(restore_postgres).restore_agent_brain_section(
            "Behavioral Directives", from_snapshot_revision=5, expected_current_revision=7,
        )
    assert "as expected_current_revision" in restore.value.message
    assert restore.value.details == {"current_revision": 9}


@pytest.mark.no_network
async def test_restore_agent_brain_section_rejects_noneditable_section():
    postgres = RecordingPostgres(
        [
            [brain_row(revision=7)],
            [{"content": brain_row(revision=5)["brain"]}],
        ]
    )

    with pytest.raises(ToolExecutionError, match="not agent-editable"):
        await BrainHarness(postgres).restore_agent_brain_section(
            "Self-Conception", from_snapshot_revision=5, expected_current_revision=7,
        )
    assert not any(call[0] == "execute" for call in postgres.calls)
