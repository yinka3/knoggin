from types import SimpleNamespace

import pytest


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_completed_window_runs_the_brain_pass_and_a_failure_is_only_logged():
    from uuid import uuid4

    from core.ingestion.project_semantic_processor import ProjectSemanticProcessor

    calls = []

    class Consolidator:
        def __init__(self, fail=False):
            self.fail = fail

        async def consolidate_window(self, **scope):
            calls.append(scope)
            if self.fail:
                raise RuntimeError("provider down")
            return {"agents": 1, "applied": 2}

    processor = ProjectSemanticProcessor.__new__(ProjectSemanticProcessor)
    window = SimpleNamespace(window_id=uuid4())
    ctx = SimpleNamespace(user_name="ada", project_id="p1")

    processor._brain_consolidator = Consolidator()
    await processor._run_brain_pass(window, ctx)
    processor._brain_consolidator = Consolidator(fail=True)
    await processor._run_brain_pass(window, ctx)  # logged, not raised
    processor._brain_consolidator = None
    await processor._run_brain_pass(window, ctx)  # turned off: nothing runs

    assert calls == [
        {"window_id": str(window.window_id), "user_name": "ada", "project_id": "p1"},
    ] * 2
