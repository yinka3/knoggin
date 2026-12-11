"""Relationship notes drawn partly from forgotten messages are written again."""

from types import SimpleNamespace

import pytest

from common.schema.ingestion.extraction import RelationshipNoteRewrites
from core.ingestion.project_semantic_processor import ProjectSemanticProcessor
from core.ingestion.relationship_notes import rewrite_notes, without_forgotten_values


def _row(observation_id, *, context="Ada visits the clinic for lupus.", retired=False):
    return {
        "observation_id": observation_id, "context": context, "retired": retired,
        "label": "VISITS", "source": "Ada", "target": "Clinic",
        "forgotten_ids": [1], "forgotten_values": ["lupus"],
        "messages": [{"message_id": 3, "role": "user", "content": "I go to the clinic."}],
    }


class FakeLLM:
    def __init__(self, notes):
        self.notes, self.calls = notes, []

    async def generate_structured(self, *, response_model, system, user, temperature):
        self.calls.append(user)
        assert response_model is RelationshipNoteRewrites
        return RelationshipNoteRewrites.model_validate({"notes": self.notes})


async def test_the_model_sees_only_the_remaining_messages():
    llm = FakeLLM([{"relationship": "R1", "supported": True, "note": "Ada goes to the clinic."}])

    decided = await rewrite_notes(llm, user_name="Ada", observations=[_row(7)])

    assert decided == {7: (True, "Ada goes to the clinic.")}
    [prompt] = llm.calls
    assert "R1: Ada -[VISITS]-> Clinic" in prompt and "I go to the clinic." in prompt
    assert "lupus" not in prompt  # the old note is never sent


async def test_a_note_left_out_by_the_model_is_retried_later():
    llm = FakeLLM([])
    with pytest.raises(RuntimeError, match="left out 1"):
        await rewrite_notes(llm, user_name="Ada", observations=[_row(7)])


def test_a_note_repeating_a_forgotten_phrase_is_dropped():
    assert without_forgotten_values("Ada has Lupus.", ["lupus"]) is None
    assert without_forgotten_values("Ada goes to the clinic.", ["lupus"]) == "Ada goes to the clinic."


class NoteStore:
    def __init__(self, pages):
        self.pages, self.writes = list(pages), []

    async def get_notes_with_forgotten_support(self, **kwargs):
        return self.pages.pop(0) if self.pages else []

    async def rewrite_relationship_note(self, **kwargs):
        self.writes.append(kwargs)
        return True


async def test_the_forget_step_rewrites_drops_and_unlinks():
    store = NoteStore([[_row(7), _row(8), _row(9, retired=True), _row(10, context=None)]])
    llm = FakeLLM([
        {"relationship": "R1", "supported": True, "note": "Ada goes to the clinic."},
        {"relationship": "R2", "supported": False, "note": None},
    ])
    processor = SimpleNamespace(knowledge_store=store, episode_generator=SimpleNamespace(llm=llm))
    ctx = SimpleNamespace(user_name="Ada", project_id="project-1")

    await ProjectSemanticProcessor._forget_in_relationship_notes(processor, ctx)

    decided = {write["observation_id"]: (write["supported"], write["note"]) for write in store.writes}
    assert decided == {
        7: (True, "Ada goes to the clinic."),
        8: (False, None),
        9: (True, None),  # retired: no model call, just unlinked
        10: (True, None),  # no note to write
    }
    assert len(llm.calls) == 1
    assert all(write["forgotten_message_ids"] == [1] for write in store.writes)


async def test_a_note_changed_meanwhile_fails_the_step_for_a_retry():
    store = NoteStore([[_row(9, retired=True)]])

    async def changed(**kwargs):
        return False

    store.rewrite_relationship_note = changed
    processor = SimpleNamespace(knowledge_store=store, episode_generator=None)

    with pytest.raises(RuntimeError, match="changed while forgetting"):
        await ProjectSemanticProcessor._forget_in_relationship_notes(
            processor, SimpleNamespace(user_name="Ada", project_id="project-1"),
        )
