"""One instruction is held once: as a statement about the user or as a domain lesson."""

import re

import pytest
from loguru import logger

from core.agent.brain_consolidation import BrainConsolidator
from tests.contract.storage.test_brain_consolidation_contract import (
    _item,
    _items,
    _seed,
)
from tests.contract.storage.test_brain_item_similarity_contract import (
    FakeEmbedder,
    _axis,
    _mix,
)

_STATEMENT = "00000000-0000-0000-0000-0000000000e1"
_LESSON = "00000000-0000-0000-0000-0000000000e2"
_OTHER = "00000000-0000-0000-0000-0000000000e3"

_LOCKFILE_LESSON = "versions: read the lockfile"
_LOCKFILE_STATEMENT = "wants versions read from the lockfile"
# 0.92 from each other: one instruction, written both ways.
_VECTORS = {
    _LOCKFILE_LESSON: _axis(1),
    _LOCKFILE_STATEMENT: _mix((1.0, _axis(1)), (0.42, _axis(2))),
    "wants tables for comparisons": _axis(3),
}


class PromptLLM:
    """Replies with what ``reply`` builds from the prompt, to use its B handles."""

    def __init__(self, reply):
        self.reply = reply
        self.calls = []

    async def generate_structured(self, *, response_model, system, user, model, temperature):
        self.calls.append(user)
        return response_model.model_validate(self.reply(user) if "Keep answers" in user else {})


def _handle(prompt: str, text: str) -> str:
    match = re.search(rf"\[(B\d+)\] [^\n]*{re.escape(text)}", prompt)
    assert match, f"{text!r} is not listed"
    return match.group(1)


async def _run(client, reply, *, items, embedder=True):
    window_id = await _seed(client)
    for args in items:
        await _item(client, *args)
    llm = PromptLLM(reply)
    logged = []
    sink = logger.add(lambda message: logged.append(str(message)), level="INFO")
    try:
        await BrainConsolidator(
            llm, postgres=client, embedder=FakeEmbedder(_VECTORS) if embedder else None,
        ).consolidate_window(window_id=window_id, user_name="ada", project_id="project-1")
    finally:
        logger.remove(sink)
    return await _items(client), logged


_LOCKFILE_LESSON_ITEM = (
    _LESSON, "track_record", "domain:versions", "active",
    {"kind": "domain", "topic": "versions", "lesson": "read the lockfile", "keywords": ["version"]},
    0.8, 3,
)


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_reply_that_writes_one_instruction_both_ways_keeps_the_lesson(
    real_postgres_client,
):
    client = real_postgres_client
    earlier = (_STATEMENT, "user_model", "user:wants versions checked", "candidate",
               {"statement": "wants versions checked"}, 0.5, 1)

    items, logged = await _run(client, lambda prompt: {
        "user_model": [{"statement": _LOCKFILE_STATEMENT, "evidence": ["M1"],
                        "same_as": _handle(prompt, "wants versions checked")}],
        "domain_lessons": [{"topic": "versions", "lesson": "read the lockfile",
                            "keywords": ["version"], "evidence": ["M1"]}],
    }, items=[earlier])

    keys = {row["item_key"]: row for row in items.values()}
    assert keys["domain:versions"]["status"] == "candidate"
    assert f"user:{_LOCKFILE_STATEMENT}" not in keys
    # The statement it named as its earlier version ends with it.
    assert items[_STATEMENT]["status"] == "retired"
    assert items[_STATEMENT]["payload"] == {"statement": "wants versions checked"}
    assert any("user_model:same as a lesson 1" in line for line in logged)


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_reply_keeps_a_statement_and_a_lesson_that_say_different_things(
    real_postgres_client,
):
    client = real_postgres_client
    items, _ = await _run(client, lambda prompt: {
        "user_model": [{"statement": "wants tables for comparisons", "evidence": ["M1"]}],
        "domain_lessons": [{"topic": "versions", "lesson": "read the lockfile",
                            "keywords": ["version"], "evidence": ["M1"]}],
    }, items=[])

    keys = {row["item_key"] for row in items.values()}
    assert {"user:wants tables for comparisons", "domain:versions"} <= keys


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
@pytest.mark.parametrize("same_as", [False, True])
async def test_a_lesson_pushed_back_on_is_replaced_by_its_new_version(
    real_postgres_client, same_as,
):
    client = real_postgres_client

    def reply(prompt):
        handle = _handle(prompt, "lesson on versions: read the lockfile")
        lesson = {"topic": "versions", "lesson": "read requirements-pinned.txt",
                  "keywords": ["version"], "evidence": ["M1"]}
        if same_as:
            lesson["same_as"] = handle
        return {
            "judgments": [{"item": handle, "verdict": "pushed_back", "evidence": ["M1"]}],
            "domain_lessons": [lesson],
        }

    window_id = await _seed(client)
    await _item(client, *_LOCKFILE_LESSON_ITEM)
    # The agent's answer to M1 followed the lesson.
    await client.execute(
        "INSERT INTO public.brain_item_exposures (item_id, project_id, user_message_id, used) "
        "VALUES (%s, 'project-1', 101, true)",
        (_LESSON,),
    )
    llm = PromptLLM(reply)
    await BrainConsolidator(llm, postgres=client).consolidate_window(
        window_id=window_id, user_name="ada", project_id="project-1"
    )

    assert "lesson on versions: read the lockfile (followed for M1)" in llm.calls[0]
    items = await _items(client)
    lessons = [row for row in items.values() if row["item_key"] == "domain:versions"]
    # One lesson on versions, saying the new thing, earning its place again.
    assert len(lessons) == 1
    assert lessons[0]["payload"]["lesson"] == "read requirements-pinned.txt"
    assert lessons[0]["status"] == "candidate"


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_lesson_pushed_back_on_stays_when_nothing_replaces_it(real_postgres_client):
    client = real_postgres_client
    window_id = await _seed(client)
    await _item(client, *_LOCKFILE_LESSON_ITEM)
    await client.execute(
        "INSERT INTO public.brain_item_exposures (item_id, project_id, user_message_id, used) "
        "VALUES (%s, 'project-1', 101, true)",
        (_LESSON,),
    )
    llm = PromptLLM(lambda prompt: {"judgments": [{
        "item": _handle(prompt, "lesson on versions"), "verdict": "pushed_back",
        "evidence": ["M1"],
    }]})
    await BrainConsolidator(llm, postgres=client).consolidate_window(
        window_id=window_id, user_name="ada", project_id="project-1"
    )

    lesson = (await _items(client))[_LESSON]
    assert (lesson["status"], lesson["failures"]) == ("active", 1)
    assert lesson["payload"]["lesson"] == "read the lockfile"


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
@pytest.mark.parametrize("confirm_copy", [False, True])
async def test_retiring_a_lesson_retires_the_statement_that_says_the_same(
    real_postgres_client, confirm_copy,
):
    client = real_postgres_client
    copy = (_STATEMENT, "user_model", f"user:{_LOCKFILE_STATEMENT}", "active",
            {"statement": _LOCKFILE_STATEMENT}, 0.7, 3)
    other = (_OTHER, "user_model", "user:wants tables for comparisons", "active",
             {"statement": "wants tables for comparisons"}, 0.7, 3)

    def reply(prompt):
        judgments = [{"item": _handle(prompt, "lesson on versions"), "verdict": "retire",
                      "evidence": ["M1"]}]
        if confirm_copy:
            judgments.append({"item": _handle(prompt, _LOCKFILE_STATEMENT),
                              "verdict": "confirm", "evidence": ["M1"]})
        return {"judgments": judgments}

    items, logged = await _run(client, reply, items=[_LOCKFILE_LESSON_ITEM, copy, other])

    assert items[_LESSON]["status"] == "retired"
    assert items[_OTHER]["status"] == "active"
    if confirm_copy:
        # The window said the statement still holds: it stays.
        assert items[_STATEMENT]["status"] == "active"
        assert not any("it says what retired" in line for line in logged)
    else:
        assert items[_STATEMENT]["status"] == "retired"
        assert any("it says what retired" in line for line in logged)


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_statement_stays_when_the_lesson_it_repeats_is_not_stored(real_postgres_client):
    client = real_postgres_client
    # Established, and 0.92 from the established lesson on the same topic.
    established = (_STATEMENT, "user_model", f"user:{_LOCKFILE_STATEMENT}", "active",
                   {"statement": _LOCKFILE_STATEMENT}, 0.7, 3)
    pinned_lesson = "versions: read requirements-pinned.txt"
    pinned_statement = "wants versions from requirements-pinned.txt"
    _VECTORS.update({
        pinned_lesson: _axis(4),
        pinned_statement: _mix((1.0, _axis(4)), (0.42, _axis(5))),
    })
    try:
        items, logged = await _run(client, lambda prompt: {
            "user_model": [{"statement": pinned_statement, "evidence": ["M1"],
                            "same_as": _handle(prompt, _LOCKFILE_STATEMENT)}],
            # Other content under the established lesson's topic, which this
            # window did not retire: it conflicts and is not stored.
            "domain_lessons": [{"topic": "versions", "lesson": "read requirements-pinned.txt",
                                "keywords": ["version"], "evidence": ["M1"]}],
        }, items=[_LOCKFILE_LESSON_ITEM, established])
    finally:
        del _VECTORS[pinned_lesson], _VECTORS[pinned_statement]

    # Nothing is retired: the statement is learned as a version of S after all.
    assert items[_LESSON]["status"] == "active"
    assert items[_LESSON]["payload"]["lesson"] == "read the lockfile"
    assert items[_STATEMENT]["status"] == "active"
    assert items[_STATEMENT]["successes"] == 4
    assert any("kept, its lesson was not stored" in line for line in logged)
    assert not any("it says what retired" in line for line in logged)
