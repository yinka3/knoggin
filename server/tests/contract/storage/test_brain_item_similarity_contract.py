"""The brain stage lists the items nearest a window and catches unlisted rewordings."""

import math

import pytest
from loguru import logger

from core.agent.brain_consolidation import BrainConsolidator
from tests.contract.storage.test_brain_consolidation_contract import (
    ScriptedLLM,
    _item,
    _items,
    _seed,
)

_DIMENSIONS = 768
_TARGET = "00000000-0000-0000-0000-0000000000d1"
_PROCEDURE = "00000000-0000-0000-0000-0000000000d2"
_NEAR_WINDOW = "00000000-0000-0000-0000-0000000000d3"


def _axis(index: int) -> list[float]:
    vector = [0.0] * _DIMENSIONS
    vector[index] = 1.0
    return vector


def _mix(*parts: tuple[float, list[float]]) -> list[float]:
    vector = [sum(weight * values[i] for weight, values in parts) for i in range(_DIMENSIONS)]
    norm = math.sqrt(sum(value * value for value in vector))
    return [value / norm for value in vector]


_WINDOW = _axis(0)
# Away from the window, so neither is listed as near it.
_TARGET_VECTOR = _mix((1.0, _axis(1)), (-0.3, _WINDOW))
_PROCEDURE_VECTOR = _mix((1.0, _axis(2)), (-0.3, _WINDOW))


class FakeEmbedder:
    """Known texts get set vectors; any other text its own direction."""

    configuration_fingerprint = "fake-embedding-1"

    def __init__(self, vectors):
        self.vectors = dict(vectors)
        self.encoded = []
        self._next = 10

    def _vector(self, text):
        if text not in self.vectors:
            # Other items lean a little towards the window: they are nearer
            # it than the target, and listed before it.
            self.vectors[text] = _mix((1.0, _axis(self._next)), (0.3, _WINDOW))
            self._next += 1
        return self.vectors[text]

    async def encode(self, texts):
        self.encoded.extend(texts)
        return [self._vector(text) for text in texts]

    async def encode_query(self, text):
        return _WINDOW


async def _seed_many(client, extra=()):
    """30 strong statements fill the list; the target is weak and far from the window."""

    window_id = await _seed(client)
    for args in extra:
        await _item(client, *args)
    for n in range(30):
        await _item(client, f"00000000-0000-0000-0000-{n:012d}", "user_model",
                    f"user:filler {n}", "active", {"statement": f"filler statement {n}"}, 0.9, 3)
    await _item(client, _TARGET, "user_model", "user:wants the conclusion first",
                "active", {"statement": "wants the conclusion first"}, 0.2, 2)
    await _item(client, _PROCEDURE, "procedure", "procedure:summarising a document",
                "active", {"when": "summarising a document", "steps": ["read it"],
                           "keywords": ["summary"]}, 0.2, 2)
    return window_id


async def _run(client, reply, vectors, extra=()):
    llm = ScriptedLLM({"Keep answers short": reply})
    embedder = FakeEmbedder(vectors)
    logged = []
    sink = logger.add(lambda message: logged.append(str(message)), level="INFO")
    try:
        await BrainConsolidator(llm, postgres=client, embedder=embedder).consolidate_window(
            window_id=await _seed_many(client, extra), user_name="ada", project_id="project-1"
        )
    finally:
        logger.remove(sink)
    return llm.calls, logged


_BASE_VECTORS = {
    "wants the conclusion first": _TARGET_VECTOR,
    "summarising a document": _PROCEDURE_VECTOR,
}


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_statement_rewording_an_unlisted_item_confirms_it(real_postgres_client):
    client = real_postgres_client
    calls, logged = await _run(client, {
        "user_model": [{"statement": "prefers the answer up front", "evidence": ["M1"]}],
    }, {**_BASE_VECTORS,
        # 0.96 from the target.
        "prefers the answer up front": _mix((1.0, _TARGET_VECTOR), (0.3, _axis(3)))})

    # The model was not shown the target: 30 nearer and stronger items came first.
    assert "wants the conclusion first" not in calls[0]
    items = await _items(client)
    target = items[_TARGET]
    assert target["successes"] == 3
    assert target["payload"]["statement"] == "wants the conclusion first"
    assert "101" in target["supports"]
    keys = {row["item_key"] for row in items.values()}
    assert "user:prefers the answer up front" not in keys
    assert any("rewords unlisted item" in line for line in logged)


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_close_but_different_statement_and_any_procedure_stay_apart(
    real_postgres_client,
):
    client = real_postgres_client
    _, logged = await _run(client, {
        "user_model": [{"statement": "wants the reasoning first", "evidence": ["M1"]}],
        "procedures": [{"when": "finding a passage in a document", "steps": ["search"],
                        "keywords": ["passage"], "evidence": ["M1"]}],
    }, {**_BASE_VECTORS,
        # 0.75 from the target: close, not the same.
        "wants the reasoning first": _mix((1.0, _TARGET_VECTOR), (0.882, _axis(4))),
        # 0.96 from the procedure, but procedures are never merged by code.
        "finding a passage in a document": _mix((1.0, _PROCEDURE_VECTOR), (0.3, _axis(5)))})

    items = await _items(client)
    keys = {row["item_key"] for row in items.values()}
    assert {"user:wants the reasoning first",
            "procedure:finding a passage in a document"} <= keys
    assert items[_TARGET]["successes"] == 2 and items[_PROCEDURE]["successes"] == 2
    assert sum("kept apart" in line for line in logged) == 2
    # The new items keep the vectors they were compared with.
    stored = await client.fetch_all(
        "SELECT item_key FROM public.brain_items WHERE embedding_fingerprint = %s "
        "AND item_key IN ('user:wants the reasoning first', "
        "'procedure:finding a passage in a document')",
        (FakeEmbedder.configuration_fingerprint,),
    )
    assert len(stored) == 2


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_the_items_nearest_the_window_are_listed_even_when_weak(real_postgres_client):
    client = real_postgres_client
    calls, _ = await _run(client, {}, {
        **_BASE_VECTORS, "dates: read the message": _mix((1.0, _WINDOW), (0.2, _axis(6))),
    }, extra=[(_NEAR_WINDOW, "track_record", "domain:dates", "candidate",
               {"kind": "domain", "topic": "dates", "lesson": "read the message",
                "keywords": ["date"]}, 0.1)])

    current = calls[0].split("CURRENT:", 1)[1]
    lines = [line for line in current.splitlines() if line.startswith("[B")]
    # Nearest first, though it is the weakest item; 30 in all.
    assert "lesson on dates: read the message" in lines[0]
    assert len(lines) == 30
    # Every compared item now has a vector; the target is still not listed.
    missing = await client.fetch_one(
        "SELECT count(*) AS n FROM public.brain_items WHERE status <> 'retired' "
        "AND embedding_fingerprint IS NULL"
    )
    assert missing["n"] == 0
    assert "wants the conclusion first" not in current


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_new_wording_clears_an_items_vector(real_postgres_client):
    client = real_postgres_client
    await _run(client, {}, _BASE_VECTORS)
    await client.execute(
        "UPDATE public.brain_items SET payload = '{\"statement\": \"wants it first\"}'::jsonb "
        "WHERE item_id = %s",
        (_TARGET,),
    )
    await client.execute(
        "UPDATE public.brain_items SET strength = 0.3 WHERE item_id = %s", (_PROCEDURE,)
    )

    rows = {
        str(row["item_id"]): row for row in await client.fetch_all(
            "SELECT item_id, embedding IS NULL AS cleared, embedding_fingerprint "
            "FROM public.brain_items WHERE item_id = ANY(%s::uuid[])",
            ([_TARGET, _PROCEDURE],),
        )
    }
    assert rows[_TARGET]["cleared"] and rows[_TARGET]["embedding_fingerprint"] is None
    assert not rows[_PROCEDURE]["cleared"]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_without_an_embedder_items_are_listed_by_strength(real_postgres_client):
    client = real_postgres_client
    llm = ScriptedLLM({"Keep answers short": {}})
    await BrainConsolidator(llm, postgres=client).consolidate_window(
        window_id=await _seed_many(client), user_name="ada", project_id="project-1"
    )

    current = llm.calls[0].split("CURRENT:", 1)[1]
    assert "filler statement 0" in current
    assert "wants the conclusion first" not in current
