"""Names that differ in form: an initial, a first name, a shared generic word."""

from uuid import uuid4

import pytest

from common.schema.ingestion.contracts import EntityMention
from core.knowledge.entity.name_words import words_cover
from core.knowledge.entity.resolver import EntityResolver
from tests.unit.core.knowledge.test_jev_identity_observe import Store, identity_policy

pytestmark = pytest.mark.no_network


def known(entity_id, name, entity_type="Person"):
    return {
        "id": entity_id, "canonical_name": name, "aliases": [name],
        "contexts": [{"project_id": "project-1", "entity_type": entity_type, "topic": "Work"}],
    }


async def resolved(store, name, text, entity_type="Person"):
    resolver = EntityResolver(Store(store), "project-1", ["project-1"])

    async def allocate():
        return 900

    result = await resolver.resolve_mentions(
        [EntityMention(message_ids=(1,), name=name, entity_type=entity_type,
                       topic="Work", origin="vp01")],
        message_text_by_id={1: text},
        policy=identity_policy("disabled"),
        allocate_entity_id=allocate,
        window_id=uuid4(),
    )
    return result.entity_ids, result.new_entity_ids


@pytest.mark.parametrize("mention, name, covered", [
    ("Ashby team", "Ashby county survey team", True),
    ("product team", "Ashby county survey team", False),
    ("P. Raman", "Priya Raman", True),
    ("R. Raman", "Priya Raman", False),
    ("Priya", "Priya Raman", True),
    ("Priya Shah", "Priya Raman", False),
    ("the Ashby team", "Ashby county survey team", True),
    ("Postgress", "Postgres", True),
    ("P.", "Priya Raman", False),
])
def test_every_word_of_a_mention_must_stand_for_a_word_of_the_name(mention, name, covered):
    assert words_cover(mention, name) is covered


async def test_an_initial_and_surname_reuse_the_person_instead_of_making_a_copy():
    ids, new = await resolved(
        [known(601, "Priya Raman"), known(602, "Marcus Webb")],
        "P. Raman", "P. Raman asked whether the sync indicator can sit in the header.",
    )
    assert (ids, new) == ((601,), frozenset())


async def test_a_name_sharing_only_a_generic_word_is_a_new_entity():
    ids, new = await resolved(
        [known(501, "Ashby county survey team", "Company")],
        "product team", "Priya Shah is not on the product team.", "Company",
    )
    assert 501 not in ids and new
