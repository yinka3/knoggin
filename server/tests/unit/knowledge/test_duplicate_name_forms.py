"""Duplicate detection pairs entities whose names are forms of one another."""

import pytest

from core.knowledge.entity import maintenance_service
from core.knowledge.entity.maintenance_service import name_form_pairs
from core.knowledge.entity.name_words import generic_only

pytestmark = pytest.mark.no_network


def test_an_initial_and_surname_pairs_with_the_full_name():
    assert name_form_pairs({1: "Priya Raman", 2: "P. Raman"}) == [(1, 2)]


def test_a_first_name_pairs_with_each_full_name_it_fits():
    names = {1: "Priya Raman", 2: "Priya Shah", 3: "Priya"}
    assert name_form_pairs(names) == [(1, 3), (2, 3)]


def test_names_written_differently_with_the_same_words_pair():
    assert name_form_pairs({1: "P. Raman", 2: "P Raman"}) == [(1, 2)]


@pytest.mark.parametrize("first, second", [
    ("Priya Raman", "Priya Shah"),
    ("Priya Raman", "R. Raman"),
    ("Ashby county survey team", "product team"),
    ("Ada Lovelace", "Augusta Ada King"),
])
def test_names_that_only_share_a_word_do_not_pair(first, second):
    assert name_form_pairs({1: first, 2: second}) == []


def test_a_word_in_too_many_names_does_not_pair_them(monkeypatch):
    monkeypatch.setattr(maintenance_service, "_PAIRING_WORD_MAX_NAMES", 2)
    names = {1: "team", 2: "Ashby team", 3: "product team"}
    assert name_form_pairs(names) == []
    assert name_form_pairs({1: "team", 2: "Ashby team"}) == [(1, 2)]


def test_a_generic_name_pairs_with_the_one_thing_it_fits():
    assert name_form_pairs({1: "Riverside clinic", 2: "the clinic"}) == [(1, 2)]


def test_a_generic_name_that_fits_several_things_does_not_pair():
    assert name_form_pairs({1: "Ashby team", 2: "design team", 3: "the team"}) == []


def test_a_generic_name_pairs_when_the_names_it_fits_are_one_thing():
    names = {1: "design review", 2: "Thursday design review", 3: "the review"}
    assert name_form_pairs(names) == [(1, 2), (1, 3), (2, 3)]


def test_generic_names_with_the_same_words_still_pair():
    names = {1: "the team", 2: "our team", 3: "Ashby team", 4: "design team"}
    assert name_form_pairs(names) == [(1, 2)]


@pytest.mark.parametrize("name, generic", [
    ("the team", True), ("our project", True), ("the design review", False),
    ("Riverside clinic", False), ("Priya", False),
])
def test_generic_only(name, generic):
    assert generic_only(name) is generic
