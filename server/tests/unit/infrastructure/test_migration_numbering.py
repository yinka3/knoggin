from collections import Counter

import pytest

from infrastructure.schema_migrations import MIGRATIONS_DIR

pytestmark = [pytest.mark.unit, pytest.mark.no_network]

# These numbers were each used twice before this check existed. A database
# records migrations by file name, so renaming them would run them again;
# their order relies on the rest of the name, which is already settled.
_SHARED_BEFORE_THE_CHECK = {"0002", "0003", "0004"}


def test_each_new_migration_has_its_own_number():
    numbers = Counter(path.stem.split("_", 1)[0] for path in MIGRATIONS_DIR.glob("*.sql"))
    shared = {number for number, count in numbers.items() if count > 1}
    assert shared <= _SHARED_BEFORE_THE_CHECK, (
        f"Migration numbers used more than once: {sorted(shared - _SHARED_BEFORE_THE_CHECK)}; "
        "give the new migration the next free number"
    )
    assert all(numbers[number] == 2 for number in _SHARED_BEFORE_THE_CHECK)


def test_migration_names_start_with_a_four_digit_number():
    stems = [path.stem for path in MIGRATIONS_DIR.glob("*.sql")]
    assert stems and all(
        len(stem) > 5 and stem[:4].isdigit() and stem[4] == "_" for stem in stems
    )
