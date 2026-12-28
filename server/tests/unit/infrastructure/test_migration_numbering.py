from collections import Counter

import pytest

from infrastructure.schema_migrations import MIGRATIONS_DIR

pytestmark = [pytest.mark.unit, pytest.mark.no_network]

def test_each_migration_has_its_own_number():
    numbers = Counter(path.stem.split("_", 1)[0] for path in MIGRATIONS_DIR.glob("*.sql"))
    shared = sorted(number for number, count in numbers.items() if count > 1)
    assert not shared, (
        f"Migration numbers used more than once: {shared}; "
        "give the new migration the next free number"
    )


def test_migration_names_start_with_a_four_digit_number():
    stems = [path.stem for path in MIGRATIONS_DIR.glob("*.sql")]
    assert stems and all(
        len(stem) > 5 and stem[:4].isdigit() and stem[4] == "_" for stem in stems
    )
