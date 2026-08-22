import csv
from pathlib import Path

import pytest

from moi_pipeline.fixtures import generate_fixture_rows, write_fixture_csv
from moi_pipeline.source_schema import SOURCE_COLUMN_NAMES


def test_generate_fixture_rows_uses_source_schema_columns():
    rows = generate_fixture_rows(n_households=5, seed=1)
    assert rows
    assert set(rows[0].keys()) == set(SOURCE_COLUMN_NAMES)


def test_generate_fixture_rows_is_deterministic_for_same_seed():
    rows_a = generate_fixture_rows(n_households=10, seed=7)
    rows_b = generate_fixture_rows(n_households=10, seed=7)
    assert rows_a == rows_b


def test_generate_fixture_rows_rejects_non_positive_household_count():
    with pytest.raises(ValueError):
        generate_fixture_rows(n_households=0)


def test_household_level_fields_are_consistent_within_household():
    rows = generate_fixture_rows(n_households=15, seed=3)
    household_level_fields = (
        "coun_cd",
        "addr_city_cd",
        "household_type_cd",
        "low_type_cd",
        "floor_group_cd",
        "purpose_group_cd",
        "materials_group_cd",
        "b_area",
        "b_age",
        "is_in_active_fault",
        "is_in_lique_faction",
        "is_in_dip_slope",
    )
    by_household: dict[str, set[tuple[str, ...]]] = {}
    for row in rows:
        key = row["household_sn"]
        signature = tuple(row[f] for f in household_level_fields)
        by_household.setdefault(key, set()).add(signature)

    for household_sn, signatures in by_household.items():
        assert len(signatures) == 1, f"household {household_sn} has inconsistent attrs"


def test_person_sn_and_household_sn_are_unique_and_positive():
    rows = generate_fixture_rows(n_households=12, seed=9)
    person_sns = [int(r["person_sn"]) for r in rows]
    assert len(person_sns) == len(set(person_sns))
    assert all(sn > 0 for sn in person_sns)
    assert all(int(r["household_sn"]) > 0 for r in rows)


def test_includes_boundary_case_with_na_and_leading_zero_codes():
    rows = generate_fixture_rows(n_households=3, seed=2)
    assert any(r["birthday_date"] == "2000-02-29" for r in rows)
    assert any(r["first_child_birthday"] == "NA" for r in rows)
    assert any(r["coun_cd"].startswith("0") for r in rows)


def test_write_fixture_csv_produces_readable_csv_with_header(tmp_path: Path):
    out_path = tmp_path / "sample.csv"
    write_fixture_csv(out_path, n_households=4, seed=5)

    assert out_path.exists()
    with out_path.open(encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        assert tuple(header) == SOURCE_COLUMN_NAMES
        data_rows = list(reader)
    assert len(data_rows) > 0
