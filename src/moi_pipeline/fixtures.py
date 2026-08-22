"""獨立生成的測試 fixture 產生器。

只沿用官方來源 CSV 的欄位 schema（見 `source_schema.py`）與刻意設計過的邊界
案例，絕不讀取、抽樣或轉傳官方資料列（見 docs/adr/0003、data/README.md）。

用法：
    python -m moi_pipeline.fixtures --out tests/fixtures/sample.csv --households 20
"""

from __future__ import annotations

import argparse
import csv
import random
from dataclasses import dataclass
from pathlib import Path

from moi_pipeline.source_schema import (
    BIRTH_PLACE_SAMPLES,
    COUNTY_TOWNSHIP_SAMPLES,
    DISABILITY_CODES,
    EDUCATION_CODES,
    FLOOR_GROUP_CODES,
    GENDER_CODES,
    HAVING_HOUSE_TYPE_CODES,
    HAZARD_FLAG_CODES,
    HOUSEHOLD_TYPE_CODES,
    IS_LIVING_SAME_COUNTY_CODES,
    LIQUE_FACTION_CODES,
    LIVING_TYPE_CODES,
    LOW_TYPE_CODES,
    MARRIAGE_CODES,
    MATERIALS_GROUP_CODES,
    PURPOSE_GROUP_CODES,
    SOURCE_COLUMN_NAMES,
)

# 資料基準日：以官方報告之資料時點（112年6月底，即西元2023年6月30日）為準，
# 供年齡、屋齡、初次持有房屋年份等邏輯合理性參考。
REFERENCE_DATE = "2023-06-30"
REFERENCE_YEAR = 2023

NA = "NA"


@dataclass(frozen=True)
class Household:
    household_sn: int
    coun_cd: str
    addr_city_cd: str
    household_type_cd: str
    low_type_cd: str
    floor_group_cd: str
    purpose_group_cd: str
    materials_group_cd: str
    b_area: str
    b_age: int
    is_in_active_fault: str
    is_in_lique_faction: str
    is_in_dip_slope: str


def _random_date(
    rng: random.Random, year: int, month: int | None = None, day: int | None = None
) -> str:
    m = month if month is not None else rng.randint(1, 12)
    d = day if day is not None else rng.randint(1, 28)
    return f"{year:04d}-{m:02d}-{d:02d}"


def _make_household(rng: random.Random, household_sn: int) -> Household:
    coun_cd, addr_city_cd = rng.choice(COUNTY_TOWNSHIP_SAMPLES)
    return Household(
        household_sn=household_sn,
        coun_cd=coun_cd,
        addr_city_cd=addr_city_cd,
        household_type_cd=rng.choice(HOUSEHOLD_TYPE_CODES),
        low_type_cd=rng.choice(LOW_TYPE_CODES),
        floor_group_cd=rng.choice(FLOOR_GROUP_CODES),
        purpose_group_cd=rng.choice(PURPOSE_GROUP_CODES),
        materials_group_cd=rng.choice(MATERIALS_GROUP_CODES),
        b_area=f"{rng.uniform(15.0, 220.0):.2f}",
        b_age=rng.randint(0, 55),
        is_in_active_fault=rng.choice(HAZARD_FLAG_CODES),
        is_in_lique_faction=rng.choice(LIQUE_FACTION_CODES),
        is_in_dip_slope=rng.choice(HAZARD_FLAG_CODES),
    )


def _make_person_row(rng: random.Random, person_sn: int, household: Household) -> dict[str, str]:
    age = rng.randint(0, 95)
    birth_year = REFERENCE_YEAR - age
    birthday_date = _random_date(rng, birth_year)
    has_child = rng.random() < 0.4 and age >= 20
    if has_child:
        child_birth_year = min(REFERENCE_YEAR, birth_year + rng.randint(20, 40))
        first_child_birthday = _random_date(rng, child_birth_year)
    else:
        first_child_birthday = NA
    movein_date = _random_date(rng, rng.randint(max(birth_year, 1990), REFERENCE_YEAR))
    if age >= 20:
        first_own_house_year = rng.randint(max(birth_year + 18, 1990), REFERENCE_YEAR)
    else:
        first_own_house_year = 0

    return {
        "person_sn": str(person_sn),
        "household_sn": str(household.household_sn),
        "coun_cd": household.coun_cd,
        "addr_city_cd": household.addr_city_cd,
        "addr_village_cd": NA,
        "gender_cd": rng.choice(GENDER_CODES),
        "birthday_date": birthday_date,
        "birth_place_cd": rng.choice(BIRTH_PLACE_SAMPLES),
        "education_cd": rng.choice(EDUCATION_CODES),
        "marriage_cd": rng.choice(MARRIAGE_CODES),
        "living_type_cd": rng.choice(LIVING_TYPE_CODES),
        "household_type_cd": household.household_type_cd,
        "disability_lv": rng.choice(DISABILITY_CODES),
        "low_type_cd": household.low_type_cd,
        "move_cnt": str(rng.randint(0, 6)),
        "movein_date": movein_date,
        "first_child_birthday": first_child_birthday,
        "first_own_house_year": str(first_own_house_year),
        "child_cnt": str(rng.randint(0, 4)),
        "is_living_same_county": rng.choice(IS_LIVING_SAME_COUNTY_CODES),
        "having_house_type_cd": rng.choice(HAVING_HOUSE_TYPE_CODES),
        "floor_group_cd": household.floor_group_cd,
        "purpose_group_cd": household.purpose_group_cd,
        "materials_group_cd": household.materials_group_cd,
        "b_area": household.b_area,
        "b_age": str(household.b_age),
        "is_in_active_fault": household.is_in_active_fault,
        "is_in_lique_faction": household.is_in_lique_faction,
        "is_in_dip_slope": household.is_in_dip_slope,
    }


def _boundary_case_rows(next_person_sn: int, next_household_sn: int) -> list[dict[str, str]]:
    """刻意設計的邊界案例：合法缺值、閏年生日、前導零代碼、極端數值。"""
    household = Household(
        household_sn=next_household_sn,
        coun_cd="09007",  # 連江縣：具前導零代碼
        addr_city_cd="09007010",
        household_type_cd="1",
        low_type_cd="N",
        floor_group_cd="99",
        purpose_group_cd="Q",
        materials_group_cd="D",
        b_area="0.00",
        b_age=0,
        is_in_active_fault="2",  # NULL 代碼
        is_in_lique_faction="4",  # NULL 代碼
        is_in_dip_slope="2",  # NULL 代碼
    )
    rows = [
        {
            "person_sn": str(next_person_sn),
            "household_sn": str(household.household_sn),
            "coun_cd": household.coun_cd,
            "addr_city_cd": household.addr_city_cd,
            "addr_village_cd": NA,
            "gender_cd": "2",
            "birthday_date": "2000-02-29",  # 閏年 2/29
            "birth_place_cd": "99",  # 出生地未知
            "education_cd": "6",  # 不詳及 NULL
            "marriage_cd": "1",
            "living_type_cd": "0",
            "household_type_cd": household.household_type_cd,
            "disability_lv": "0",
            "low_type_cd": household.low_type_cd,
            "move_cnt": "0",
            "movein_date": REFERENCE_DATE,  # 剛好等於資料基準日
            "first_child_birthday": NA,
            "first_own_house_year": "0",
            "child_cnt": "0",
            "is_living_same_county": "0",
            "having_house_type_cd": "99",
            "floor_group_cd": household.floor_group_cd,
            "purpose_group_cd": household.purpose_group_cd,
            "materials_group_cd": household.materials_group_cd,
            "b_area": household.b_area,
            "b_age": str(household.b_age),
            "is_in_active_fault": household.is_in_active_fault,
            "is_in_lique_faction": household.is_in_lique_faction,
            "is_in_dip_slope": household.is_in_dip_slope,
        }
    ]
    return rows


def generate_fixture_rows(n_households: int, seed: int = 42) -> list[dict[str, str]]:
    """產生 `n_households` 戶的獨立合成資料列，並附上固定的邊界案例列。"""
    if n_households < 1:
        raise ValueError("n_households must be >= 1")

    rng = random.Random(seed)
    rows: list[dict[str, str]] = []
    person_sn = 1
    for household_sn in range(1, n_households + 1):
        household = _make_household(rng, household_sn)
        for _ in range(rng.randint(1, 5)):
            rows.append(_make_person_row(rng, person_sn, household))
            person_sn += 1

    rows.extend(_boundary_case_rows(person_sn, n_households + 1))
    return rows


def write_fixture_csv(path: Path, n_households: int = 20, seed: int = 42) -> Path:
    rows = generate_fixture_rows(n_households, seed)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(SOURCE_COLUMN_NAMES))
        writer.writeheader()
        writer.writerows(rows)
    return path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("tests/fixtures/sample.csv"))
    parser.add_argument("--households", type=int, default=20)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    out_path = write_fixture_csv(args.out, args.households, args.seed)
    print(f"wrote fixture to {out_path}")


if __name__ == "__main__":
    main()
