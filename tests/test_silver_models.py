import csv
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from moi_pipeline.bronze import BronzeConfig, ingest_bronze_snapshot
from moi_pipeline.fixtures import generate_fixture_rows, write_fixture_csv
from moi_pipeline.silver import (
    SilverConfig,
    build_silver_models,
    get_silver_build,
    list_silver_builds,
    read_silver_area_units,
    read_silver_households,
    read_silver_persons,
    read_silver_village_units,
)
from moi_pipeline.source_schema import (
    HOUSEHOLD_BUILDING_ATTRIBUTE_COLUMNS,
    HOUSEHOLD_LEVEL_COLUMNS,
    PERSON_ATTRIBUTE_COLUMNS,
    SOURCE_COLUMN_NAMES,
)


def _make_bronze_config(tmp_path: Path, data_version: str = "2023H1") -> BronzeConfig:
    return BronzeConfig(
        bronze_dir=tmp_path / "bronze",
        duckdb_path=tmp_path / "warehouse.duckdb",
        data_version=data_version,
        reference_date=date(2023, 6, 30),
    )


def _make_silver_config(tmp_path: Path, *, include_village: bool = False) -> SilverConfig:
    return SilverConfig(
        silver_dir=tmp_path / "silver",
        duckdb_path=tmp_path / "warehouse.duckdb",
        include_village=include_village,
    )


def _write_rows_csv(path: Path, rows: list[dict[str, str]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(SOURCE_COLUMN_NAMES))
        writer.writeheader()
        writer.writerows(rows)
    return path


def _base_row(
    person_sn: int | str, household_sn: int | str, **overrides: str
) -> dict[str, str]:
    base = generate_fixture_rows(n_households=1, seed=42)[-1]
    return {
        **base,
        "person_sn": str(person_sn),
        "household_sn": str(household_sn),
        **overrides,
    }


def test_build_silver_outputs_three_parquet_models_with_granularity_ownership_and_no_building(
    tmp_path: Path,
):
    hh_100 = {
        "coun_cd": "63000",
        "addr_city_cd": "63000010",
        "addr_village_cd": "63000010001",
        "household_type_cd": "5",
        "low_type_cd": "N",
        "floor_group_cd": "3",
        "purpose_group_cd": "A",
        "materials_group_cd": "A",
        "b_area": "82.50",
        "b_age": "15",
        "is_in_active_fault": "1",
        "is_in_lique_faction": "2",
        "is_in_dip_slope": "0",
    }
    hh_200 = {
        "coun_cd": "09007",
        "addr_city_cd": "09007010",
        "addr_village_cd": "NA",
        "household_type_cd": "1",
        "low_type_cd": "L",
        "floor_group_cd": "1",
        "purpose_group_cd": "F",
        "materials_group_cd": "B",
        "b_area": "-10.00",  # 邏輯異常：Silver 必須原樣保留，不得擅自修改
        "b_age": "-3",
        "is_in_active_fault": "2",
        "is_in_lique_faction": "4",
        "is_in_dip_slope": "2",
    }
    hh_300 = {
        "coun_cd": "63000",
        "addr_city_cd": "63000010",  # 與 hh_100 同鄉鎮市區
        "addr_village_cd": "63000010002",
        "household_type_cd": "2",
        "low_type_cd": "M",
        "floor_group_cd": "4",
        "purpose_group_cd": "A",
        "materials_group_cd": "A",
        "b_area": "110.25",
        "b_age": "8",
        "is_in_active_fault": "0",
        "is_in_lique_faction": "1",
        "is_in_dip_slope": "0",
    }

    rows = [
        _base_row(1, 100, gender_cd="1", birthday_date="1985-04-12", **hh_100),
        _base_row(2, 100, gender_cd="2", birthday_date="1987-09-20", **hh_100),
        _base_row(3, 100, gender_cd="1", birthday_date="2015-03-01", **hh_100),
        _base_row(
            4,
            200,
            gender_cd="2",
            birthday_date="2099-01-01",  # 未來生日：Silver 必須原樣保留
            movein_date="1990-01-01",
            **hh_200,
        ),
        _base_row(5, 300, gender_cd="1", birthday_date="1970-11-05", **hh_300),
    ]

    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv"
    _write_rows_csv(source_csv, rows)

    bronze_cfg = _make_bronze_config(tmp_path, data_version="2023H1")
    bronze_res = ingest_bronze_snapshot(source_csv, bronze_cfg)
    assert bronze_res.is_success is True
    assert bronze_res.snapshot is not None
    snapshot_id = bronze_res.snapshot.snapshot_id

    silver_cfg = _make_silver_config(tmp_path)
    result = build_silver_models(snapshot_id, silver_cfg)

    assert result.is_success is True
    assert result.outcome == "built"
    assert result.violations == ()
    assert result.build is not None

    build = result.build
    assert build.snapshot_id == snapshot_id
    assert build.data_version == "2023H1"
    assert build.reference_date == date(2023, 6, 30)
    assert build.person_row_count == 5
    assert build.household_row_count == 3
    assert build.area_unit_row_count == 2
    assert build.village_units_path is None
    assert build.village_unit_row_count is None
    assert get_silver_build(snapshot_id, silver_cfg) == build
    assert list_silver_builds(silver_cfg) == [build]

    # 確認只輸出三個預設 Parquet 檔，且沒有村里檔與任何建物維度檔
    snapshot_silver_dir = silver_cfg.silver_dir / "snapshots" / snapshot_id
    parquet_names = sorted(p.name for p in snapshot_silver_dir.glob("*.parquet"))
    assert parquet_names == [
        "area_units.parquet",
        "simulated_households.parquet",
        "simulated_persons.parquet",
    ]
    assert all("building" not in name.lower() for name in parquet_names)

    # 驗證實際為合法 Parquet 欄式檔案，且透過公開介面讀取一致
    persons = read_silver_persons(snapshot_id, silver_cfg)
    households = read_silver_households(snapshot_id, silver_cfg)
    area_units = read_silver_area_units(snapshot_id, silver_cfg)
    assert pq.read_table(build.persons_path).equals(persons)
    assert pq.read_table(build.households_path).equals(households)
    assert pq.read_table(build.area_units_path).equals(area_units)

    lineage_cols = ("snapshot_id", "data_version", "reference_date")

    # 1. 模擬人口：粒度 = 唯一 person_sn，不含戶籍、家戶或建物屬性，亦無建物鍵
    assert persons.num_rows == 5
    assert tuple(persons.column_names) == (
        *lineage_cols,
        "person_sn",
        "household_sn",
        *PERSON_ATTRIBUTE_COLUMNS,
    )
    person_col_set = set(persons.column_names)
    assert person_col_set.isdisjoint(HOUSEHOLD_LEVEL_COLUMNS)
    assert person_col_set.isdisjoint(HOUSEHOLD_BUILDING_ATTRIBUTE_COLUMNS)
    assert not any("building" in c.lower() for c in persons.column_names)
    person_rows = persons.to_pylist()
    assert [r["person_sn"] for r in person_rows] == [1, 2, 3, 4, 5]
    assert [r["household_sn"] for r in person_rows] == [100, 100, 100, 200, 300]
    assert person_rows[3]["birthday_date"] == date(2099, 1, 1)
    assert person_rows[3]["movein_date"] == date(1990, 1, 1)
    assert all(
        r["snapshot_id"] == snapshot_id
        and r["data_version"] == "2023H1"
        and r["reference_date"] == date(2023, 6, 30)
        for r in person_rows
    )

    # 2. 模擬家戶：粒度 = 唯一 household_sn，附著戶籍所在建物屬性，無建物主鍵
    assert households.num_rows == 3
    assert tuple(households.column_names) == (
        *lineage_cols,
        "household_sn",
        *HOUSEHOLD_LEVEL_COLUMNS,
    )
    household_col_set = set(households.column_names)
    assert set(HOUSEHOLD_BUILDING_ATTRIBUTE_COLUMNS).issubset(household_col_set)
    assert "person_sn" not in household_col_set
    assert household_col_set.isdisjoint(PERSON_ATTRIBUTE_COLUMNS)
    assert not any("building" in c.lower() for c in households.column_names)
    hh_rows = households.to_pylist()
    assert [r["household_sn"] for r in hh_rows] == [100, 200, 300]
    assert hh_rows[0]["b_area"] == 82.5
    assert hh_rows[0]["b_age"] == 15
    assert hh_rows[0]["is_in_active_fault"] == "1"
    assert hh_rows[1]["coun_cd"] == "09007"
    assert hh_rows[1]["addr_city_cd"] == "09007010"
    assert hh_rows[1]["addr_village_cd"] is None
    assert hh_rows[1]["b_area"] == -10.0
    assert hh_rows[1]["b_age"] == -3
    assert all(
        r["snapshot_id"] == snapshot_id
        and r["data_version"] == "2023H1"
        and r["reference_date"] == date(2023, 6, 30)
        for r in hh_rows
    )

    # 3. 區域單元：主要粒度 = 鄉鎮市區代碼，附縣市代碼供總覽，保留前導零，不含村里或建物鍵
    assert area_units.num_rows == 2
    assert tuple(area_units.column_names) == (*lineage_cols, "addr_city_cd", "coun_cd")
    assert pa.types.is_string(area_units.schema.field("addr_city_cd").type)
    assert pa.types.is_string(area_units.schema.field("coun_cd").type)
    assert not any("building" in c.lower() for c in area_units.column_names)
    area_rows = area_units.to_pylist()
    assert [(r["addr_city_cd"], r["coun_cd"]) for r in area_rows] == [
        ("09007010", "09007"),
        ("63000010", "63000"),
    ]
    assert all(
        r["snapshot_id"] == snapshot_id
        and r["data_version"] == "2023H1"
        and r["reference_date"] == date(2023, 6, 30)
        for r in area_rows
    )


def test_area_units_excludes_null_and_unknown_code_while_households_preserves_them(
    tmp_path: Path,
):
    rows = [
        _base_row(1, 10, coun_cd="63000", addr_city_cd="63000010"),
        _base_row(2, 20, coun_cd="63000", addr_city_cd="63000020"),
        _base_row(3, 30, coun_cd="09007", addr_city_cd="09007010"),
        _base_row(4, 40, coun_cd="99", addr_city_cd="99"),
        _base_row(5, 50, coun_cd="NA", addr_city_cd="NA"),
        _base_row(6, 60, coun_cd="63000", addr_city_cd="99"),
    ]
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_areas.csv"
    _write_rows_csv(source_csv, rows)

    bronze_cfg = _make_bronze_config(tmp_path)
    bronze_res = ingest_bronze_snapshot(source_csv, bronze_cfg)
    assert bronze_res.snapshot is not None
    snapshot_id = bronze_res.snapshot.snapshot_id

    silver_cfg = _make_silver_config(tmp_path)
    result = build_silver_models(snapshot_id, silver_cfg)
    assert result.is_success is True

    households = read_silver_households(snapshot_id, silver_cfg).to_pylist()
    assert len(households) == 6
    by_hh = {r["household_sn"]: (r["coun_cd"], r["addr_city_cd"]) for r in households}
    assert by_hh[40] == ("99", "99")
    assert by_hh[50] == (None, None)
    assert by_hh[60] == ("63000", "99")

    area_rows = read_silver_area_units(snapshot_id, silver_cfg).to_pylist()
    assert [(r["addr_city_cd"], r["coun_cd"]) for r in area_rows] == [
        ("09007010", "09007"),
        ("63000010", "63000"),
        ("63000020", "63000"),
    ]
    # 縣市可作為總覽層級彙整有效鄉鎮市區
    townships_by_county: dict[str, list[str]] = {}
    for r in area_rows:
        townships_by_county.setdefault(r["coun_cd"], []).append(r["addr_city_cd"])
    assert townships_by_county == {
        "09007": ["09007010"],
        "63000": ["63000010", "63000020"],
    }


def test_silver_build_is_idempotent_supports_force_rebuild_and_isolates_snapshots(
    tmp_path: Path,
):
    bronze_2023 = _make_bronze_config(tmp_path, data_version="2023H1")
    bronze_2024 = BronzeConfig(
        bronze_dir=tmp_path / "bronze",
        duckdb_path=tmp_path / "warehouse.duckdb",
        data_version="2024H1",
        reference_date=date(2024, 6, 30),
    )

    csv_v1 = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1_v1.csv"
    write_fixture_csv(csv_v1, n_households=4, seed=101)
    csv_v2 = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1_v2.csv"
    write_fixture_csv(csv_v2, n_households=6, seed=102)
    csv_2024 = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2024H1.csv"
    write_fixture_csv(csv_2024, n_households=3, seed=201)

    snap_v1 = ingest_bronze_snapshot(csv_v1, bronze_2023).snapshot
    snap_v2 = ingest_bronze_snapshot(csv_v2, bronze_2023).snapshot
    snap_2024 = ingest_bronze_snapshot(csv_2024, bronze_2024).snapshot
    assert snap_v1 is not None and snap_v2 is not None and snap_2024 is not None

    silver_cfg = _make_silver_config(tmp_path)

    first = build_silver_models(snap_v1.snapshot_id, silver_cfg)
    assert first.outcome == "built"
    assert first.build is not None
    first_persons_table = read_silver_persons(snap_v1.snapshot_id, silver_cfg)

    second = build_silver_models(snap_v1.snapshot_id, silver_cfg)
    assert second.is_success is True
    assert second.outcome == "already_built"
    assert second.build == first.build
    assert len(list_silver_builds(silver_cfg)) == 1

    rebuilt = build_silver_models(snap_v1.snapshot_id, silver_cfg, force=True)
    assert rebuilt.is_success is True
    assert rebuilt.outcome == "built"
    assert rebuilt.build is not None
    assert rebuilt.build.snapshot_id == snap_v1.snapshot_id
    assert read_silver_persons(snap_v1.snapshot_id, silver_cfg).equals(first_persons_table)
    assert len(list_silver_builds(silver_cfg)) == 1

    res_v2 = build_silver_models(snap_v2.snapshot_id, silver_cfg)
    res_2024 = build_silver_models(snap_2024.snapshot_id, silver_cfg)
    assert res_v2.outcome == "built" and res_v2.build is not None
    assert res_2024.outcome == "built" and res_2024.build is not None
    assert len(list_silver_builds(silver_cfg)) == 3

    # 不同快照與修正版彼此隔離，且各自正確追溯來源版本與基準日
    assert res_v2.build.household_row_count == 7  # 6 households + 1 boundary case
    assert res_2024.build.household_row_count == 4  # 3 households + 1 boundary case
    v1_hh = read_silver_households(snap_v1.snapshot_id, silver_cfg).to_pylist()
    v2_hh = read_silver_households(snap_v2.snapshot_id, silver_cfg).to_pylist()
    y24_hh = read_silver_households(snap_2024.snapshot_id, silver_cfg).to_pylist()
    assert len(v1_hh) == 5
    assert all(r["snapshot_id"] == snap_v1.snapshot_id for r in v1_hh)
    assert all(r["snapshot_id"] == snap_v2.snapshot_id for r in v2_hh)
    assert all(
        r["snapshot_id"] == snap_2024.snapshot_id
        and r["data_version"] == "2024H1"
        and r["reference_date"] == date(2024, 6, 30)
        for r in y24_hh
    )

    with pytest.raises(KeyError):
        build_silver_models("unknown_snapshot_id", silver_cfg)
    with pytest.raises(KeyError):
        read_silver_persons("unknown_snapshot_id", silver_cfg)
    with pytest.raises(KeyError):
        read_silver_households("unknown_snapshot_id", silver_cfg)
    with pytest.raises(KeyError):
        read_silver_area_units("unknown_snapshot_id", silver_cfg)


def test_generated_fixture_reconciles_silver_granularity_and_referential_integrity(
    tmp_path: Path,
):
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_fixture.csv"
    write_fixture_csv(source_csv, n_households=25, seed=99)

    with source_csv.open(encoding="utf-8", newline="") as f:
        csv_rows = list(csv.DictReader(f))
    expected_person_sns = {int(r["person_sn"]) for r in csv_rows}
    expected_household_sns = {int(r["household_sn"]) for r in csv_rows}
    expected_valid_townships = {
        r["addr_city_cd"]
        for r in csv_rows
        if r["addr_city_cd"] not in ("", "NA", "99")
    }

    bronze_cfg = _make_bronze_config(tmp_path)
    snap = ingest_bronze_snapshot(source_csv, bronze_cfg).snapshot
    assert snap is not None

    silver_cfg = _make_silver_config(tmp_path)
    res = build_silver_models(snap.snapshot_id, silver_cfg)
    assert res.is_success is True
    assert res.build is not None

    persons = read_silver_persons(snap.snapshot_id, silver_cfg).to_pylist()
    households = read_silver_households(snap.snapshot_id, silver_cfg).to_pylist()
    areas = read_silver_area_units(snap.snapshot_id, silver_cfg).to_pylist()

    assert len(persons) == len(expected_person_sns)
    assert {r["person_sn"] for r in persons} == expected_person_sns
    assert len(households) == len(expected_household_sns)
    assert {r["household_sn"] for r in households} == expected_household_sns
    assert len(areas) == len(expected_valid_townships)
    assert {r["addr_city_cd"] for r in areas} == expected_valid_townships

    # 參照完整性：模擬人口的 household_sn 均存在於模擬家戶；有效鄉鎮市區均存在於區域單元
    assert {r["household_sn"] for r in persons} == {r["household_sn"] for r in households}
    hh_valid_townships = {
        r["addr_city_cd"]
        for r in households
        if r["addr_city_cd"] is not None and r["addr_city_cd"] != "99"
    }
    assert hh_valid_townships == {r["addr_city_cd"] for r in areas}


def test_village_granularity_is_excluded_by_default_and_available_as_local_opt_in(
    tmp_path: Path,
):
    rows = [
        _base_row(1, 10, coun_cd="09007", addr_city_cd="09007010", addr_village_cd="09007010001"),
        _base_row(2, 10, coun_cd="09007", addr_city_cd="09007010", addr_village_cd="09007010001"),
        _base_row(3, 20, coun_cd="09007", addr_city_cd="09007010", addr_village_cd="09007010002"),
        _base_row(4, 30, coun_cd="63000", addr_city_cd="63000010", addr_village_cd="NA"),
        _base_row(5, 40, coun_cd="63000", addr_city_cd="63000010", addr_village_cd="99"),
    ]
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_village.csv"
    _write_rows_csv(source_csv, rows)

    bronze_cfg = _make_bronze_config(tmp_path)
    snap = ingest_bronze_snapshot(source_csv, bronze_cfg).snapshot
    assert snap is not None

    default_cfg = _make_silver_config(tmp_path)
    default_res = build_silver_models(snap.snapshot_id, default_cfg)
    assert default_res.is_success is True
    assert default_res.build is not None
    assert default_res.build.village_units_path is None
    assert default_res.build.village_unit_row_count is None
    with pytest.raises(FileNotFoundError):
        read_silver_village_units(snap.snapshot_id, default_cfg)

    opt_in_cfg = _make_silver_config(tmp_path, include_village=True)
    opt_in_res = build_silver_models(snap.snapshot_id, opt_in_cfg)
    assert opt_in_res.is_success is True
    assert opt_in_res.outcome == "built"
    assert opt_in_res.build is not None
    assert opt_in_res.build.village_units_path is not None
    assert opt_in_res.build.village_units_path.name == "area_villages.parquet"
    assert opt_in_res.build.village_unit_row_count == 2

    villages = read_silver_village_units(snap.snapshot_id, opt_in_cfg)
    assert pq.read_table(opt_in_res.build.village_units_path).equals(villages)
    assert tuple(villages.column_names) == (
        "snapshot_id",
        "data_version",
        "reference_date",
        "addr_village_cd",
        "addr_city_cd",
        "coun_cd",
    )
    assert pa.types.is_string(villages.schema.field("addr_village_cd").type)
    actual_villages = [
        (r["addr_village_cd"], r["addr_city_cd"], r["coun_cd"]) for r in villages.to_pylist()
    ]
    assert actual_villages == [
        ("09007010001", "09007010", "09007"),
        ("09007010002", "09007010", "09007"),
    ]
    assert all(
        r["snapshot_id"] == snap.snapshot_id
        and r["data_version"] == "2023H1"
        and r["reference_date"] == date(2023, 6, 30)
        for r in villages.to_pylist()
    )

    # 再執行一次 opt-in 應冪等跳過
    opt_in_again = build_silver_models(snap.snapshot_id, opt_in_cfg)
    assert opt_in_again.outcome == "already_built"
    assert opt_in_again.build == opt_in_res.build

    # 切回預設設定並 force=True 重建時，應移除選配村里輸出
    reset_res = build_silver_models(snap.snapshot_id, default_cfg, force=True)
    assert reset_res.outcome == "built"
    assert reset_res.build is not None
    assert reset_res.build.village_units_path is None
    assert not opt_in_res.build.village_units_path.exists()
    with pytest.raises(FileNotFoundError):
        read_silver_village_units(snap.snapshot_id, default_cfg)


def test_silver_config_loads_from_yaml_example_and_supports_opt_in_flag(tmp_path: Path):
    example_yaml = Path(__file__).resolve().parents[1] / "config" / "config.example.yaml"
    config = SilverConfig.from_yaml(example_yaml)

    assert config.silver_dir == Path("data/silver")
    assert config.duckdb_path == Path("data/warehouse.duckdb")
    assert config.include_village is False

    custom_yaml = tmp_path / "custom.yaml"
    custom_yaml.write_text(
        "silver_dir: custom/silver\nduckdb_path: custom/wh.duckdb\ninclude_village: true\n",
        encoding="utf-8",
    )
    custom_cfg = SilverConfig.from_yaml(custom_yaml)
    assert custom_cfg.silver_dir == Path("custom/silver")
    assert custom_cfg.duckdb_path == Path("custom/wh.duckdb")
    assert custom_cfg.include_village is True


def test_granularity_violation_rejects_duplicate_person_sn_without_writing_parquet(
    tmp_path: Path,
):
    rows = [
        _base_row(1, 100, gender_cd="1"),
        _base_row(1, 100, gender_cd="2"),  # 重複 person_sn
        _base_row(2, 200, gender_cd="1"),
    ]
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_dupperson.csv"
    _write_rows_csv(source_csv, rows)

    bronze_cfg = _make_bronze_config(tmp_path)
    snap = ingest_bronze_snapshot(source_csv, bronze_cfg).snapshot
    assert snap is not None

    silver_cfg = _make_silver_config(tmp_path)
    res = build_silver_models(snap.snapshot_id, silver_cfg)

    assert res.is_success is False
    assert res.outcome == "granularity_failed"
    assert res.build is None
    assert any(
        v.code == "duplicate_person_sn" and v.column == "person_sn" and v.offending_count == 1
        for v in res.violations
    )
    assert get_silver_build(snap.snapshot_id, silver_cfg) is None
    assert not (silver_cfg.silver_dir / "snapshots" / snap.snapshot_id).exists()


def test_granularity_violation_rejects_null_primary_keys(tmp_path: Path):
    rows = [
        _base_row("NA", 100),
        _base_row(2, "NA"),
    ]
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_nullkeys.csv"
    _write_rows_csv(source_csv, rows)

    bronze_cfg = _make_bronze_config(tmp_path)
    snap = ingest_bronze_snapshot(source_csv, bronze_cfg).snapshot
    assert snap is not None

    silver_cfg = _make_silver_config(tmp_path)
    res = build_silver_models(snap.snapshot_id, silver_cfg)

    assert res.is_success is False
    assert res.outcome == "granularity_failed"
    assert res.build is None
    codes = {(v.code, v.column, v.offending_count) for v in res.violations}
    assert ("null_person_sn", "person_sn", 1) in codes
    assert ("null_household_sn", "household_sn", 1) in codes
    assert get_silver_build(snap.snapshot_id, silver_cfg) is None


def test_granularity_violation_rejects_inconsistent_household_and_building_attributes(
    tmp_path: Path,
):
    rows = [
        _base_row(
            1,
            100,
            addr_city_cd="63000010",
            addr_village_cd="63000010001",
            b_area="50.00",
            is_in_active_fault="0",
        ),
        _base_row(
            2,
            100,
            addr_city_cd="65000010",  # 同戶鄉鎮衝突（值對值）
            addr_village_cd="NA",  # 同戶村里衝突（值對 NULL）
            b_area="80.00",  # 同戶建物面積衝突
            is_in_active_fault="1",  # 同戶環境標記衝突
        ),
    ]
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_hhconflict.csv"
    _write_rows_csv(source_csv, rows)

    bronze_cfg = _make_bronze_config(tmp_path)
    snap = ingest_bronze_snapshot(source_csv, bronze_cfg).snapshot
    assert snap is not None

    silver_cfg = _make_silver_config(tmp_path)
    res = build_silver_models(snap.snapshot_id, silver_cfg)

    assert res.is_success is False
    assert res.outcome == "granularity_failed"
    assert res.build is None
    conflict_cols = {
        v.column: v.offending_count
        for v in res.violations
        if v.code == "household_attribute_conflict"
    }
    assert conflict_cols == {
        "addr_city_cd": 1,
        "addr_village_cd": 1,
        "b_area": 1,
        "is_in_active_fault": 1,
    }
    assert get_silver_build(snap.snapshot_id, silver_cfg) is None
    assert not (silver_cfg.silver_dir / "snapshots" / snap.snapshot_id).exists()


def test_granularity_violation_rejects_area_hierarchy_conflicts_without_polluting_valid_builds(
    tmp_path: Path,
):
    bronze_cfg = _make_bronze_config(tmp_path)
    silver_cfg = _make_silver_config(tmp_path, include_village=True)

    valid_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_valid.csv"
    _write_rows_csv(
        valid_csv,
        [_base_row(1, 10, coun_cd="63000", addr_city_cd="63000010", addr_village_cd="63000010001")],
    )
    valid_snap = ingest_bronze_snapshot(valid_csv, bronze_cfg).snapshot
    assert valid_snap is not None
    valid_res = build_silver_models(valid_snap.snapshot_id, silver_cfg)
    assert valid_res.is_success is True

    conflict_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_areaconflict.csv"
    _write_rows_csv(
        conflict_csv,
        [
            _base_row(
                1, 10, coun_cd="63000", addr_city_cd="63000010", addr_village_cd="63000010001"
            ),
            _base_row(
                2, 20, coun_cd="65000", addr_city_cd="63000010", addr_village_cd="63000010001"
            ),
        ],
    )
    bad_snap = ingest_bronze_snapshot(conflict_csv, bronze_cfg).snapshot
    assert bad_snap is not None

    bad_res = build_silver_models(bad_snap.snapshot_id, silver_cfg)
    assert bad_res.is_success is False
    assert bad_res.outcome == "granularity_failed"
    assert bad_res.build is None
    violation_codes = {(v.code, v.column, v.offending_count) for v in bad_res.violations}
    assert ("area_unit_county_conflict", "addr_city_cd", 1) in violation_codes
    assert ("village_parent_conflict", "addr_village_cd", 1) in violation_codes

    # 失敗快照不得留下 Parquet，既有合法快照也不受影響
    assert not (silver_cfg.silver_dir / "snapshots" / bad_snap.snapshot_id).exists()
    assert len(list_silver_builds(silver_cfg)) == 1
    assert get_silver_build(valid_snap.snapshot_id, silver_cfg) == valid_res.build
