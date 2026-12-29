import csv
import json
import os
import subprocess
import sys
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from moi_pipeline.bronze import BronzeConfig, ingest_bronze_snapshot
from moi_pipeline.gold import (
    COUNTY_HOUSEHOLD_PROFILE_MART,
    DEFAULT_DBT_PROJECT_DIR,
    TOWNSHIP_HOUSEHOLD_PROFILE_MART,
    GoldConfig,
    audit_commercial_lineage,
    build_gold_marts,
    get_gold_build,
    list_gold_builds,
    prepare_dbt_fixture,
    read_gold_mart,
)
from moi_pipeline.quality import QualityConfig, evaluate_quality_gate
from moi_pipeline.silver import SilverConfig, build_silver_models, read_silver_households
from moi_pipeline.source_schema import HOUSEHOLD_TYPE_CODES, SOURCE_COLUMN_NAMES


def _make_bronze_config(tmp_path: Path, data_version: str = "2023H1") -> BronzeConfig:
    return BronzeConfig(
        bronze_dir=tmp_path / "bronze",
        duckdb_path=tmp_path / "warehouse.duckdb",
        data_version=data_version,
        reference_date=date(2023, 6, 30),
    )


def _make_silver_config(tmp_path: Path) -> SilverConfig:
    return SilverConfig(
        silver_dir=tmp_path / "silver",
        duckdb_path=tmp_path / "warehouse.duckdb",
    )


def _make_quality_config(tmp_path: Path) -> QualityConfig:
    return QualityConfig(
        quality_dir=tmp_path / "quality",
        duckdb_path=tmp_path / "warehouse.duckdb",
    )


def _make_gold_config(tmp_path: Path) -> GoldConfig:
    return GoldConfig(
        gold_dir=tmp_path / "gold",
        duckdb_path=tmp_path / "warehouse.duckdb",
    )


def _write_rows_csv(path: Path, rows: list[dict[str, str]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(SOURCE_COLUMN_NAMES))
        writer.writeheader()
        writer.writerows(rows)
    return path


def _clean_row(
    person_sn: int | str, household_sn: int | str, **overrides: str
) -> dict[str, str]:
    row = {
        "person_sn": str(person_sn),
        "household_sn": str(household_sn),
        "coun_cd": "63000",
        "addr_city_cd": "63000010",
        "addr_village_cd": "63000010001",
        "gender_cd": "1",
        "birthday_date": "1985-04-12",
        "birth_place_cd": "63000",
        "education_cd": "2",
        "marriage_cd": "2",
        "living_type_cd": "1",
        "household_type_cd": "5",
        "disability_lv": "0",
        "low_type_cd": "N",
        "move_cnt": "1",
        "movein_date": "2010-05-01",
        "first_child_birthday": "2012-08-20",
        "first_own_house_year": "2015",
        "child_cnt": "1",
        "is_living_same_county": "1",
        "having_house_type_cd": "A",
        "floor_group_cd": "3",
        "purpose_group_cd": "A",
        "materials_group_cd": "A",
        "b_area": "85.50",
        "b_age": "12",
        "is_in_active_fault": "0",
        "is_in_lique_faction": "0",
        "is_in_dip_slope": "0",
    }
    row.update(overrides)
    return row


def _prepare_passing_snapshot(
    tmp_path: Path,
    rows: list[dict[str, str]],
    *,
    filename: str = "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv",
    data_version: str = "2023H1",
) -> str:
    source_csv = tmp_path / filename
    _write_rows_csv(source_csv, rows)

    bronze_res = ingest_bronze_snapshot(
        source_csv, _make_bronze_config(tmp_path, data_version=data_version)
    )
    assert bronze_res.is_success is True and bronze_res.snapshot is not None
    snapshot_id = bronze_res.snapshot.snapshot_id

    silver_res = build_silver_models(snapshot_id, _make_silver_config(tmp_path))
    assert silver_res.is_success is True

    quality_res = evaluate_quality_gate(snapshot_id, _make_quality_config(tmp_path))
    assert quality_res.gate_passed is True
    return snapshot_id


def test_build_gold_runs_dbt_establishes_silver_to_gold_lineage_and_docs(tmp_path: Path):
    rows = [
        _clean_row(1, 100, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1"),
        _clean_row(2, 100, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1"),
        _clean_row(3, 200, coun_cd="09007", addr_city_cd="09007010", household_type_cd="5"),
    ]
    snapshot_id = _prepare_passing_snapshot(tmp_path, rows)

    gold_cfg = _make_gold_config(tmp_path)
    result = build_gold_marts(snapshot_id, gold_cfg)

    assert result.is_success is True, result.dbt_output
    assert result.outcome == "built"
    assert result.dbt_returncode == 0
    assert result.build is not None

    build = result.build
    assert build.snapshot_id == snapshot_id
    assert build.data_version == "2023H1"
    assert build.reference_date == date(2023, 6, 30)
    assert build.manifest_path.is_file()
    assert get_gold_build(snapshot_id, gold_cfg) == build
    assert list_gold_builds(gold_cfg) == [build]

    # Gold mart Parquet 檔案落於快照目錄且與公開讀取介面一致
    assert set(build.mart_paths.keys()) == {
        "mart_township_household_profile",
        "mart_county_household_profile",
    }
    for mart_name, mart_path in build.mart_paths.items():
        assert mart_path.is_file()
        table = read_gold_mart(snapshot_id, mart_name, gold_cfg)
        assert pq.read_table(mart_path).equals(table)
        assert table.num_rows == build.mart_row_counts[mart_name]

    # 驗證 dbt manifest 呈現完整 Silver -> Staging -> Gold lineage 與模型文件描述
    manifest = json.loads(build.manifest_path.read_text(encoding="utf-8"))
    parent_map = manifest["parent_map"]
    nodes = manifest["nodes"]
    sources = manifest["sources"]

    township_id = "model.moi_area_insight.mart_township_household_profile"
    county_id = "model.moi_area_insight.mart_county_household_profile"
    stg_hh_id = "model.moi_area_insight.stg_silver_households"
    stg_area_id = "model.moi_area_insight.stg_silver_area_units"
    stg_person_id = "model.moi_area_insight.stg_silver_persons"
    src_hh_id = "source.moi_area_insight.silver.simulated_households"
    src_area_id = "source.moi_area_insight.silver.area_units"
    src_person_id = "source.moi_area_insight.silver.simulated_persons"

    assert set(parent_map[township_id]) == {stg_hh_id, stg_area_id}
    assert set(parent_map[county_id]) == {township_id}
    assert set(parent_map[stg_hh_id]) == {src_hh_id}
    assert set(parent_map[stg_area_id]) == {src_area_id}
    assert set(parent_map[stg_person_id]) == {src_person_id}

    # 每個來源、staging 與 mart 模型皆具備非空 dbt 文件描述
    for src_id in (src_hh_id, src_area_id, src_person_id):
        assert sources[src_id]["description"].strip()
    for model_id in (stg_hh_id, stg_area_id, stg_person_id, township_id, county_id):
        node = nodes[model_id]
        assert node["description"].strip(), f"{model_id} 缺少模型文件描述"
        assert node["columns"], f"{model_id} 缺少欄位文件描述"
        for col_name, col_meta in node["columns"].items():
            assert col_meta["description"].strip(), f"{model_id}.{col_name} 缺少欄位描述"


def test_hand_calculated_township_and_county_profile_reconciles_to_source_totals(
    tmp_path: Path,
):
    # 手算 12 戶（14 位模擬人口）fixture：
    # - 縣市 63000：
    #   - 63000010（5 戶）：型態 1 有 2 戶（hh 101 含 2 人驗證不重複計人）、
    #     型態 5 有 1 戶、NA 1 戶、未知碼 99 1 戶
    #     -> valid=3, missing=2, total=5；ratio: '1'=2/3, '5'=1/3, 其餘=0.0
    #   - 63000020（2 戶）：型態 1 有 1 戶、型態 2 有 1 戶
    #     -> valid=2, missing=0, total=2；ratio: '1'=0.5, '2'=0.5, 其餘=0.0
    #   - 縣市 63000 彙總（2 鄉鎮、7 戶）：valid=5, missing=2, total=7
    #     -> ratio 由分子除以母數重算：'1'=3/5=0.6（非 (2/3+0.5)/2）, '2'=1/5=0.2, '5'=1/5=0.2
    # - 縣市 09007（保留前導零）：
    #   - 09007010（2 戶）：NA 1 戶、未知碼 99 1 戶
    #     -> valid=0, missing=2, total=2；所有型態 ratio 皆為 None，區不消失亦不除以零
    # - 無效區域單元（3 戶，不進 area_units 但保留於 simulated_households）：
    #   - hh 401 (99/99), hh 402 (NA/NA), hh 403 (63000/99)
    rows = [
        _clean_row(1, 101, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1"),
        _clean_row(2, 101, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1"),
        _clean_row(3, 102, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1"),
        _clean_row(4, 103, coun_cd="63000", addr_city_cd="63000010", household_type_cd="5"),
        _clean_row(5, 104, coun_cd="63000", addr_city_cd="63000010", household_type_cd="NA"),
        _clean_row(6, 105, coun_cd="63000", addr_city_cd="63000010", household_type_cd="99"),
        _clean_row(7, 201, coun_cd="63000", addr_city_cd="63000020", household_type_cd="1"),
        _clean_row(8, 202, coun_cd="63000", addr_city_cd="63000020", household_type_cd="2"),
        _clean_row(9, 202, coun_cd="63000", addr_city_cd="63000020", household_type_cd="2"),
        _clean_row(10, 301, coun_cd="09007", addr_city_cd="09007010", household_type_cd="NA"),
        _clean_row(11, 302, coun_cd="09007", addr_city_cd="09007010", household_type_cd="99"),
        _clean_row(12, 401, coun_cd="99", addr_city_cd="99", household_type_cd="1"),
        _clean_row(13, 402, coun_cd="NA", addr_city_cd="NA", household_type_cd="2"),
        _clean_row(14, 403, coun_cd="63000", addr_city_cd="99", household_type_cd="3"),
    ]
    snapshot_id = _prepare_passing_snapshot(tmp_path, rows)

    silver_cfg = _make_silver_config(tmp_path)
    gold_cfg = _make_gold_config(tmp_path)
    result = build_gold_marts(snapshot_id, gold_cfg)
    assert result.is_success is True, result.dbt_output
    assert result.build is not None

    # 驗證 dbt 專案包含粒度與對帳 singular tests 並已隨 dbt build 通過
    manifest = json.loads(result.build.manifest_path.read_text(encoding="utf-8"))
    test_names = {
        node["name"]
        for node in manifest["nodes"].values()
        if node.get("resource_type") == "test"
    }
    assert {
        "assert_township_household_profile_granularity",
        "assert_township_household_profile_reconciles",
        "assert_county_household_profile_reconciles",
    }.issubset(test_names)

    township_table = read_gold_mart(snapshot_id, TOWNSHIP_HOUSEHOLD_PROFILE_MART, gold_cfg)
    county_table = read_gold_mart(snapshot_id, COUNTY_HOUSEHOLD_PROFILE_MART, gold_cfg)
    silver_households = read_silver_households(snapshot_id, silver_cfg)

    # 保留代碼前導零為字串型態，且無任何未知家戶型態或未知區域代碼混入
    assert pa.types.is_string(township_table.schema.field("coun_cd").type)
    assert pa.types.is_string(township_table.schema.field("addr_city_cd").type)
    assert pa.types.is_string(township_table.schema.field("household_type_cd").type)

    # 粒度：3 個有效鄉鎮市區 × 7 種型態 = 21 列；2 個有效縣市 × 7 種型態 = 14 列
    assert township_table.num_rows == 3 * len(HOUSEHOLD_TYPE_CODES)
    assert county_table.num_rows == 2 * len(HOUSEHOLD_TYPE_CODES)

    township_rows = township_table.to_pylist()
    county_rows = county_table.to_pylist()
    assert {r["household_type_cd"] for r in township_rows} == set(HOUSEHOLD_TYPE_CODES)
    assert {r["addr_city_cd"] for r in township_rows} == {"09007010", "63000010", "63000020"}
    assert {r["coun_cd"] for r in county_rows} == {"09007", "63000"}

    # 驗證每列皆帶資料版本、基準日與快照 ID
    for r in (*township_rows, *county_rows):
        assert r["snapshot_id"] == snapshot_id
        assert r["data_version"] == "2023H1"
        assert r["reference_date"] == date(2023, 6, 30)

    # 手算驗證各鄉鎮市區的分子、有效母數、缺值數、總計與比率
    by_township = {(r["addr_city_cd"], r["household_type_cd"]): r for r in township_rows}
    expected_townships: dict[str, tuple[str, int, int, int, dict[str, int]]] = {
        "63000010": ("63000", 3, 2, 5, {"1": 2, "5": 1}),
        "63000020": ("63000", 2, 0, 2, {"1": 1, "2": 1}),
        "09007010": ("09007", 0, 2, 2, {}),
    }
    for city_cd, (exp_coun, exp_valid, exp_missing, exp_total, exp_nums) in (
        expected_townships.items()
    ):
        for code in HOUSEHOLD_TYPE_CODES:
            row = by_township[(city_cd, code)]
            exp_num = exp_nums.get(code, 0)
            assert row["coun_cd"] == exp_coun
            assert row["household_count"] == exp_num
            assert row["valid_household_count"] == exp_valid
            assert row["missing_household_count"] == exp_missing
            assert row["total_household_count"] == exp_total
            assert row["valid_household_count"] + row["missing_household_count"] == exp_total
            if exp_valid == 0:
                assert row["household_type_ratio"] is None
            else:
                assert row["household_type_ratio"] == pytest.approx(exp_num / exp_valid)

        assert sum(by_township[(city_cd, c)]["household_count"] for c in HOUSEHOLD_TYPE_CODES) == (
            exp_valid
        )

    # 手算驗證縣市總覽的分子、有效母數、缺值數、總計、鄉鎮數與比率
    by_county = {(r["coun_cd"], r["household_type_cd"]): r for r in county_rows}
    expected_counties: dict[str, tuple[int, int, int, int, dict[str, int]]] = {
        "63000": (2, 5, 2, 7, {"1": 3, "2": 1, "5": 1}),
        "09007": (1, 0, 2, 2, {}),
    }
    for coun_cd, (exp_twns, exp_valid, exp_missing, exp_total, exp_nums) in (
        expected_counties.items()
    ):
        for code in HOUSEHOLD_TYPE_CODES:
            row = by_county[(coun_cd, code)]
            exp_num = exp_nums.get(code, 0)
            assert row["township_count"] == exp_twns
            assert row["household_count"] == exp_num
            assert row["valid_household_count"] == exp_valid
            assert row["missing_household_count"] == exp_missing
            assert row["total_household_count"] == exp_total
            assert row["valid_household_count"] + row["missing_household_count"] == exp_total
            if exp_valid == 0:
                assert row["household_type_ratio"] is None
            else:
                assert row["household_type_ratio"] == pytest.approx(exp_num / exp_valid)

    # 對帳回 Silver 來源總家戶數（有效區域單元家戶 9 戶 + 無效/缺值區域家戶 3 戶 = 12 戶）
    silver_hh_rows = silver_households.to_pylist()
    missing_area_hh = sum(
        1
        for h in silver_hh_rows
        if h["coun_cd"] in (None, "99") or h["addr_city_cd"] in (None, "99")
    )
    township_total_sum = sum(
        by_township[(city_cd, "1")]["total_household_count"] for city_cd in expected_townships
    )
    county_total_sum = sum(
        by_county[(coun_cd, "1")]["total_household_count"] for coun_cd in expected_counties
    )
    assert missing_area_hh == 3
    assert township_total_sum == 9
    assert county_total_sum == township_total_sum
    assert township_total_sum + missing_area_hh == silver_households.num_rows == 12


def test_failed_quality_gate_blocks_gold_build_without_polluting_existing_gold(tmp_path: Path):
    good_snap = _prepare_passing_snapshot(
        tmp_path,
        [
            _clean_row(1, 100, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1"),
            _clean_row(2, 200, coun_cd="63000", addr_city_cd="63000010", household_type_cd="2"),
        ],
        filename="MOI_PEOPLE_HOUSE_DTL_SIMULATION_good.csv",
    )
    gold_cfg = _make_gold_config(tmp_path)
    good_res = build_gold_marts(good_snap, gold_cfg)
    assert good_res.is_success is True and good_res.build is not None
    good_township_before = read_gold_mart(good_snap, TOWNSHIP_HOUSEHOLD_PROFILE_MART, gold_cfg)

    # 故意送入重複 person_sn 的結構性 ERROR 快照
    bad_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_bad.csv"
    _write_rows_csv(
        bad_csv,
        [
            _clean_row(1, 100, gender_cd="1"),
            _clean_row(1, 100, gender_cd="2"),
        ],
    )
    bad_snap_obj = ingest_bronze_snapshot(bad_csv, _make_bronze_config(tmp_path)).snapshot
    assert bad_snap_obj is not None
    bad_report = evaluate_quality_gate(bad_snap_obj.snapshot_id, _make_quality_config(tmp_path))
    assert bad_report.gate_passed is False

    bad_res = build_gold_marts(bad_snap_obj.snapshot_id, gold_cfg)
    assert bad_res.is_success is False
    assert bad_res.outcome == "quality_gate_failed"
    assert bad_res.build is None
    assert bad_res.dbt_returncode is None
    assert get_gold_build(bad_snap_obj.snapshot_id, gold_cfg) is None
    assert not (gold_cfg.gold_dir / "snapshots" / bad_snap_obj.snapshot_id).exists()

    # 既有合格 Gold 結果完全不受影響
    assert list_gold_builds(gold_cfg) == [good_res.build]
    assert read_gold_mart(good_snap, TOWNSHIP_HOUSEHOLD_PROFILE_MART, gold_cfg).equals(
        good_township_before
    )

    # 尚未執行品質閘門的快照不得建置 Gold
    untested_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_untested.csv"
    _write_rows_csv(untested_csv, [_clean_row(10, 900)])
    untested_snap = ingest_bronze_snapshot(untested_csv, _make_bronze_config(tmp_path)).snapshot
    assert untested_snap is not None
    with pytest.raises(KeyError):
        build_gold_marts(untested_snap.snapshot_id, gold_cfg)


def test_gold_config_loads_from_example_yaml():
    example_yaml = Path(__file__).resolve().parents[1] / "config" / "config.example.yaml"
    cfg = GoldConfig.from_yaml(example_yaml)
    assert cfg.gold_dir == Path("data/gold")
    assert cfg.duckdb_path == Path("data/warehouse.duckdb")
    assert cfg.dbt_project_dir.is_dir()
    assert (cfg.dbt_project_dir / "dbt_project.yml").is_file()


def test_commercial_marts_schema_and_lineage_exclude_sensitive_identity_columns(tmp_path: Path):
    rows = [
        _clean_row(
            1,
            100,
            coun_cd="63000",
            addr_city_cd="63000010",
            household_type_cd="1",
            disability_lv="1",
            low_type_cd="L",
        ),
        _clean_row(
            2,
            200,
            coun_cd="09007",
            addr_city_cd="09007010",
            household_type_cd="3",
            disability_lv="0",
            low_type_cd="M",
        ),
    ]
    snapshot_id = _prepare_passing_snapshot(tmp_path, rows)
    gold_cfg = _make_gold_config(tmp_path)

    result = build_gold_marts(snapshot_id, gold_cfg)
    assert result.is_success is True, result.dbt_output
    assert result.build is not None

    # 1. dbt 本身亦包含商業 mart 敏感欄位排除測試並通過
    manifest = json.loads(result.build.manifest_path.read_text(encoding="utf-8"))
    dbt_test_names = {
        node["name"]
        for node in manifest["nodes"].values()
        if node.get("resource_type") == "test"
    }
    assert "assert_commercial_marts_exclude_sensitive_columns" in dbt_test_names

    # 2. 完整治理稽核涵蓋所有商業 mart（DuckDB / Parquet / manifest）與完整上游 lineage
    audit = audit_commercial_lineage(
        manifest_path=result.build.manifest_path,
        duckdb_path=gold_cfg.duckdb_path,
        mart_paths=result.build.mart_paths,
    )
    assert audit.is_clean is True, audit.violations
    assert set(audit.commercial_marts) == {
        "model.moi_area_insight.mart_township_household_profile",
        "model.moi_area_insight.mart_county_household_profile",
    }
    assert {
        "model.moi_area_insight.mart_township_household_profile",
        "model.moi_area_insight.mart_county_household_profile",
        "model.moi_area_insight.stg_silver_households",
        "model.moi_area_insight.stg_silver_area_units",
        "source.moi_area_insight.silver.simulated_households",
        "source.moi_area_insight.silver.area_units",
    }.issubset(set(audit.inspected_lineage_nodes))

    # 3. 驗證所有 staging 檢視（含 stg_silver_persons）亦不含 disability_lv 或 low_type_cd
    with duckdb.connect(str(gold_cfg.duckdb_path), read_only=True) as con:
        for view_name in ("stg_silver_households", "stg_silver_persons", "stg_silver_area_units"):
            cols = {
                str(r[0]).lower()
                for r in con.execute(f'DESCRIBE "{gold_cfg.gold_schema}"."{view_name}"').fetchall()
            }
            assert "low_type_cd" not in cols
            assert "disability_lv" not in cols
            assert "new_disability_category" not in cols


def test_commercial_lineage_audit_catches_sensitive_column_leaks_and_select_star(tmp_path: Path):
    """反向測試：確認治理檢查不是恆真測試，能攔截敏感欄位進入 schema、SQL、source 或 SELECT *。"""
    duckdb_path = tmp_path / "audit.duckdb"
    mart_parquet = tmp_path / "mart_fake.parquet"
    pq.write_table(
        pa.table({"addr_city_cd": ["63000010"], "indigenous_cd": ["1"]}),
        mart_parquet,
    )

    with duckdb.connect(str(duckdb_path)) as con:
        con.execute("CREATE SCHEMA gold")
        con.execute(
            "CREATE TABLE gold.mart_fake AS SELECT '63000010' AS addr_city_cd, 'L' AS low_type_cd"
        )
        con.execute(
            "CREATE VIEW gold.stg_fake AS SELECT '63000010' AS addr_city_cd, '1' AS disability_lv"
        )

    fake_manifest = {
        "nodes": {
            "model.moi_area_insight.mart_fake": {
                "resource_type": "model",
                "name": "mart_fake",
                "alias": "mart_fake",
                "schema": "gold",
                "tags": ["commercial_mart"],
                "config": {"materialized": "table", "meta": {"mart_domain": "commercial"}},
                "columns": {"addr_city_cd": {}, "low_type_cd": {}},
                "raw_code": "SELECT addr_city_cd, low_type_cd FROM {{ ref('stg_fake') }}",
                "compiled_code": "SELECT addr_city_cd, low_type_cd FROM gold.stg_fake",
            },
            "model.moi_area_insight.stg_fake": {
                "resource_type": "model",
                "name": "stg_fake",
                "alias": "stg_fake",
                "schema": "gold",
                "tags": [],
                "config": {"materialized": "view", "meta": {}},
                "columns": {"addr_city_cd": {}, "disability_lv": {}},
                "raw_code": "SELECT * FROM {{ source('silver', 'simulated_persons') }}",
                "compiled_code": "SELECT * FROM read_parquet('x.parquet')",
            },
        },
        "sources": {
            "source.moi_area_insight.silver.simulated_persons": {
                "resource_type": "source",
                "name": "simulated_persons",
                "columns": {"person_sn": {}, "new_disability_category": {}},
            }
        },
        "parent_map": {
            "model.moi_area_insight.mart_fake": ["model.moi_area_insight.stg_fake"],
            "model.moi_area_insight.stg_fake": [
                "source.moi_area_insight.silver.simulated_persons"
            ],
        },
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(fake_manifest), encoding="utf-8")

    audit = audit_commercial_lineage(
        manifest_path=manifest_path,
        duckdb_path=duckdb_path,
        mart_paths={"mart_fake": mart_parquet},
    )

    assert audit.is_clean is False
    codes = {v.code for v in audit.violations}
    assert {
        "sensitive_column_in_duckdb_schema",
        "sensitive_column_in_parquet_schema",
        "sensitive_column_in_manifest_columns",
        "sensitive_column_in_lineage_sql",
        "select_star_in_commercial_lineage",
    }.issubset(codes)
    offending_cols = {v.column for v in audit.violations if v.column is not None}
    assert {"low_type_cd", "disability_lv", "new_disability_category", "indigenous_cd"}.issubset(
        offending_cols
    )


def test_prepare_dbt_fixture_supports_direct_dbt_build_and_docs_generate(tmp_path: Path):
    work_dir = tmp_path / "ci_dbt"
    env_file = tmp_path / "github_env.txt"
    prepared = prepare_dbt_fixture(
        work_dir=work_dir,
        n_households=10,
        seed=7,
        env_file=env_file,
    )

    assert prepared.duckdb_path.is_file()
    assert (prepared.silver_snapshot_dir / "simulated_households.parquet").is_file()
    assert (prepared.silver_snapshot_dir / "simulated_persons.parquet").is_file()
    assert (prepared.silver_snapshot_dir / "area_units.parquet").is_file()

    env_lines = dict(
        line.split("=", 1)
        for line in env_file.read_text(encoding="utf-8").splitlines()
        if "=" in line
    )
    assert env_lines["MOI_DUCKDB_PATH"] == prepared.duckdb_path.resolve().as_posix()
    assert env_lines["MOI_SILVER_SNAPSHOT_DIR"] == prepared.silver_snapshot_dir.resolve().as_posix()

    dbt_bin = str(Path(sys.executable).parent / ("dbt.exe" if sys.platform == "win32" else "dbt"))
    target_dir = tmp_path / "dbt_target"
    logs_dir = tmp_path / "dbt_logs"
    dbt_env = os.environ.copy()
    dbt_env.update(env_lines)
    dbt_env["DBT_PROFILES_DIR"] = DEFAULT_DBT_PROJECT_DIR.resolve().as_posix()

    base_args = [
        "--project-dir",
        str(DEFAULT_DBT_PROJECT_DIR.resolve()),
        "--profiles-dir",
        str(DEFAULT_DBT_PROJECT_DIR.resolve()),
        "--target-path",
        str(target_dir.resolve()),
        "--log-path",
        str(logs_dir.resolve()),
    ]
    build_proc = subprocess.run(
        [dbt_bin, "build", *base_args],
        env=dbt_env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    assert build_proc.returncode == 0, build_proc.stdout + build_proc.stderr
    assert "Deprecation" not in (build_proc.stdout + build_proc.stderr)

    docs_proc = subprocess.run(
        [dbt_bin, "docs", "generate", *base_args],
        env=dbt_env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    assert docs_proc.returncode == 0, docs_proc.stdout + docs_proc.stderr
    assert (target_dir / "manifest.json").is_file()
    assert (target_dir / "catalog.json").is_file()

    audit = audit_commercial_lineage(
        manifest_path=target_dir / "manifest.json",
        duckdb_path=prepared.duckdb_path,
    )
    assert audit.is_clean is True, audit.violations



