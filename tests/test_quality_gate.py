import csv
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from moi_pipeline.bronze import (
    BronzeConfig,
    ingest_bronze_snapshot,
    read_bronze_raw,
    read_bronze_typed,
)
from moi_pipeline.quality import (
    QualityConfig,
    evaluate_quality_gate,
    get_latest_quality_report,
    list_quality_runs,
    read_effective_households,
    read_effective_persons,
    read_quality_rule_results,
    read_quarantine_records,
)
from moi_pipeline.silver import (
    SilverConfig,
    build_silver_models,
    read_silver_households,
    read_silver_persons,
)
from moi_pipeline.source_schema import SOURCE_COLUMN_NAMES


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


def _make_quality_config(tmp_path: Path, *, include_village: bool = False) -> QualityConfig:
    return QualityConfig(
        quality_dir=tmp_path / "quality",
        duckdb_path=tmp_path / "warehouse.duckdb",
        include_village=include_village,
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
    """回傳完全無缺值、無未知代碼、無邏輯異常的乾淨基準列。"""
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


def test_clean_snapshot_produces_three_tier_rule_summary_contract(tmp_path: Path):
    rows = [
        _clean_row(1, 100),
        _clean_row(2, 100, gender_cd="2", birthday_date="1988-09-01"),
        _clean_row(
            3,
            200,
            coun_cd="09007",
            addr_city_cd="09007010",
            addr_village_cd="09007010001",
            birthday_date="2005-03-10",
            movein_date="2005-03-10",
            first_child_birthday="2023-06-30",
            first_own_house_year="0",
            move_cnt="0",
            child_cnt="0",
            b_area="0.00",
            b_age="0",
        ),
    ]
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_clean.csv"
    _write_rows_csv(source_csv, rows)

    bronze_cfg = _make_bronze_config(tmp_path)
    snap = ingest_bronze_snapshot(source_csv, bronze_cfg).snapshot
    assert snap is not None

    silver_cfg = _make_silver_config(tmp_path)
    silver_res = build_silver_models(snap.snapshot_id, silver_cfg)
    assert silver_res.is_success is True

    quality_cfg = _make_quality_config(tmp_path)
    report = evaluate_quality_gate(snap.snapshot_id, quality_cfg)

    assert report.gate_passed is True
    assert report.status == "passed"
    assert report.snapshot_id == snap.snapshot_id
    assert report.data_version == "2023H1"
    assert report.reference_date == date(2023, 6, 30)
    assert report.has_errors is False
    assert report.has_quarantines is False
    assert report.has_warnings is True  # 永遠記錄已知官方文件差異（ADR-0006）
    assert report.quarantine_record_count == 0
    assert report.quarantine_records_path is not None
    assert report.quarantine_records_path.is_file()

    # 規則結果涵蓋 ERROR / QUARANTINE / WARNING 三級
    severities = {r.severity for r in report.rule_results}
    assert severities == {"ERROR", "QUARANTINE", "WARNING"}

    # 每條規則均記錄檢查筆數、失敗筆數、比率與嚴重度且數學一致
    for rule in report.rule_results:
        assert rule.checked_count >= 0
        assert 0 <= rule.failed_count <= rule.checked_count
        expected_rate = 0.0 if rule.checked_count == 0 else rule.failed_count / rule.checked_count
        assert rule.failure_rate == pytest.approx(expected_rate)
        assert rule.passed == (rule.failed_count == 0)

    by_rule = {r.rule_id: r for r in report.rule_results}
    assert by_rule["person_sn_unique"].severity == "ERROR"
    assert by_rule["person_sn_unique"].checked_count == 3
    assert by_rule["person_sn_unique"].failed_count == 0
    assert by_rule["household_building_consistent"].severity == "ERROR"
    assert by_rule["household_building_consistent"].checked_count == 2
    assert by_rule["household_building_consistent"].failed_count == 0

    assert by_rule["birthday_after_reference_date"].severity == "QUARANTINE"
    assert by_rule["birthday_after_reference_date"].checked_count == 3
    assert by_rule["birthday_after_reference_date"].failed_count == 0
    assert by_rule["first_own_house_year_before_birth_year"].checked_count == 2  # 排除 0（未持屋）
    assert by_rule["first_own_house_year_before_birth_year"].failed_count == 0
    assert by_rule["negative_b_age"].checked_count == 2  # 家戶粒度
    assert by_rule["negative_b_age"].failed_count == 0

    assert by_rule["known_source_doc_discrepancy"].severity == "WARNING"
    assert by_rule["known_source_doc_discrepancy"].checked_count == 29
    assert by_rule["known_source_doc_discrepancy"].failed_count == 1
    assert by_rule["known_source_doc_discrepancy"].failure_rate == pytest.approx(1 / 29)
    assert by_rule["missing_area_unit_code"].failed_count == 0
    assert by_rule["missing_person_attributes"].failed_count == 0

    # 持久化至 DuckDB 與 Parquet 的結果一致
    latest = get_latest_quality_report(snap.snapshot_id, quality_cfg)
    assert latest == report
    rule_table = read_quality_rule_results(snap.snapshot_id, quality_cfg)
    assert pq.read_table(report.rule_results_path).equals(rule_table)
    assert rule_table.num_rows == len(report.rule_results)
    assert set(rule_table.column_names) >= {
        "run_id",
        "snapshot_id",
        "data_version",
        "reference_date",
        "rule_id",
        "severity",
        "entity",
        "affected_column",
        "checked_count",
        "failed_count",
        "failure_rate",
        "passed",
        "description",
    }

    with pytest.raises(KeyError):
        evaluate_quality_gate("unknown_snapshot_id", quality_cfg)


def test_duplicate_person_sn_triggers_error_without_polluting_existing_passing_snapshot(
    tmp_path: Path,
):
    bronze_cfg = _make_bronze_config(tmp_path)
    silver_cfg = _make_silver_config(tmp_path)
    quality_cfg = _make_quality_config(tmp_path)

    # 先建立一份合格快照
    good_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_good.csv"
    _write_rows_csv(good_csv, [_clean_row(1, 100), _clean_row(2, 200)])
    good_snap = ingest_bronze_snapshot(good_csv, bronze_cfg).snapshot
    assert good_snap is not None
    assert build_silver_models(good_snap.snapshot_id, silver_cfg).is_success is True
    good_report = evaluate_quality_gate(good_snap.snapshot_id, quality_cfg)
    assert good_report.gate_passed is True

    # 再送入含重複 person_sn 的刻意破壞 fixture
    dup_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_dup_person.csv"
    _write_rows_csv(
        dup_csv,
        [
            _clean_row(1, 100, gender_cd="1"),
            _clean_row(1, 100, gender_cd="2"),  # 重複 person_sn
            _clean_row(2, 200, gender_cd="1"),
        ],
    )
    dup_snap = ingest_bronze_snapshot(dup_csv, bronze_cfg).snapshot
    assert dup_snap is not None
    assert build_silver_models(dup_snap.snapshot_id, silver_cfg).outcome == "granularity_failed"

    bad_report = evaluate_quality_gate(dup_snap.snapshot_id, quality_cfg)

    assert bad_report.gate_passed is False
    assert bad_report.status == "failed"
    assert bad_report.has_errors is True
    assert bad_report.quarantine_records_path is None
    assert bad_report.quarantine_record_count == 0
    assert bad_report.rule_results_path.is_file()

    by_rule = {r.rule_id: r for r in bad_report.rule_results}
    dup_rule = by_rule["person_sn_unique"]
    assert dup_rule.severity == "ERROR"
    assert dup_rule.checked_count == 2  # 2 個唯一 person_sn（1 與 2）
    assert dup_rule.failed_count == 1  # person_sn=1 重複
    assert dup_rule.failure_rate == pytest.approx(0.5)
    assert dup_rule.passed is False

    # 未通過閘門的快照不得讀取隔離檔或有效母數檢視
    with pytest.raises(FileNotFoundError):
        read_quarantine_records(dup_snap.snapshot_id, quality_cfg)
    with pytest.raises(ValueError):
        read_effective_persons(dup_snap.snapshot_id, quality_cfg)
    with pytest.raises(ValueError):
        read_effective_households(dup_snap.snapshot_id, quality_cfg)

    # 既有合格快照的品質結果完全不受影響
    assert get_latest_quality_report(good_snap.snapshot_id, quality_cfg) == good_report


def test_null_keys_and_conflicting_household_address_profile_building_trigger_errors(
    tmp_path: Path,
):
    rows = [
        _clean_row("NA", 100),  # 缺少 person_sn
        _clean_row(2, "NA"),  # 缺少 household_sn
        _clean_row(
            3,
            200,
            addr_city_cd="63000010",
            addr_village_cd="63000010001",
            household_type_cd="5",
            b_area="50.00",
            is_in_active_fault="0",
        ),
        _clean_row(
            4,
            200,
            addr_city_cd="65000010",  # 同戶地址衝突（值對值）
            addr_village_cd="NA",  # 同戶村里衝突（值對 NULL）
            household_type_cd="1",  # 同戶家戶型態衝突
            b_area="90.00",  # 同戶建物面積衝突
            is_in_active_fault="1",  # 同戶環境暴露衝突
        ),
        _clean_row(5, 300),  # 無衝突家戶
    ]
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_hh_conflicts.csv"
    _write_rows_csv(source_csv, rows)

    bronze_cfg = _make_bronze_config(tmp_path)
    snap = ingest_bronze_snapshot(source_csv, bronze_cfg).snapshot
    assert snap is not None

    quality_cfg = _make_quality_config(tmp_path)
    report = evaluate_quality_gate(snap.snapshot_id, quality_cfg)

    assert report.gate_passed is False
    assert report.status == "failed"
    by_rule = {r.rule_id: r for r in report.rule_results}

    assert by_rule["person_sn_not_null"].severity == "ERROR"
    assert by_rule["person_sn_not_null"].checked_count == 5
    assert by_rule["person_sn_not_null"].failed_count == 1
    assert by_rule["person_sn_not_null"].failure_rate == pytest.approx(1 / 5)

    assert by_rule["household_sn_not_null"].severity == "ERROR"
    assert by_rule["household_sn_not_null"].checked_count == 5
    assert by_rule["household_sn_not_null"].failed_count == 1
    assert by_rule["household_sn_not_null"].failure_rate == pytest.approx(1 / 5)

    # 非空 household_sn 共 3 戶（100, 200, 300），其中 200 在地址、家戶、建物屬性皆衝突
    for rule_id in (
        "household_address_consistent",
        "household_profile_consistent",
        "household_building_consistent",
    ):
        rule = by_rule[rule_id]
        assert rule.severity == "ERROR"
        assert rule.checked_count == 3
        assert rule.failed_count == 1
        assert rule.failure_rate == pytest.approx(1 / 3)
        assert rule.passed is False


def test_area_hierarchy_conflicts_trigger_error_including_optional_village_rule(
    tmp_path: Path,
):
    rows = [
        _clean_row(1, 100, coun_cd="63000", addr_city_cd="63000010", addr_village_cd="63000010001"),
        _clean_row(2, 200, coun_cd="65000", addr_city_cd="63000010", addr_village_cd="63000010001"),
        _clean_row(3, 300, coun_cd="09007", addr_city_cd="09007010", addr_village_cd="09007010001"),
    ]
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_area_conflict.csv"
    _write_rows_csv(source_csv, rows)

    bronze_cfg = _make_bronze_config(tmp_path)
    snap = ingest_bronze_snapshot(source_csv, bronze_cfg).snapshot
    assert snap is not None

    quality_cfg = _make_quality_config(tmp_path, include_village=True)
    report = evaluate_quality_gate(snap.snapshot_id, quality_cfg)

    assert report.gate_passed is False
    by_rule = {r.rule_id: r for r in report.rule_results}

    assert by_rule["area_unit_county_consistent"].severity == "ERROR"
    assert by_rule["area_unit_county_consistent"].checked_count == 2
    assert by_rule["area_unit_county_consistent"].failed_count == 1
    assert by_rule["area_unit_county_consistent"].failure_rate == pytest.approx(0.5)

    assert by_rule["village_parent_consistent"].severity == "ERROR"
    assert by_rule["village_parent_consistent"].checked_count == 2
    assert by_rule["village_parent_consistent"].failed_count == 1
    assert by_rule["village_parent_consistent"].failure_rate == pytest.approx(0.5)


def test_evaluate_without_silver_build_raises_key_error_for_structurally_valid_snapshot(
    tmp_path: Path,
):
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_no_silver.csv"
    _write_rows_csv(source_csv, [_clean_row(1, 100)])

    bronze_cfg = _make_bronze_config(tmp_path)
    snap = ingest_bronze_snapshot(source_csv, bronze_cfg).snapshot
    assert snap is not None

    quality_cfg = _make_quality_config(tmp_path)
    with pytest.raises(KeyError):
        evaluate_quality_gate(snap.snapshot_id, quality_cfg)
    assert get_latest_quality_report(snap.snapshot_id, quality_cfg) is None


def test_quarantine_flags_date_and_negative_anomalies_while_preserving_source_values(
    tmp_path: Path,
):
    hh_clean = {"b_area": "80.00", "b_age": "10"}
    hh_neg_age = {"b_area": "60.00", "b_age": "-3"}
    hh_neg_area = {"b_area": "-12.50", "b_age": "20"}
    hh_zero_boundary = {"b_area": "0.00", "b_age": "0"}

    rows = [
        # person 1 (hh 100): 未來生日（基準日為 2023-06-30）
        _clean_row(
            1,
            100,
            birthday_date="2023-07-01",
            movein_date="NA",
            first_child_birthday="NA",
            first_own_house_year="0",
            **hh_clean,
        ),
        # person 2 (hh 100): 遷入早於出生
        _clean_row(
            2,
            100,
            birthday_date="1990-05-10",
            movein_date="1990-05-09",
            first_child_birthday="2015-01-01",
            first_own_house_year="2015",
            **hh_clean,
        ),
        # person 3 (hh 200): 第一個小孩生日早於本人生日；同戶屋齡為負
        _clean_row(
            3,
            200,
            birthday_date="1990-05-10",
            movein_date="1990-05-10",  # 同日屬合法邊界
            first_child_birthday="1989-12-31",
            first_own_house_year="1990",  # 同年屬合法邊界
            **hh_neg_age,
        ),
        # person 4 (hh 200): 初次持屋年份早於出生年份；與 person 3 同戶以驗證家戶粒度不重複計數
        _clean_row(
            4,
            200,
            birthday_date="1990-05-10",
            movein_date="2010-01-01",
            first_child_birthday="NA",
            first_own_house_year="1989",
            **hh_neg_age,
        ),
        # person 5 (hh 300): 負值遷徙次數與負值子女數；同戶面積為負
        _clean_row(
            5,
            300,
            birthday_date="1985-04-12",
            movein_date="2010-01-01",
            first_child_birthday="NA",
            first_own_house_year="0",  # 0 代表未持屋，不得誤判為持屋早於出生
            move_cnt="-1",
            child_cnt="-2",
            **hh_neg_area,
        ),
        # person 6 (hh 400): 完全合法與 0 值邊界（基準日生日、0 次、0 屋齡、0.00 面積）
        _clean_row(
            6,
            400,
            birthday_date="2023-06-30",
            movein_date="2023-06-30",
            first_child_birthday="NA",
            first_own_house_year="0",
            move_cnt="0",
            child_cnt="0",
            **hh_zero_boundary,
        ),
    ]
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_quarantine.csv"
    _write_rows_csv(source_csv, rows)

    bronze_cfg = _make_bronze_config(tmp_path)
    snap = ingest_bronze_snapshot(source_csv, bronze_cfg).snapshot
    assert snap is not None

    silver_cfg = _make_silver_config(tmp_path)
    assert build_silver_models(snap.snapshot_id, silver_cfg).is_success is True

    # 執行品質閘門前快照 Bronze 與 Silver 原值
    bronze_raw_before = read_bronze_raw(snap.snapshot_id, bronze_cfg)
    bronze_typed_before = read_bronze_typed(snap.snapshot_id, bronze_cfg)
    silver_persons_before = read_silver_persons(snap.snapshot_id, silver_cfg)
    silver_households_before = read_silver_households(snap.snapshot_id, silver_cfg)

    quality_cfg = _make_quality_config(tmp_path)
    report = evaluate_quality_gate(snap.snapshot_id, quality_cfg)

    # QUARANTINE 不阻擋流程，且所有異常規則皆精準計數
    assert report.gate_passed is True
    assert report.status == "passed"
    assert report.has_errors is False
    assert report.has_quarantines is True
    assert report.quarantine_record_count == 8

    by_rule = {r.rule_id: r for r in report.rule_results}
    expected_quarantine_stats = {
        "birthday_after_reference_date": (6, 1),
        "movein_before_birthday": (5, 1),  # person 1 movein_date 為 NULL
        "first_child_birthday_before_birthday": (2, 1),  # 僅 person 2, 3 有值
        "first_own_house_year_before_birth_year": (3, 1),  # 僅 person 2, 3, 4 非 0
        "negative_move_cnt": (6, 1),
        "negative_child_cnt": (6, 1),
        "negative_b_age": (4, 1),  # 4 戶（hh 200 含 2 人但家戶層只計 1 戶）
        "negative_b_area": (4, 1),
    }
    for rule_id, (exp_checked, exp_failed) in expected_quarantine_stats.items():
        rule = by_rule[rule_id]
        assert rule.severity == "QUARANTINE"
        assert rule.checked_count == exp_checked, rule_id
        assert rule.failed_count == exp_failed, rule_id
        assert rule.failure_rate == pytest.approx(exp_failed / exp_checked), rule_id
        assert rule.passed is False

    # 驗證欄位級隔離紀錄 Parquet 內容與原始異常值
    quarantine_table = read_quarantine_records(snap.snapshot_id, quality_cfg)
    assert report.quarantine_records_path is not None
    assert pq.read_table(report.quarantine_records_path).equals(quarantine_table)
    q_records = {
        (r["entity"], r["entity_key"], r["affected_column"], r["rule_id"]): r
        for r in quarantine_table.to_pylist()
    }
    assert len(q_records) == 8
    assert (
        q_records[
            ("simulated_persons", 1, "birthday_date", "birthday_after_reference_date")
        ]["raw_value"]
        == "2023-07-01"
    )
    assert (
        q_records[("simulated_persons", 2, "movein_date", "movein_before_birthday")]["raw_value"]
        == "1990-05-09"
    )
    assert (
        q_records[
            (
                "simulated_persons",
                3,
                "first_child_birthday",
                "first_child_birthday_before_birthday",
            )
        ]["raw_value"]
        == "1989-12-31"
    )
    assert (
        q_records[
            (
                "simulated_persons",
                4,
                "first_own_house_year",
                "first_own_house_year_before_birth_year",
            )
        ]["raw_value"]
        == "1989"
    )
    assert (
        q_records[("simulated_persons", 5, "move_cnt", "negative_move_cnt")]["raw_value"] == "-1"
    )
    assert (
        q_records[("simulated_persons", 5, "child_cnt", "negative_child_cnt")]["raw_value"] == "-2"
    )
    assert (
        q_records[("simulated_households", 200, "b_age", "negative_b_age")]["raw_value"] == "-3"
    )
    assert (
        q_records[("simulated_households", 300, "b_area", "negative_b_area")]["raw_value"]
        == "-12.5"
    )
    assert all(r["reason"] and r["severity"] == "QUARANTINE" for r in q_records.values())

    # 管線在任何情況下都不得自動修改 Bronze 與 Silver 的異常原值
    assert read_bronze_raw(snap.snapshot_id, bronze_cfg).equals(bronze_raw_before)
    assert read_bronze_typed(snap.snapshot_id, bronze_cfg).equals(bronze_typed_before)
    assert read_silver_persons(snap.snapshot_id, silver_cfg).equals(silver_persons_before)
    assert read_silver_households(snap.snapshot_id, silver_cfg).equals(silver_households_before)

    silver_persons_by_id = {r["person_sn"]: r for r in silver_persons_before.to_pylist()}
    assert silver_persons_by_id[1]["birthday_date"] == date(2023, 7, 1)
    assert silver_persons_by_id[2]["movein_date"] == date(1990, 5, 9)
    assert silver_persons_by_id[3]["first_child_birthday"] == date(1989, 12, 31)
    assert silver_persons_by_id[4]["first_own_house_year"] == 1989
    assert silver_persons_by_id[5]["move_cnt"] == -1
    assert silver_persons_by_id[5]["child_cnt"] == -2

    silver_hh_by_id = {r["household_sn"]: r for r in silver_households_before.to_pylist()}
    assert silver_hh_by_id[200]["b_age"] == -3
    assert silver_hh_by_id[300]["b_area"] == -12.5


def test_quarantine_excludes_only_affected_columns_from_denominators_without_dropping_rows(
    tmp_path: Path,
):
    rows = [
        # person 1 (hh 100): 僅 movein_date 異常；同列其餘欄位與家戶均正常
        _clean_row(
            1,
            100,
            birthday_date="1990-05-10",
            movein_date="1985-01-01",
            move_cnt="2",
            child_cnt="1",
            b_area="80.00",
            b_age="10",
        ),
        # person 2 (hh 200): 僅 move_cnt 異常；家戶僅 b_age 為負、b_area 正常
        _clean_row(
            2,
            200,
            birthday_date="1988-03-01",
            movein_date="2015-01-01",
            move_cnt="-4",
            child_cnt="2",
            b_area="65.00",
            b_age="-5",
        ),
        # person 3 (hh 300): 個人全正常；家戶僅 b_area 為負、b_age 正常
        _clean_row(
            3,
            300,
            birthday_date="1980-01-01",
            movein_date="2005-06-01",
            move_cnt="3",
            child_cnt="0",
            b_area="-20.00",
            b_age="25",
        ),
    ]
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_effective.csv"
    _write_rows_csv(source_csv, rows)

    bronze_cfg = _make_bronze_config(tmp_path)
    snap = ingest_bronze_snapshot(source_csv, bronze_cfg).snapshot
    assert snap is not None

    silver_cfg = _make_silver_config(tmp_path)
    assert build_silver_models(snap.snapshot_id, silver_cfg).is_success is True

    quality_cfg = _make_quality_config(tmp_path)
    report = evaluate_quality_gate(snap.snapshot_id, quality_cfg)
    assert report.gate_passed is True

    eff_persons = read_effective_persons(snap.snapshot_id, quality_cfg)
    eff_households = read_effective_households(snap.snapshot_id, quality_cfg)

    # 絕對不刪除整列：總列數維持與 Silver 一致
    assert eff_persons.num_rows == 3
    assert eff_households.num_rows == 3

    persons_by_id = {r["person_sn"]: r for r in eff_persons.to_pylist()}
    # person 1：僅 movein_date 退出母數，birthday_date / move_cnt / child_cnt 保留有效值
    assert persons_by_id[1]["movein_date"] is None
    assert persons_by_id[1]["birthday_date"] == date(1990, 5, 10)
    assert persons_by_id[1]["move_cnt"] == 2
    assert persons_by_id[1]["child_cnt"] == 1
    # person 2：僅 move_cnt 退出母數，movein_date / child_cnt 保留有效值
    assert persons_by_id[2]["move_cnt"] is None
    assert persons_by_id[2]["movein_date"] == date(2015, 1, 1)
    assert persons_by_id[2]["child_cnt"] == 2
    # person 3：無隔離欄位，全部保留
    assert persons_by_id[3]["movein_date"] == date(2005, 6, 1)
    assert persons_by_id[3]["move_cnt"] == 3

    # 各欄位有效母數互不干擾
    assert sum(r["movein_date"] is not None for r in persons_by_id.values()) == 2
    assert sum(r["move_cnt"] is not None for r in persons_by_id.values()) == 2
    assert sum(r["birthday_date"] is not None for r in persons_by_id.values()) == 3
    assert sum(r["child_cnt"] is not None for r in persons_by_id.values()) == 3

    hh_by_id = {r["household_sn"]: r for r in eff_households.to_pylist()}
    # hh 200：僅 b_age 退出母數，b_area 保留 65.0
    assert hh_by_id[200]["b_age"] is None
    assert hh_by_id[200]["b_area"] == 65.0
    assert hh_by_id[200]["household_type_cd"] == "5"
    # hh 300：僅 b_area 退出母數，b_age 保留 25
    assert hh_by_id[300]["b_area"] is None
    assert hh_by_id[300]["b_age"] == 25
    # hh 100：全保留
    assert hh_by_id[100]["b_area"] == 80.0
    assert hh_by_id[100]["b_age"] == 10

    assert sum(r["b_age"] is not None for r in hh_by_id.values()) == 2
    assert sum(r["b_area"] is not None for r in hh_by_id.values()) == 2
    assert sum(r["household_type_cd"] is not None for r in hh_by_id.values()) == 3


def test_effective_views_equal_silver_when_no_quarantine_records_exist(tmp_path: Path):
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_zero_q.csv"
    _write_rows_csv(source_csv, [_clean_row(1, 100), _clean_row(2, 200)])

    bronze_cfg = _make_bronze_config(tmp_path)
    snap = ingest_bronze_snapshot(source_csv, bronze_cfg).snapshot
    assert snap is not None

    silver_cfg = _make_silver_config(tmp_path)
    assert build_silver_models(snap.snapshot_id, silver_cfg).is_success is True

    quality_cfg = _make_quality_config(tmp_path)
    report = evaluate_quality_gate(snap.snapshot_id, quality_cfg)
    assert report.gate_passed is True
    assert report.quarantine_record_count == 0

    assert read_effective_persons(snap.snapshot_id, quality_cfg).equals(
        read_silver_persons(snap.snapshot_id, silver_cfg)
    )
    assert read_effective_households(snap.snapshot_id, quality_cfg).equals(
        read_silver_households(snap.snapshot_id, silver_cfg)
    )


def test_legal_missing_values_and_doc_discrepancy_trigger_warning_without_blocking(
    tmp_path: Path,
):
    rows = [
        # hh 100 / person 1: 全欄位具明確有效值
        _clean_row(1, 100),
        # hh 200 / person 2: 官方未知代碼（區域 99、樓層 99、環境 2/4/2、出生地 99）與村里 NA
        _clean_row(
            2,
            200,
            coun_cd="99",
            addr_city_cd="99",
            addr_village_cd="NA",
            floor_group_cd="99",
            is_in_active_fault="2",
            is_in_lique_faction="4",
            is_in_dip_slope="2",
            birth_place_cd="99",
        ),
        # hh 300 / person 3: 村里 99、面積 NA、教育 6、持屋 99、子女日期 NA
        _clean_row(
            3,
            300,
            addr_village_cd="99",
            b_area="NA",
            education_cd="6",
            having_house_type_cd="99",
            first_child_birthday="NA",
        ),
        # hh 400 / person 4: 縣市 NA、坡地標記 NA；個人屬性全有效
        _clean_row(
            4,
            400,
            coun_cd="NA",
            is_in_dip_slope="NA",
        ),
    ]
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_warning.csv"
    _write_rows_csv(source_csv, rows)

    bronze_cfg = _make_bronze_config(tmp_path)
    snap = ingest_bronze_snapshot(source_csv, bronze_cfg).snapshot
    assert snap is not None

    silver_cfg = _make_silver_config(tmp_path)
    assert build_silver_models(snap.snapshot_id, silver_cfg).is_success is True

    quality_cfg = _make_quality_config(tmp_path)
    report = evaluate_quality_gate(snap.snapshot_id, quality_cfg)

    # WARNING 不阻擋流程，也不得誤判為 ERROR 或 QUARANTINE
    assert report.gate_passed is True
    assert report.status == "passed"
    assert report.has_errors is False
    assert report.has_quarantines is False
    assert report.has_warnings is True
    assert report.quarantine_record_count == 0

    by_rule = {r.rule_id: r for r in report.rule_results}

    doc_rule = by_rule["known_source_doc_discrepancy"]
    assert doc_rule.severity == "WARNING"
    assert doc_rule.checked_count == 29
    assert doc_rule.failed_count == 1
    assert doc_rule.failure_rate == pytest.approx(1 / 29)
    assert "new_disability_category" in doc_rule.description
    assert "disability_lv" in doc_rule.description

    for rule_id in (
        "missing_area_unit_code",
        "missing_village_code",
        "missing_building_attributes",
        "missing_hazard_flags",
        "missing_person_attributes",
    ):
        rule = by_rule[rule_id]
        assert rule.severity == "WARNING", rule_id
        assert rule.checked_count == 4, rule_id
        assert rule.failed_count == 2, rule_id
        assert rule.failure_rate == pytest.approx(0.5), rule_id
        assert rule.passed is False, rule_id


def test_audit_history_snapshot_isolation_and_dynamic_reference_date(tmp_path: Path):
    bronze_2023 = _make_bronze_config(tmp_path, data_version="2023H1")
    bronze_2024 = BronzeConfig(
        bronze_dir=tmp_path / "bronze",
        duckdb_path=tmp_path / "warehouse.duckdb",
        data_version="2024H1",
        reference_date=date(2024, 6, 30),
    )
    silver_cfg = _make_silver_config(tmp_path)
    quality_cfg = _make_quality_config(tmp_path)

    # 同一位 2023-12-01 出生者在 2023H1 屬未來生日，在 2024H1 屬合法生日
    csv_2023 = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv"
    _write_rows_csv(
        csv_2023,
        [
            _clean_row(
                1,
                100,
                birthday_date="2023-12-01",
                movein_date="NA",
                first_child_birthday="NA",
                first_own_house_year="0",
            )
        ],
    )
    csv_2024 = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2024H1.csv"
    _write_rows_csv(
        csv_2024,
        [
            _clean_row(
                2,
                200,
                birthday_date="2023-12-01",
                movein_date="NA",
                first_child_birthday="NA",
                first_own_house_year="0",
            )
        ],
    )

    snap_2023 = ingest_bronze_snapshot(csv_2023, bronze_2023).snapshot
    snap_2024 = ingest_bronze_snapshot(csv_2024, bronze_2024).snapshot
    assert snap_2023 is not None and snap_2024 is not None
    assert build_silver_models(snap_2023.snapshot_id, silver_cfg).is_success is True
    assert build_silver_models(snap_2024.snapshot_id, silver_cfg).is_success is True

    run_2023_first = evaluate_quality_gate(snap_2023.snapshot_id, quality_cfg)
    run_2023_second = evaluate_quality_gate(snap_2023.snapshot_id, quality_cfg)
    run_2024 = evaluate_quality_gate(snap_2024.snapshot_id, quality_cfg)

    assert run_2023_first.run_id != run_2023_second.run_id
    assert get_latest_quality_report(snap_2023.snapshot_id, quality_cfg) == run_2023_second
    assert get_latest_quality_report(snap_2024.snapshot_id, quality_cfg) == run_2024

    runs = list_quality_runs(quality_cfg)
    assert [r.run_id for r in runs] == [
        run_2023_first.run_id,
        run_2023_second.run_id,
        run_2024.run_id,
    ]

    r23_by_id = {r.rule_id: r for r in run_2023_second.rule_results}
    r24_by_id = {r.rule_id: r for r in run_2024.rule_results}
    assert r23_by_id["birthday_after_reference_date"].failed_count == 1
    assert r24_by_id["birthday_after_reference_date"].failed_count == 0
    assert run_2023_second.quarantine_record_count == 1
    assert run_2024.quarantine_record_count == 0

    assert get_latest_quality_report("missing_snapshot", quality_cfg) is None
    with pytest.raises(KeyError):
        read_quality_rule_results("missing_snapshot", quality_cfg)
    with pytest.raises(KeyError):
        read_quarantine_records("missing_snapshot", quality_cfg)
    with pytest.raises(KeyError):
        read_effective_persons("missing_snapshot", quality_cfg)
    with pytest.raises(KeyError):
        read_effective_households("missing_snapshot", quality_cfg)


def test_quality_config_loads_from_yaml_example_and_validates_flags(tmp_path: Path):
    example_yaml = Path(__file__).resolve().parents[1] / "config" / "config.example.yaml"
    config = QualityConfig.from_yaml(example_yaml)

    assert config.quality_dir == Path("data/quality")
    assert config.duckdb_path == Path("data/warehouse.duckdb")
    assert config.include_village is False

    custom_yaml = tmp_path / "custom.yaml"
    custom_yaml.write_text(
        "quality_dir: custom/quality\nduckdb_path: custom/wh.duckdb\ninclude_village: true\n",
        encoding="utf-8",
    )
    custom_cfg = QualityConfig.from_yaml(custom_yaml)
    assert custom_cfg.quality_dir == Path("custom/quality")
    assert custom_cfg.duckdb_path == Path("custom/wh.duckdb")
    assert custom_cfg.include_village is True

    invalid_yaml = tmp_path / "invalid.yaml"
    invalid_yaml.write_text(
        "quality_dir: custom/quality\nduckdb_path: custom/wh.duckdb\ninclude_village: 'yes'\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        QualityConfig.from_yaml(invalid_yaml)
