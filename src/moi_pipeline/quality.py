"""三級品質閘門規則引擎（ERROR / QUARANTINE / WARNING）。

針對已登錄的 Bronze 快照與其 Silver 模型產出可稽核的品質結果：
- ERROR：結構性問題（主鍵缺值／重複、同戶共同欄位不一致、區域階層衝突），判定執行不合格並阻止發布；
- QUARANTINE：跨欄位邏輯異常與負值，保留 Bronze／Silver 原值並記錄欄位級隔離紀錄，
  只讓受影響欄位退出相應母數而不刪除整列；
- WARNING：合法缺值（NULL 與官方未知代碼）及已知官方文件差異（ADR-0006），
  允許流程繼續但顯式揭露資料限制。

管線在任何情況下都不自動猜測或覆寫來源中的異常日期與數值（見 docs/adr/0004）。
"""

from __future__ import annotations

import os
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from moi_pipeline import __version__ as PIPELINE_VERSION
from moi_pipeline._duckdb_utils import (
    column_conflict_expr,
    materialize_typed_source,
    sql_literal,
    valid_area_codes_predicate,
    write_query_to_parquet,
)
from moi_pipeline.bronze import BronzeSnapshot, fetch_snapshot
from moi_pipeline.silver import SilverBuild, fetch_silver_build
from moi_pipeline.source_schema import (
    HOUSEHOLD_ADDRESS_COLUMNS,
    HOUSEHOLD_BUILDING_ATTRIBUTE_COLUMNS,
    HOUSEHOLD_LEVEL_COLUMNS,
    HOUSEHOLD_PROFILE_COLUMNS,
    PERSON_ATTRIBUTE_COLUMNS,
    SOURCE_COLUMN_NAMES,
    UNKNOWN_AREA_CODE,
    UNKNOWN_BIRTH_PLACE_CODE,
    UNKNOWN_EDUCATION_CODE,
    UNKNOWN_FLOOR_GROUP_CODE,
    UNKNOWN_HAVING_HOUSE_TYPE_CODE,
    UNKNOWN_HAZARD_FLAG_CODE,
    UNKNOWN_LIQUE_FACTION_CODE,
)

QualitySeverity = Literal["ERROR", "QUARANTINE", "WARNING"]
QualityGateStatus = Literal["passed", "failed"]
QualityEntity = Literal[
    "simulated_persons",
    "simulated_households",
    "area_units",
    "area_villages",
    "source_schema",
]

RULE_RESULTS_FILENAME = "quality_rule_results.parquet"
QUARANTINE_RECORDS_FILENAME = "quality_quarantine_records.parquet"


@dataclass(frozen=True)
class QualityConfig:
    quality_dir: Path
    duckdb_path: Path
    include_village: bool = False
    pipeline_version: str = PIPELINE_VERSION

    @classmethod
    def from_yaml(cls, path: Path) -> QualityConfig:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"Config YAML must be a mapping: {path}")
        include_village = raw.get("include_village", False)
        if not isinstance(include_village, bool):
            raise ValueError(f"Invalid include_village in {path}: {include_village!r}")
        return cls(
            quality_dir=Path(raw["quality_dir"]),
            duckdb_path=Path(raw["duckdb_path"]),
            include_village=include_village,
        )


@dataclass(frozen=True)
class QualityRuleResult:
    rule_id: str
    severity: QualitySeverity
    entity: QualityEntity
    affected_column: str
    checked_count: int
    failed_count: int
    failure_rate: float
    passed: bool
    description: str


@dataclass(frozen=True)
class QualityGateResult:
    run_id: str
    snapshot_id: str
    data_version: str
    reference_date: date
    evaluated_at: datetime
    pipeline_version: str
    status: QualityGateStatus
    rule_results: tuple[QualityRuleResult, ...]
    rule_results_path: Path
    quarantine_records_path: Path | None
    quarantine_record_count: int

    @property
    def gate_passed(self) -> bool:
        return self.status == "passed"

    @property
    def has_errors(self) -> bool:
        return any(r.severity == "ERROR" and r.failed_count > 0 for r in self.rule_results)

    @property
    def has_quarantines(self) -> bool:
        return any(r.severity == "QUARANTINE" and r.failed_count > 0 for r in self.rule_results)

    @property
    def has_warnings(self) -> bool:
        return any(r.severity == "WARNING" and r.failed_count > 0 for r in self.rule_results)


@dataclass(frozen=True)
class _QuarantineRuleSpec:
    rule_id: str
    entity: Literal["simulated_persons", "simulated_households"]
    entity_key_column: Literal["person_sn", "household_sn"]
    affected_column: str
    checked_predicate: str
    failed_predicate: str
    description: str
    reason: str


@dataclass(frozen=True)
class _WarningRuleSpec:
    rule_id: str
    entity: Literal["simulated_persons", "simulated_households"]
    affected_column: str
    failed_predicate: str
    description: str


_QUARANTINE_RULE_SPECS: tuple[_QuarantineRuleSpec, ...] = (
    _QuarantineRuleSpec(
        rule_id="birthday_after_reference_date",
        entity="simulated_persons",
        entity_key_column="person_sn",
        affected_column="birthday_date",
        checked_predicate="birthday_date IS NOT NULL",
        failed_predicate="birthday_date IS NOT NULL AND birthday_date > {ref_date}",
        description="模擬人口出生日期不得晚於資料基準日（保留原值並隔離受影響欄位）",
        reason="出生日期晚於資料基準日",
    ),
    _QuarantineRuleSpec(
        rule_id="movein_before_birthday",
        entity="simulated_persons",
        entity_key_column="person_sn",
        affected_column="movein_date",
        checked_predicate="movein_date IS NOT NULL AND birthday_date IS NOT NULL",
        failed_predicate=(
            "movein_date IS NOT NULL AND birthday_date IS NOT NULL AND movein_date < birthday_date"
        ),
        description="模擬人口遷入日期不得早於出生日期（保留原值並隔離受影響欄位）",
        reason="遷入日期早於出生日期",
    ),
    _QuarantineRuleSpec(
        rule_id="first_child_birthday_before_birthday",
        entity="simulated_persons",
        entity_key_column="person_sn",
        affected_column="first_child_birthday",
        checked_predicate="first_child_birthday IS NOT NULL AND birthday_date IS NOT NULL",
        failed_predicate=(
            "first_child_birthday IS NOT NULL AND birthday_date IS NOT NULL "
            "AND first_child_birthday < birthday_date"
        ),
        description="模擬人口第一個小孩生日不得早於本人生日（保留原值並隔離受影響欄位）",
        reason="第一個小孩生日早於本人生日",
    ),
    _QuarantineRuleSpec(
        rule_id="first_own_house_year_before_birth_year",
        entity="simulated_persons",
        entity_key_column="person_sn",
        affected_column="first_own_house_year",
        checked_predicate=(
            "first_own_house_year IS NOT NULL AND first_own_house_year <> 0 "
            "AND birthday_date IS NOT NULL"
        ),
        failed_predicate=(
            "first_own_house_year IS NOT NULL AND first_own_house_year <> 0 "
            "AND birthday_date IS NOT NULL "
            "AND first_own_house_year < EXTRACT(YEAR FROM birthday_date)"
        ),
        description=(
            "模擬人口初次持屋年份（排除 0 未持屋）不得早於出生年份（保留原值並隔離受影響欄位）"
        ),
        reason="初次持屋年份早於出生年份",
    ),
    _QuarantineRuleSpec(
        rule_id="negative_move_cnt",
        entity="simulated_persons",
        entity_key_column="person_sn",
        affected_column="move_cnt",
        checked_predicate="move_cnt IS NOT NULL",
        failed_predicate="move_cnt IS NOT NULL AND move_cnt < 0",
        description="模擬人口遷徙次數不得為負值（保留原值並隔離受影響欄位）",
        reason="遷徙次數為負值",
    ),
    _QuarantineRuleSpec(
        rule_id="negative_child_cnt",
        entity="simulated_persons",
        entity_key_column="person_sn",
        affected_column="child_cnt",
        checked_predicate="child_cnt IS NOT NULL",
        failed_predicate="child_cnt IS NOT NULL AND child_cnt < 0",
        description="模擬人口子女數不得為負值（保留原值並隔離受影響欄位）",
        reason="子女數為負值",
    ),
    _QuarantineRuleSpec(
        rule_id="negative_b_age",
        entity="simulated_households",
        entity_key_column="household_sn",
        affected_column="b_age",
        checked_predicate="b_age IS NOT NULL",
        failed_predicate="b_age IS NOT NULL AND b_age < 0",
        description="戶籍所在建物屋齡不得為負值（保留原值並隔離受影響欄位）",
        reason="戶籍所在建物屋齡為負值",
    ),
    _QuarantineRuleSpec(
        rule_id="negative_b_area",
        entity="simulated_households",
        entity_key_column="household_sn",
        affected_column="b_area",
        checked_predicate="b_area IS NOT NULL",
        failed_predicate="b_area IS NOT NULL AND b_area < 0",
        description="戶籍所在建物面積不得為負值（保留原值並隔離受影響欄位）",
        reason="戶籍所在建物面積為負值",
    ),
)


def _person_missing_predicate() -> str:
    null_checks = [f'"{col}" IS NULL' for col in PERSON_ATTRIBUTE_COLUMNS]
    unknown_checks = [
        f"birth_place_cd = '{UNKNOWN_BIRTH_PLACE_CODE}'",
        f"education_cd = '{UNKNOWN_EDUCATION_CODE}'",
        f"having_house_type_cd = '{UNKNOWN_HAVING_HOUSE_TYPE_CODE}'",
    ]
    return " OR ".join([*null_checks, *unknown_checks])


_WARNING_RULE_SPECS: tuple[_WarningRuleSpec, ...] = (
    _WarningRuleSpec(
        rule_id="missing_area_unit_code",
        entity="simulated_households",
        affected_column="coun_cd,addr_city_cd",
        failed_predicate=(
            f"coun_cd IS NULL OR coun_cd = '{UNKNOWN_AREA_CODE}' "
            f"OR addr_city_cd IS NULL OR addr_city_cd = '{UNKNOWN_AREA_CODE}'"
        ),
        description=(
            "模擬家戶缺少有效縣市或鄉鎮市區代碼（NULL 或代碼 99），將於區域單元彙整時列為缺值"
        ),
    ),
    _WarningRuleSpec(
        rule_id="missing_village_code",
        entity="simulated_households",
        affected_column="addr_village_cd",
        failed_predicate=(
            f"addr_village_cd IS NULL OR addr_village_cd = '{UNKNOWN_AREA_CODE}'"
        ),
        description="模擬家戶缺少有效村里代碼（NULL 或代碼 99）；MVP 預設以鄉鎮市區為主要區域單元",
    ),
    _WarningRuleSpec(
        rule_id="missing_building_attributes",
        entity="simulated_households",
        affected_column="floor_group_cd,purpose_group_cd,materials_group_cd,b_area,b_age",
        failed_predicate=(
            "floor_group_cd IS NULL "
            f"OR floor_group_cd = '{UNKNOWN_FLOOR_GROUP_CODE}' "
            "OR purpose_group_cd IS NULL "
            "OR materials_group_cd IS NULL "
            "OR b_area IS NULL "
            "OR b_age IS NULL"
        ),
        description=(
            "模擬家戶之戶籍所在建物屬性含合法缺值或未知代碼（樓層 99），計算摘要時不混入有效母數"
        ),
    ),
    _WarningRuleSpec(
        rule_id="missing_hazard_flags",
        entity="simulated_households",
        affected_column="is_in_active_fault,is_in_lique_faction,is_in_dip_slope",
        failed_predicate=(
            "is_in_active_fault IS NULL "
            f"OR is_in_active_fault = '{UNKNOWN_HAZARD_FLAG_CODE}' "
            "OR is_in_lique_faction IS NULL "
            f"OR is_in_lique_faction = '{UNKNOWN_LIQUE_FACTION_CODE}' "
            "OR is_in_dip_slope IS NULL "
            f"OR is_in_dip_slope = '{UNKNOWN_HAZARD_FLAG_CODE}'"
        ),
        description="模擬家戶之營運風險暴露標記含合法缺值或未知代碼（2／4），計算比率時不混入有效母數",
    ),
    _WarningRuleSpec(
        rule_id="missing_person_attributes",
        entity="simulated_persons",
        affected_column=",".join(PERSON_ATTRIBUTE_COLUMNS),
        failed_predicate=_person_missing_predicate(),
        description="模擬人口屬性含合法缺值或未知代碼（出生地 99、教育程度 6、持屋型態 99）",
    ),
)

_RUN_SELECT_COLS = """
    run_id,
    snapshot_id,
    data_version,
    reference_date,
    evaluated_at,
    pipeline_version,
    status,
    rule_results_path,
    quarantine_records_path,
    quarantine_record_count
"""

_RULE_SELECT_COLS = """
    rule_id,
    severity,
    entity,
    affected_column,
    checked_count,
    failed_count,
    failure_rate,
    passed,
    description
"""


def _connect(duckdb_path: Path) -> duckdb.DuckDBPyConnection:
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(duckdb_path))
    con.execute("SET TimeZone = 'UTC'")
    _ensure_metadata_tables(con)
    return con


def _ensure_metadata_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS quality")
    con.execute("CREATE SEQUENCE IF NOT EXISTS quality.run_seq START 1")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS quality.runs (
            seq BIGINT DEFAULT nextval('quality.run_seq'),
            run_id VARCHAR PRIMARY KEY,
            snapshot_id VARCHAR NOT NULL,
            data_version VARCHAR NOT NULL,
            reference_date DATE NOT NULL,
            evaluated_at TIMESTAMPTZ NOT NULL,
            pipeline_version VARCHAR NOT NULL,
            status VARCHAR NOT NULL,
            rule_results_path VARCHAR NOT NULL,
            quarantine_records_path VARCHAR,
            quarantine_record_count BIGINT NOT NULL
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS quality.rule_results (
            run_id VARCHAR NOT NULL,
            rule_order INTEGER NOT NULL,
            snapshot_id VARCHAR NOT NULL,
            data_version VARCHAR NOT NULL,
            reference_date DATE NOT NULL,
            rule_id VARCHAR NOT NULL,
            severity VARCHAR NOT NULL,
            entity VARCHAR NOT NULL,
            affected_column VARCHAR NOT NULL,
            checked_count BIGINT NOT NULL,
            failed_count BIGINT NOT NULL,
            failure_rate DOUBLE NOT NULL,
            passed BOOLEAN NOT NULL,
            description VARCHAR NOT NULL,
            PRIMARY KEY (run_id, rule_id)
        )
        """
    )


def _make_rule_result(
    *,
    rule_id: str,
    severity: QualitySeverity,
    entity: QualityEntity,
    affected_column: str,
    checked_count: int,
    failed_count: int,
    description: str,
) -> QualityRuleResult:
    failure_rate = 0.0 if checked_count == 0 else failed_count / checked_count
    return QualityRuleResult(
        rule_id=rule_id,
        severity=severity,
        entity=entity,
        affected_column=affected_column,
        checked_count=checked_count,
        failed_count=failed_count,
        failure_rate=failure_rate,
        passed=failed_count == 0,
        description=description,
    )


def _group_conflict_expr(columns: tuple[str, ...]) -> str:
    return " OR ".join(column_conflict_expr(col) for col in columns)


def _evaluate_error_rules(
    con: duckdb.DuckDBPyConnection, *, include_village: bool
) -> list[QualityRuleResult]:
    """在 Bronze 契約轉型資料上執行結構性 ERROR 規則。"""
    results: list[QualityRuleResult] = []

    key_row = con.execute(
        """
        SELECT
            COUNT(*) AS total_rows,
            COUNT(*) FILTER (WHERE person_sn IS NULL) AS null_persons,
            COUNT(*) FILTER (WHERE household_sn IS NULL) AS null_households,
            COUNT(DISTINCT person_sn) AS distinct_persons
        FROM _quality_typed_source
        """
    ).fetchone()
    assert key_row is not None
    total_rows, null_persons, null_households, distinct_persons = (int(v) for v in key_row)

    results.append(
        _make_rule_result(
            rule_id="person_sn_not_null",
            severity="ERROR",
            entity="simulated_persons",
            affected_column="person_sn",
            checked_count=total_rows,
            failed_count=null_persons,
            description="模擬人口主鍵 person_sn 不得為 NULL",
        )
    )
    results.append(
        _make_rule_result(
            rule_id="household_sn_not_null",
            severity="ERROR",
            entity="simulated_households",
            affected_column="household_sn",
            checked_count=total_rows,
            failed_count=null_households,
            description="模擬家戶主鍵 household_sn 不得為 NULL",
        )
    )

    dup_row = con.execute(
        """
        SELECT COUNT(*) FROM (
            SELECT person_sn
            FROM _quality_typed_source
            WHERE person_sn IS NOT NULL
            GROUP BY person_sn
            HAVING COUNT(*) > 1
        )
        """
    ).fetchone()
    assert dup_row is not None
    dup_persons = int(dup_row[0])
    results.append(
        _make_rule_result(
            rule_id="person_sn_unique",
            severity="ERROR",
            entity="simulated_persons",
            affected_column="person_sn",
            checked_count=distinct_persons,
            failed_count=dup_persons,
            description="模擬人口主鍵 person_sn 必須唯一，不得重複",
        )
    )

    hh_row = con.execute(
        f"""
        WITH hh_flags AS (
            SELECT
                household_sn,
                ({_group_conflict_expr(HOUSEHOLD_ADDRESS_COLUMNS)}) AS addr_conflict,
                ({_group_conflict_expr(HOUSEHOLD_PROFILE_COLUMNS)}) AS profile_conflict,
                ({_group_conflict_expr(HOUSEHOLD_BUILDING_ATTRIBUTE_COLUMNS)}) AS bldg_conflict
            FROM _quality_typed_source
            WHERE household_sn IS NOT NULL
            GROUP BY household_sn
        )
        SELECT
            COUNT(*) AS distinct_households,
            COUNT(*) FILTER (WHERE addr_conflict) AS addr_conflicts,
            COUNT(*) FILTER (WHERE profile_conflict) AS profile_conflicts,
            COUNT(*) FILTER (WHERE bldg_conflict) AS bldg_conflicts
        FROM hh_flags
        """
    ).fetchone()
    assert hh_row is not None
    distinct_hh, addr_conflicts, profile_conflicts, bldg_conflicts = (int(v) for v in hh_row)

    results.append(
        _make_rule_result(
            rule_id="household_address_consistent",
            severity="ERROR",
            entity="simulated_households",
            affected_column=",".join(HOUSEHOLD_ADDRESS_COLUMNS),
            checked_count=distinct_hh,
            failed_count=addr_conflicts,
            description="相同 household_sn 之戶籍地址欄位必須一致",
        )
    )
    results.append(
        _make_rule_result(
            rule_id="household_profile_consistent",
            severity="ERROR",
            entity="simulated_households",
            affected_column=",".join(HOUSEHOLD_PROFILE_COLUMNS),
            checked_count=distinct_hh,
            failed_count=profile_conflicts,
            description="相同 household_sn 之模擬家戶共同屬性必須一致",
        )
    )
    results.append(
        _make_rule_result(
            rule_id="household_building_consistent",
            severity="ERROR",
            entity="simulated_households",
            affected_column=",".join(HOUSEHOLD_BUILDING_ATTRIBUTE_COLUMNS),
            checked_count=distinct_hh,
            failed_count=bldg_conflicts,
            description="相同 household_sn 之戶籍所在建物屬性必須一致",
        )
    )

    valid_township_pred = valid_area_codes_predicate("addr_city_cd", "coun_cd")
    area_row = con.execute(
        f"""
        WITH area_groups AS (
            SELECT addr_city_cd, COUNT(DISTINCT coun_cd) > 1 AS has_conflict
            FROM _quality_typed_source
            WHERE {valid_township_pred}
            GROUP BY addr_city_cd
        )
        SELECT
            COUNT(*) AS distinct_townships,
            COUNT(*) FILTER (WHERE has_conflict) AS conflict_townships
        FROM area_groups
        """
    ).fetchone()
    assert area_row is not None
    distinct_townships, conflict_townships = int(area_row[0]), int(area_row[1])
    results.append(
        _make_rule_result(
            rule_id="area_unit_county_consistent",
            severity="ERROR",
            entity="area_units",
            affected_column="addr_city_cd",
            checked_count=distinct_townships,
            failed_count=conflict_townships,
            description="相同有效鄉鎮市區代碼僅能對應單一縣市代碼",
        )
    )

    if include_village:
        valid_village_pred = valid_area_codes_predicate(
            "addr_village_cd", "addr_city_cd", "coun_cd"
        )
        village_row = con.execute(
            f"""
            WITH village_groups AS (
                SELECT
                    addr_village_cd,
                    (COUNT(DISTINCT addr_city_cd) > 1 OR COUNT(DISTINCT coun_cd) > 1)
                        AS has_conflict
                FROM _quality_typed_source
                WHERE {valid_village_pred}
                GROUP BY addr_village_cd
            )
            SELECT
                COUNT(*) AS distinct_villages,
                COUNT(*) FILTER (WHERE has_conflict) AS conflict_villages
            FROM village_groups
            """
        ).fetchone()
        assert village_row is not None
        distinct_villages, conflict_villages = int(village_row[0]), int(village_row[1])
        results.append(
            _make_rule_result(
                rule_id="village_parent_consistent",
                severity="ERROR",
                entity="area_villages",
                affected_column="addr_village_cd",
                checked_count=distinct_villages,
                failed_count=conflict_villages,
                description="相同有效村里代碼僅能對應單一上層鄉鎮市區與縣市代碼",
            )
        )

    return results


def _evaluate_doc_discrepancy_warning(snapshot: BronzeSnapshot) -> QualityRuleResult:
    discrepancies = snapshot.known_doc_discrepancies
    affected = (
        ",".join(d.csv_column for d in discrepancies) if discrepancies else "none"
    )
    if discrepancies:
        summary = "；".join(
            f"文件 {d.doc_column} 對實檔 {d.csv_column}（{d.reference}）"
            for d in discrepancies
        )
        description = f"已知官方文件與實檔欄名差異（不阻擋流程）：{summary}"
    else:
        description = "未記錄已知官方文件與實檔欄名差異"
    return _make_rule_result(
        rule_id="known_source_doc_discrepancy",
        severity="WARNING",
        entity="source_schema",
        affected_column=affected,
        checked_count=len(SOURCE_COLUMN_NAMES),
        failed_count=len(discrepancies),
        description=description,
    )


def _evaluate_quarantine_rules_and_export(
    con: duckdb.DuckDBPyConnection,
    *,
    run_id: str,
    snapshot: BronzeSnapshot,
    silver_build: SilverBuild,
    dest_path: Path,
) -> tuple[list[QualityRuleResult], int]:
    """對 Silver 模型執行 QUARANTINE 規則，並原子寫出欄位級隔離紀錄 Parquet。"""
    ref_date_sql = f"DATE {sql_literal(snapshot.reference_date.isoformat())}"
    entity_paths: dict[Literal["simulated_persons", "simulated_households"], Path] = {
        "simulated_persons": silver_build.persons_path,
        "simulated_households": silver_build.households_path,
    }

    rule_results: list[QualityRuleResult] = []
    for entity, path in entity_paths.items():
        specs = [s for s in _QUARANTINE_RULE_SPECS if s.entity == entity]
        select_items: list[str] = []
        for idx, spec in enumerate(specs):
            checked_pred = spec.checked_predicate.format(ref_date=ref_date_sql)
            failed_pred = spec.failed_predicate.format(ref_date=ref_date_sql)
            select_items.append(f"COUNT(*) FILTER (WHERE {checked_pred}) AS chk_{idx}")
            select_items.append(f"COUNT(*) FILTER (WHERE {failed_pred}) AS fail_{idx}")
        row = con.execute(
            f"SELECT {', '.join(select_items)} FROM read_parquet(?)",
            [path.as_posix()],
        ).fetchone()
        assert row is not None
        for idx, spec in enumerate(specs):
            checked_count = int(row[idx * 2])
            failed_count = int(row[idx * 2 + 1])
            rule_results.append(
                _make_rule_result(
                    rule_id=spec.rule_id,
                    severity="QUARANTINE",
                    entity=spec.entity,
                    affected_column=spec.affected_column,
                    checked_count=checked_count,
                    failed_count=failed_count,
                    description=spec.description,
                )
            )

    union_parts: list[str] = []
    for spec in _QUARANTINE_RULE_SPECS:
        src_path = sql_literal(entity_paths[spec.entity].as_posix())
        failed_pred = spec.failed_predicate.format(ref_date=ref_date_sql)
        union_parts.append(
            f"""
            SELECT
                {sql_literal(run_id)} AS run_id,
                {sql_literal(snapshot.snapshot_id)} AS snapshot_id,
                {sql_literal(snapshot.data_version)} AS data_version,
                {ref_date_sql} AS reference_date,
                {sql_literal(spec.rule_id)} AS rule_id,
                'QUARANTINE' AS severity,
                {sql_literal(spec.entity)} AS entity,
                {sql_literal(spec.entity_key_column)} AS entity_key_column,
                CAST("{spec.entity_key_column}" AS BIGINT) AS entity_key,
                {sql_literal(spec.affected_column)} AS affected_column,
                CAST("{spec.affected_column}" AS VARCHAR) AS raw_value,
                {sql_literal(spec.reason)} AS reason
            FROM read_parquet({src_path})
            WHERE {failed_pred}
            """
        )

    quarantine_sql = (
        "SELECT * FROM ("
        + " UNION ALL ".join(union_parts)
        + ") ORDER BY entity ASC, entity_key ASC, affected_column ASC, rule_id ASC"
    )
    record_count = write_query_to_parquet(con, quarantine_sql, dest_path)
    return rule_results, record_count


def _evaluate_silver_warning_rules(
    con: duckdb.DuckDBPyConnection, silver_build: SilverBuild
) -> list[QualityRuleResult]:
    entity_paths: dict[Literal["simulated_persons", "simulated_households"], Path] = {
        "simulated_households": silver_build.households_path,
        "simulated_persons": silver_build.persons_path,
    }
    results_by_id: dict[str, QualityRuleResult] = {}
    for entity, path in entity_paths.items():
        specs = [s for s in _WARNING_RULE_SPECS if s.entity == entity]
        select_items = ["COUNT(*) AS total_rows"]
        for idx, spec in enumerate(specs):
            select_items.append(
                f"COUNT(*) FILTER (WHERE {spec.failed_predicate}) AS fail_{idx}"
            )
        row = con.execute(
            f"SELECT {', '.join(select_items)} FROM read_parquet(?)",
            [path.as_posix()],
        ).fetchone()
        assert row is not None
        total_rows = int(row[0])
        for idx, spec in enumerate(specs):
            failed_count = int(row[idx + 1])
            results_by_id[spec.rule_id] = _make_rule_result(
                rule_id=spec.rule_id,
                severity="WARNING",
                entity=spec.entity,
                affected_column=spec.affected_column,
                checked_count=total_rows,
                failed_count=failed_count,
                description=spec.description,
            )
    return [results_by_id[spec.rule_id] for spec in _WARNING_RULE_SPECS]


def _write_rule_results_parquet(
    *,
    run_id: str,
    snapshot: BronzeSnapshot,
    evaluated_at: datetime,
    rule_results: tuple[QualityRuleResult, ...],
    dest_path: Path,
) -> None:
    schema = pa.schema(
        [
            ("run_id", pa.string()),
            ("snapshot_id", pa.string()),
            ("data_version", pa.string()),
            ("reference_date", pa.date32()),
            ("evaluated_at", pa.timestamp("us", tz="UTC")),
            ("rule_id", pa.string()),
            ("severity", pa.string()),
            ("entity", pa.string()),
            ("affected_column", pa.string()),
            ("checked_count", pa.int64()),
            ("failed_count", pa.int64()),
            ("failure_rate", pa.float64()),
            ("passed", pa.bool_()),
            ("description", pa.string()),
        ]
    )
    table = pa.table(
        {
            "run_id": [run_id] * len(rule_results),
            "snapshot_id": [snapshot.snapshot_id] * len(rule_results),
            "data_version": [snapshot.data_version] * len(rule_results),
            "reference_date": [snapshot.reference_date] * len(rule_results),
            "evaluated_at": [evaluated_at] * len(rule_results),
            "rule_id": [r.rule_id for r in rule_results],
            "severity": [r.severity for r in rule_results],
            "entity": [r.entity for r in rule_results],
            "affected_column": [r.affected_column for r in rule_results],
            "checked_count": [r.checked_count for r in rule_results],
            "failed_count": [r.failed_count for r in rule_results],
            "failure_rate": [r.failure_rate for r in rule_results],
            "passed": [r.passed for r in rule_results],
            "description": [r.description for r in rule_results],
        },
        schema=schema,
    )
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_name(f".{dest_path.stem}.{uuid.uuid4().hex}.tmp.parquet")
    try:
        pq.write_table(table, tmp_path, compression="zstd")
        os.replace(tmp_path, dest_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def _persist_quality_run(
    con: duckdb.DuckDBPyConnection, result: QualityGateResult
) -> None:
    con.begin()
    try:
        con.execute(
            """
            INSERT INTO quality.runs (
                run_id, snapshot_id, data_version, reference_date, evaluated_at,
                pipeline_version, status, rule_results_path,
                quarantine_records_path, quarantine_record_count
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                result.run_id,
                result.snapshot_id,
                result.data_version,
                result.reference_date,
                result.evaluated_at,
                result.pipeline_version,
                result.status,
                str(result.rule_results_path),
                None
                if result.quarantine_records_path is None
                else str(result.quarantine_records_path),
                result.quarantine_record_count,
            ],
        )
        con.executemany(
            """
            INSERT INTO quality.rule_results (
                run_id, rule_order, snapshot_id, data_version, reference_date,
                rule_id, severity, entity, affected_column,
                checked_count, failed_count, failure_rate, passed, description
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                [
                    result.run_id,
                    idx,
                    result.snapshot_id,
                    result.data_version,
                    result.reference_date,
                    r.rule_id,
                    r.severity,
                    r.entity,
                    r.affected_column,
                    r.checked_count,
                    r.failed_count,
                    r.failure_rate,
                    r.passed,
                    r.description,
                ]
                for idx, r in enumerate(result.rule_results)
            ],
        )
        con.commit()
    except Exception:
        con.rollback()
        raise


def _fetch_rule_results_for_run(
    con: duckdb.DuckDBPyConnection, run_id: str
) -> tuple[QualityRuleResult, ...]:
    rows = con.execute(
        f"""
        SELECT {_RULE_SELECT_COLS}
        FROM quality.rule_results
        WHERE run_id = ?
        ORDER BY rule_order ASC
        """,
        [run_id],
    ).fetchall()
    return tuple(
        QualityRuleResult(
            rule_id=str(row[0]),
            severity=row[1],
            entity=row[2],
            affected_column=str(row[3]),
            checked_count=int(row[4]),
            failed_count=int(row[5]),
            failure_rate=float(row[6]),
            passed=bool(row[7]),
            description=str(row[8]),
        )
        for row in rows
    )


def _row_to_gate_result(
    con: duckdb.DuckDBPyConnection, row: tuple[Any, ...]
) -> QualityGateResult:
    run_id = str(row[0])
    ref_date = row[3]
    evaluated_at = row[4]
    assert isinstance(ref_date, date)
    assert isinstance(evaluated_at, datetime)
    return QualityGateResult(
        run_id=run_id,
        snapshot_id=str(row[1]),
        data_version=str(row[2]),
        reference_date=ref_date,
        evaluated_at=evaluated_at.astimezone(UTC),
        pipeline_version=str(row[5]),
        status=row[6],
        rule_results=_fetch_rule_results_for_run(con, run_id),
        rule_results_path=Path(str(row[7])),
        quarantine_records_path=None if row[8] is None else Path(str(row[8])),
        quarantine_record_count=int(row[9]),
    )


def evaluate_quality_gate(snapshot_id: str, config: QualityConfig) -> QualityGateResult:
    """對指定快照執行三級品質閘門並持久化稽核結果。"""
    with _connect(config.duckdb_path) as con:
        snapshot = fetch_snapshot(con, snapshot_id)
        if snapshot is None:
            raise KeyError(f"Unknown bronze snapshot_id: {snapshot_id}")

        run_id = uuid.uuid4().hex
        evaluated_at = datetime.now(UTC)
        snapshot_dir = config.quality_dir / "snapshots" / snapshot.snapshot_id
        rule_results_path = snapshot_dir / RULE_RESULTS_FILENAME
        candidate_quarantine_path = snapshot_dir / QUARANTINE_RECORDS_FILENAME

        materialize_typed_source(con, snapshot, "_quality_typed_source")
        error_results = _evaluate_error_rules(con, include_village=config.include_village)
        doc_warning = _evaluate_doc_discrepancy_warning(snapshot)
        has_error_failure = any(r.failed_count > 0 for r in error_results)

        if has_error_failure:
            all_results = tuple([*error_results, doc_warning])
            _write_rule_results_parquet(
                run_id=run_id,
                snapshot=snapshot,
                evaluated_at=evaluated_at,
                rule_results=all_results,
                dest_path=rule_results_path,
            )
            if candidate_quarantine_path.exists():
                candidate_quarantine_path.unlink()
            result = QualityGateResult(
                run_id=run_id,
                snapshot_id=snapshot.snapshot_id,
                data_version=snapshot.data_version,
                reference_date=snapshot.reference_date,
                evaluated_at=evaluated_at,
                pipeline_version=config.pipeline_version,
                status="failed",
                rule_results=all_results,
                rule_results_path=rule_results_path,
                quarantine_records_path=None,
                quarantine_record_count=0,
            )
            _persist_quality_run(con, result)
            return result

        silver_build = fetch_silver_build(con, snapshot.snapshot_id)
        if silver_build is None:
            raise KeyError(
                f"Unknown silver build for snapshot_id: {snapshot.snapshot_id}; "
                "請先執行 build_silver_models。"
            )
        if not (silver_build.persons_path.is_file() and silver_build.households_path.is_file()):
            raise FileNotFoundError(
                f"快照 '{snapshot.snapshot_id}' 的 Silver Parquet 檔案遺失，"
                "請重新建置 Silver 模型。"
            )

        quarantine_results, quarantine_count = _evaluate_quarantine_rules_and_export(
            con,
            run_id=run_id,
            snapshot=snapshot,
            silver_build=silver_build,
            dest_path=candidate_quarantine_path,
        )
        silver_warning_results = _evaluate_silver_warning_rules(con, silver_build)
        all_results = tuple(
            [*error_results, *quarantine_results, doc_warning, *silver_warning_results]
        )
        _write_rule_results_parquet(
            run_id=run_id,
            snapshot=snapshot,
            evaluated_at=evaluated_at,
            rule_results=all_results,
            dest_path=rule_results_path,
        )
        result = QualityGateResult(
            run_id=run_id,
            snapshot_id=snapshot.snapshot_id,
            data_version=snapshot.data_version,
            reference_date=snapshot.reference_date,
            evaluated_at=evaluated_at,
            pipeline_version=config.pipeline_version,
            status="passed",
            rule_results=all_results,
            rule_results_path=rule_results_path,
            quarantine_records_path=candidate_quarantine_path,
            quarantine_record_count=quarantine_count,
        )
        _persist_quality_run(con, result)
        return result


def fetch_latest_quality_report(
    con: duckdb.DuckDBPyConnection, snapshot_id: str
) -> QualityGateResult | None:
    """在既有 DuckDB 連線上查詢指定快照最新一次的品質閘門執行報告。"""
    _ensure_metadata_tables(con)
    row = con.execute(
        f"""
        SELECT {_RUN_SELECT_COLS}
        FROM quality.runs
        WHERE snapshot_id = ?
        ORDER BY seq DESC
        LIMIT 1
        """,
        [snapshot_id],
    ).fetchone()
    return None if row is None else _row_to_gate_result(con, row)


def get_latest_quality_report(
    snapshot_id: str, config: QualityConfig
) -> QualityGateResult | None:
    """查詢指定快照最新一次的品質閘門執行報告。"""
    with _connect(config.duckdb_path) as con:
        return fetch_latest_quality_report(con, snapshot_id)


def list_quality_runs(config: QualityConfig) -> list[QualityGateResult]:
    """依執行順序列出所有品質閘門執行稽核紀錄。"""
    with _connect(config.duckdb_path) as con:
        rows = con.execute(
            f"SELECT {_RUN_SELECT_COLS} FROM quality.runs ORDER BY seq ASC"
        ).fetchall()
        return [_row_to_gate_result(con, row) for row in rows]


def _require_latest_report(
    con: duckdb.DuckDBPyConnection, snapshot_id: str
) -> QualityGateResult:
    report = fetch_latest_quality_report(con, snapshot_id)
    if report is None:
        raise KeyError(f"Unknown quality report for snapshot_id: {snapshot_id}")
    return report


def read_quality_rule_results(snapshot_id: str, config: QualityConfig) -> pa.Table:
    """讀取指定快照最新一次的品質規則摘要 Parquet。"""
    with _connect(config.duckdb_path) as con:
        report = _require_latest_report(con, snapshot_id)
    return pq.read_table(report.rule_results_path)


def read_quarantine_records(snapshot_id: str, config: QualityConfig) -> pa.Table:
    """讀取指定快照最新一次的欄位級 QUARANTINE 隔離紀錄 Parquet。"""
    with _connect(config.duckdb_path) as con:
        report = _require_latest_report(con, snapshot_id)
    if report.quarantine_records_path is None or not report.quarantine_records_path.is_file():
        raise FileNotFoundError(
            f"快照 '{snapshot_id}' 未產出隔離紀錄檔（可能因結構性 ERROR 未通過閘門）。"
        )
    return pq.read_table(report.quarantine_records_path)


def _read_effective_entity(
    *,
    snapshot_id: str,
    config: QualityConfig,
    entity: Literal["simulated_persons", "simulated_households"],
    key_column: Literal["person_sn", "household_sn"],
    value_columns: tuple[str, ...],
) -> pa.Table:
    with _connect(config.duckdb_path) as con:
        report = _require_latest_report(con, snapshot_id)
        if not report.gate_passed or report.quarantine_records_path is None:
            raise ValueError(
                f"快照 '{snapshot_id}' 未通過品質閘門，無法讀取欄位級有效母數檢視。"
            )
        silver_build = fetch_silver_build(con, snapshot_id)
        if silver_build is None:
            raise KeyError(f"Unknown silver build for snapshot_id: {snapshot_id}")

        entity_path = (
            silver_build.persons_path
            if entity == "simulated_persons"
            else silver_build.households_path
        )
        quarantined_columns = {
            spec.affected_column for spec in _QUARANTINE_RULE_SPECS if spec.entity == entity
        }
        lineage_cols = ("snapshot_id", "data_version", "reference_date")
        fixed_cols = (
            (*lineage_cols, "person_sn", "household_sn")
            if entity == "simulated_persons"
            else (*lineage_cols, "household_sn")
        )
        select_exprs = [f'src."{col}"' for col in fixed_cols]
        for col in value_columns:
            if col in quarantined_columns:
                select_exprs.append(
                    f"CASE WHEN q.cols IS NOT NULL "
                    f"AND list_contains(q.cols, {sql_literal(col)}) "
                    f'THEN NULL ELSE src."{col}" END AS "{col}"'
                )
            else:
                select_exprs.append(f'src."{col}"')

        sql = f"""
            WITH q AS (
                SELECT entity_key, list(DISTINCT affected_column) AS cols
                FROM read_parquet(?)
                WHERE entity = ?
                GROUP BY entity_key
            )
            SELECT {", ".join(select_exprs)}
            FROM read_parquet(?) AS src
            LEFT JOIN q ON src."{key_column}" = q.entity_key
            ORDER BY src."{key_column}" ASC
        """
        return con.sql(
            sql,
            params=[report.quarantine_records_path.as_posix(), entity, entity_path.as_posix()],
        ).to_arrow_table()


def read_effective_persons(snapshot_id: str, config: QualityConfig) -> pa.Table:
    """讀取欄位級隔離後的模擬人口檢視（保留全部列數，僅受隔離欄位退出母數）。"""
    return _read_effective_entity(
        snapshot_id=snapshot_id,
        config=config,
        entity="simulated_persons",
        key_column="person_sn",
        value_columns=PERSON_ATTRIBUTE_COLUMNS,
    )


def read_effective_households(snapshot_id: str, config: QualityConfig) -> pa.Table:
    """讀取欄位級隔離後的模擬家戶檢視（保留全部列數，僅受隔離欄位退出母數）。"""
    return _read_effective_entity(
        snapshot_id=snapshot_id,
        config=config,
        entity="simulated_households",
        key_column="household_sn",
        value_columns=HOUSEHOLD_LEVEL_COLUMNS,
    )
