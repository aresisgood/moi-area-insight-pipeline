"""Silver 層模型建置與粒度契約介面。

將已登錄的不可變 Bronze 快照轉換為 Parquet 欄式格式的 Silver 模型：
- 模擬人口（simulated_persons.parquet）：粒度為唯一 person_sn，含外鍵 household_sn 與個人屬性；
- 模擬家戶（simulated_households.parquet）：粒度為唯一 household_sn，附著戶籍、家戶與建物屬性；
- 區域單元（area_units.parquet）：主要粒度為有效鄉鎮市區代碼 addr_city_cd，附縣市代碼供總覽；
- 村里單元（area_villages.parquet）：僅於本機明確啟用 include_village 時產出，非預設輸出。

刻意不建立建物主鍵或建物維度（來源缺乏建物唯一識別碼，一戶不等於一棟建物）。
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
from moi_pipeline.bronze import BronzeSnapshot, fetch_snapshot
from moi_pipeline.contract import query_typed_csv
from moi_pipeline.source_schema import (
    HOUSEHOLD_LEVEL_COLUMNS,
    PERSON_ATTRIBUTE_COLUMNS,
    UNKNOWN_AREA_CODE,
)

SilverBuildOutcome = Literal["built", "already_built", "granularity_failed"]

SIMULATED_PERSONS_FILENAME = "simulated_persons.parquet"
SIMULATED_HOUSEHOLDS_FILENAME = "simulated_households.parquet"
AREA_UNITS_FILENAME = "area_units.parquet"
AREA_VILLAGES_FILENAME = "area_villages.parquet"


@dataclass(frozen=True)
class SilverConfig:
    silver_dir: Path
    duckdb_path: Path
    include_village: bool = False
    pipeline_version: str = PIPELINE_VERSION

    @classmethod
    def from_yaml(cls, path: Path) -> SilverConfig:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"Config YAML must be a mapping: {path}")
        include_village = raw.get("include_village", False)
        if not isinstance(include_village, bool):
            raise ValueError(f"Invalid include_village in {path}: {include_village!r}")
        return cls(
            silver_dir=Path(raw["silver_dir"]),
            duckdb_path=Path(raw["duckdb_path"]),
            include_village=include_village,
        )


@dataclass(frozen=True)
class GranularityViolation:
    code: str
    message: str
    column: str | None = None
    offending_count: int | None = None


@dataclass(frozen=True)
class SilverBuild:
    snapshot_id: str
    data_version: str
    reference_date: date
    built_at: datetime
    pipeline_version: str
    persons_path: Path
    households_path: Path
    area_units_path: Path
    village_units_path: Path | None
    person_row_count: int
    household_row_count: int
    area_unit_row_count: int
    village_unit_row_count: int | None


@dataclass(frozen=True)
class SilverBuildResult:
    snapshot_id: str
    outcome: SilverBuildOutcome
    build: SilverBuild | None
    violations: tuple[GranularityViolation, ...]

    @property
    def is_success(self) -> bool:
        return self.outcome != "granularity_failed"


_BUILD_SELECT_COLS = """
    snapshot_id,
    data_version,
    reference_date,
    built_at,
    pipeline_version,
    persons_path,
    households_path,
    area_units_path,
    village_units_path,
    person_row_count,
    household_row_count,
    area_unit_row_count,
    village_unit_row_count
"""


def _connect(duckdb_path: Path) -> duckdb.DuckDBPyConnection:
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(duckdb_path))
    con.execute("SET TimeZone = 'UTC'")
    _ensure_metadata_tables(con)
    return con


def _ensure_metadata_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS silver")
    con.execute("CREATE SEQUENCE IF NOT EXISTS silver.build_seq START 1")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS silver.builds (
            seq BIGINT DEFAULT nextval('silver.build_seq'),
            snapshot_id VARCHAR PRIMARY KEY,
            data_version VARCHAR NOT NULL,
            reference_date DATE NOT NULL,
            built_at TIMESTAMPTZ NOT NULL,
            pipeline_version VARCHAR NOT NULL,
            persons_path VARCHAR NOT NULL,
            households_path VARCHAR NOT NULL,
            area_units_path VARCHAR NOT NULL,
            village_units_path VARCHAR,
            person_row_count BIGINT NOT NULL,
            household_row_count BIGINT NOT NULL,
            area_unit_row_count BIGINT NOT NULL,
            village_unit_row_count BIGINT
        )
        """
    )


def _row_to_build(row: tuple[Any, ...]) -> SilverBuild:
    ref_date = row[2]
    built_at = row[3]
    assert isinstance(ref_date, date)
    assert isinstance(built_at, datetime)
    return SilverBuild(
        snapshot_id=str(row[0]),
        data_version=str(row[1]),
        reference_date=ref_date,
        built_at=built_at.astimezone(UTC),
        pipeline_version=str(row[4]),
        persons_path=Path(str(row[5])),
        households_path=Path(str(row[6])),
        area_units_path=Path(str(row[7])),
        village_units_path=None if row[8] is None else Path(str(row[8])),
        person_row_count=int(row[9]),
        household_row_count=int(row[10]),
        area_unit_row_count=int(row[11]),
        village_unit_row_count=None if row[12] is None else int(row[12]),
    )


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _valid_area_codes_predicate(*columns: str) -> str:
    unknown_literal = _sql_literal(UNKNOWN_AREA_CODE)
    return " AND ".join(
        f'"{col}" IS NOT NULL AND "{col}" <> {unknown_literal}' for col in columns
    )


def _lineage_select_sql(snapshot: BronzeSnapshot) -> str:
    return (
        f"{_sql_literal(snapshot.snapshot_id)} AS snapshot_id, "
        f"{_sql_literal(snapshot.data_version)} AS data_version, "
        f"DATE {_sql_literal(snapshot.reference_date.isoformat())} AS reference_date"
    )


def _write_query_to_parquet(
    con: duckdb.DuckDBPyConnection, query_sql: str, dest_path: Path
) -> int:
    """以暫存檔與原子替換輸出 Parquet，並回傳寫入列數。"""
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_name(f".{dest_path.stem}.{uuid.uuid4().hex}.tmp.parquet")
    try:
        con.execute(
            f"COPY ({query_sql}) TO {_sql_literal(tmp_path.as_posix())} "
            f"(FORMAT PARQUET, COMPRESSION ZSTD)"
        )
        row_count = pq.read_metadata(tmp_path).num_rows
        os.replace(tmp_path, dest_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise
    return int(row_count)


def _fetch_silver_build(
    con: duckdb.DuckDBPyConnection, snapshot_id: str
) -> SilverBuild | None:
    row = con.execute(
        f"SELECT {_BUILD_SELECT_COLS} FROM silver.builds WHERE snapshot_id = ?",
        [snapshot_id],
    ).fetchone()
    return None if row is None else _row_to_build(row)


def _has_expected_outputs(build: SilverBuild, *, include_village: bool) -> bool:
    core_ok = (
        build.persons_path.is_file()
        and build.households_path.is_file()
        and build.area_units_path.is_file()
    )
    if not core_ok:
        return False
    if include_village:
        return build.village_units_path is not None and build.village_units_path.is_file()
    return True


def _materialize_typed_source(
    con: duckdb.DuckDBPyConnection, snapshot: BronzeSnapshot
) -> None:
    typed_rel = query_typed_csv(con, snapshot.bronze_path)
    con.register("_bronze_typed_view", typed_rel)
    con.execute(
        "CREATE OR REPLACE TEMP TABLE _silver_typed_source AS SELECT * FROM _bronze_typed_view"
    )
    con.unregister("_bronze_typed_view")


def _validate_granularity_contract(
    con: duckdb.DuckDBPyConnection, *, include_village: bool
) -> tuple[GranularityViolation, ...]:
    """驗證來源資料是否符合模擬人口、模擬家戶與區域單元的粒度契約。"""
    violations: list[GranularityViolation] = []

    null_row = con.execute(
        """
        SELECT
            COUNT(*) FILTER (WHERE person_sn IS NULL) AS null_persons,
            COUNT(*) FILTER (WHERE household_sn IS NULL) AS null_households
        FROM _silver_typed_source
        """
    ).fetchone()
    assert null_row is not None
    null_persons, null_households = int(null_row[0]), int(null_row[1])
    if null_persons > 0:
        violations.append(
            GranularityViolation(
                code="null_person_sn",
                column="person_sn",
                offending_count=null_persons,
                message=f"共有 {null_persons} 筆模擬人口缺少 person_sn 主鍵。",
            )
        )
    if null_households > 0:
        violations.append(
            GranularityViolation(
                code="null_household_sn",
                column="household_sn",
                offending_count=null_households,
                message=f"共有 {null_households} 筆資料缺少 household_sn 主鍵。",
            )
        )

    dup_row = con.execute(
        """
        SELECT COUNT(*) FROM (
            SELECT person_sn
            FROM _silver_typed_source
            WHERE person_sn IS NOT NULL
            GROUP BY person_sn
            HAVING COUNT(*) > 1
        )
        """
    ).fetchone()
    assert dup_row is not None
    dup_persons = int(dup_row[0])
    if dup_persons > 0:
        violations.append(
            GranularityViolation(
                code="duplicate_person_sn",
                column="person_sn",
                offending_count=dup_persons,
                message=f"共有 {dup_persons} 個重複的 person_sn，違反模擬人口唯一粒度契約。",
            )
        )

    conflict_exprs = [
        (
            f'(COUNT(DISTINCT "{col}") '
            f'+ CASE WHEN COUNT(*) FILTER (WHERE "{col}" IS NULL) > 0 THEN 1 ELSE 0 END) > 1 '
            f"AS conflict_{idx}"
        )
        for idx, col in enumerate(HOUSEHOLD_LEVEL_COLUMNS)
    ]
    count_exprs = [
        f"COUNT(*) FILTER (WHERE conflict_{idx}) AS c_{idx}"
        for idx in range(len(HOUSEHOLD_LEVEL_COLUMNS))
    ]
    hh_conflict_row = con.execute(
        f"""
        WITH hh_distinct AS (
            SELECT household_sn, {", ".join(conflict_exprs)}
            FROM _silver_typed_source
            WHERE household_sn IS NOT NULL
            GROUP BY household_sn
        )
        SELECT {", ".join(count_exprs)}
        FROM hh_distinct
        """
    ).fetchone()
    assert hh_conflict_row is not None
    for idx, col in enumerate(HOUSEHOLD_LEVEL_COLUMNS):
        conflict_count = int(hh_conflict_row[idx])
        if conflict_count > 0:
            violations.append(
                GranularityViolation(
                    code="household_attribute_conflict",
                    column=col,
                    offending_count=conflict_count,
                    message=(
                        f"共有 {conflict_count} 個模擬家戶在同戶欄位 '{col}' 存在衝突值。"
                    ),
                )
            )

    valid_township_pred = _valid_area_codes_predicate("addr_city_cd", "coun_cd")
    area_conflict_row = con.execute(
        f"""
        SELECT COUNT(*) FROM (
            SELECT addr_city_cd
            FROM _silver_typed_source
            WHERE {valid_township_pred}
            GROUP BY addr_city_cd
            HAVING COUNT(DISTINCT coun_cd) > 1
        )
        """
    ).fetchone()
    assert area_conflict_row is not None
    area_conflicts = int(area_conflict_row[0])
    if area_conflicts > 0:
        violations.append(
            GranularityViolation(
                code="area_unit_county_conflict",
                column="addr_city_cd",
                offending_count=area_conflicts,
                message=(
                    f"共有 {area_conflicts} 個鄉鎮市區代碼同時對應多個縣市代碼，"
                    "違反區域單元粒度契約。"
                ),
            )
        )

    if include_village:
        valid_village_pred = _valid_area_codes_predicate(
            "addr_village_cd", "addr_city_cd", "coun_cd"
        )
        village_conflict_row = con.execute(
            f"""
            SELECT COUNT(*) FROM (
                SELECT addr_village_cd
                FROM _silver_typed_source
                WHERE {valid_village_pred}
                GROUP BY addr_village_cd
                HAVING COUNT(DISTINCT addr_city_cd) > 1 OR COUNT(DISTINCT coun_cd) > 1
            )
            """
        ).fetchone()
        assert village_conflict_row is not None
        village_conflicts = int(village_conflict_row[0])
        if village_conflicts > 0:
            violations.append(
                GranularityViolation(
                    code="village_parent_conflict",
                    column="addr_village_cd",
                    offending_count=village_conflicts,
                    message=(
                        f"共有 {village_conflicts} 個村里代碼同時對應多個上層鄉鎮市區或縣市代碼，"
                        "違反村里粒度契約。"
                    ),
                )
            )

    return tuple(violations)


def _export_silver_parquets(
    con: duckdb.DuckDBPyConnection,
    snapshot: BronzeSnapshot,
    config: SilverConfig,
) -> SilverBuild:
    snapshot_dir = config.silver_dir / "snapshots" / snapshot.snapshot_id
    persons_path = snapshot_dir / SIMULATED_PERSONS_FILENAME
    households_path = snapshot_dir / SIMULATED_HOUSEHOLDS_FILENAME
    area_units_path = snapshot_dir / AREA_UNITS_FILENAME
    candidate_village_path = snapshot_dir / AREA_VILLAGES_FILENAME

    lineage_sql = _lineage_select_sql(snapshot)
    person_attr_sql = ", ".join(f'"{c}"' for c in PERSON_ATTRIBUTE_COLUMNS)
    household_group_cols = ", ".join(
        f'"{c}"' for c in ("household_sn", *HOUSEHOLD_LEVEL_COLUMNS)
    )

    persons_sql = (
        f"SELECT {lineage_sql}, person_sn, household_sn, {person_attr_sql} "
        f"FROM _silver_typed_source "
        f"ORDER BY person_sn ASC"
    )
    households_sql = (
        f"SELECT DISTINCT {lineage_sql}, {household_group_cols} "
        f"FROM _silver_typed_source "
        f"ORDER BY household_sn ASC"
    )
    area_units_sql = (
        f"SELECT DISTINCT {lineage_sql}, addr_city_cd, coun_cd "
        f"FROM _silver_typed_source "
        f"WHERE {_valid_area_codes_predicate('addr_city_cd', 'coun_cd')} "
        f"ORDER BY addr_city_cd ASC"
    )

    person_count = _write_query_to_parquet(con, persons_sql, persons_path)
    household_count = _write_query_to_parquet(con, households_sql, households_path)
    area_unit_count = _write_query_to_parquet(con, area_units_sql, area_units_path)

    village_units_path: Path | None = None
    village_unit_count: int | None = None
    if config.include_village:
        village_units_sql = (
            f"SELECT DISTINCT {lineage_sql}, addr_village_cd, addr_city_cd, coun_cd "
            f"FROM _silver_typed_source "
            f"WHERE {_valid_area_codes_predicate('addr_village_cd', 'addr_city_cd', 'coun_cd')} "
            f"ORDER BY addr_village_cd ASC"
        )
        village_units_path = candidate_village_path
        village_unit_count = _write_query_to_parquet(
            con, village_units_sql, village_units_path
        )
    elif candidate_village_path.exists():
        candidate_village_path.unlink()

    return SilverBuild(
        snapshot_id=snapshot.snapshot_id,
        data_version=snapshot.data_version,
        reference_date=snapshot.reference_date,
        built_at=datetime.now(UTC),
        pipeline_version=config.pipeline_version,
        persons_path=persons_path,
        households_path=households_path,
        area_units_path=area_units_path,
        village_units_path=village_units_path,
        person_row_count=person_count,
        household_row_count=household_count,
        area_unit_row_count=area_unit_count,
        village_unit_row_count=village_unit_count,
    )


def _upsert_silver_build(con: duckdb.DuckDBPyConnection, build: SilverBuild) -> None:
    con.execute(
        """
        INSERT INTO silver.builds (
            snapshot_id, data_version, reference_date, built_at, pipeline_version,
            persons_path, households_path, area_units_path, village_units_path,
            person_row_count, household_row_count, area_unit_row_count, village_unit_row_count
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (snapshot_id) DO UPDATE SET
            data_version = excluded.data_version,
            reference_date = excluded.reference_date,
            built_at = excluded.built_at,
            pipeline_version = excluded.pipeline_version,
            persons_path = excluded.persons_path,
            households_path = excluded.households_path,
            area_units_path = excluded.area_units_path,
            village_units_path = excluded.village_units_path,
            person_row_count = excluded.person_row_count,
            household_row_count = excluded.household_row_count,
            area_unit_row_count = excluded.area_unit_row_count,
            village_unit_row_count = excluded.village_unit_row_count
        """,
        [
            build.snapshot_id,
            build.data_version,
            build.reference_date,
            build.built_at,
            build.pipeline_version,
            str(build.persons_path),
            str(build.households_path),
            str(build.area_units_path),
            None if build.village_units_path is None else str(build.village_units_path),
            build.person_row_count,
            build.household_row_count,
            build.area_unit_row_count,
            build.village_unit_row_count,
        ],
    )


def build_silver_models(
    snapshot_id: str,
    config: SilverConfig,
    *,
    force: bool = False,
) -> SilverBuildResult:
    """從已登錄的 Bronze 快照建置 Silver 層 Parquet 模型並登錄建置紀錄。"""
    with _connect(config.duckdb_path) as con:
        snapshot = fetch_snapshot(con, snapshot_id)
        if snapshot is None:
            raise KeyError(f"Unknown bronze snapshot_id: {snapshot_id}")

        if not force:
            existing = _fetch_silver_build(con, snapshot.snapshot_id)
            if existing is not None and _has_expected_outputs(
                existing, include_village=config.include_village
            ):
                return SilverBuildResult(
                    snapshot_id=snapshot.snapshot_id,
                    outcome="already_built",
                    build=existing,
                    violations=(),
                )

        _materialize_typed_source(con, snapshot)
        violations = _validate_granularity_contract(con, include_village=config.include_village)
        if violations:
            return SilverBuildResult(
                snapshot_id=snapshot.snapshot_id,
                outcome="granularity_failed",
                build=None,
                violations=violations,
            )

        build = _export_silver_parquets(con, snapshot, config)
        _upsert_silver_build(con, build)

        return SilverBuildResult(
            snapshot_id=snapshot.snapshot_id,
            outcome="built",
            build=build,
            violations=(),
        )


def get_silver_build(snapshot_id: str, config: SilverConfig) -> SilverBuild | None:
    """依 snapshot_id 查詢單一 Silver 建置紀錄。"""
    with _connect(config.duckdb_path) as con:
        return _fetch_silver_build(con, snapshot_id)


def list_silver_builds(config: SilverConfig) -> list[SilverBuild]:
    """依建置順序列出所有 Silver 建置紀錄。"""
    with _connect(config.duckdb_path) as con:
        rows = con.execute(
            f"SELECT {_BUILD_SELECT_COLS} FROM silver.builds ORDER BY seq ASC"
        ).fetchall()
    return [_row_to_build(row) for row in rows]


def _require_silver_build(snapshot_id: str, config: SilverConfig) -> SilverBuild:
    build = get_silver_build(snapshot_id, config)
    if build is None:
        raise KeyError(f"Unknown silver build for snapshot_id: {snapshot_id}")
    return build


def read_silver_persons(snapshot_id: str, config: SilverConfig) -> pa.Table:
    """讀取指定快照的模擬人口 Silver Parquet。"""
    build = _require_silver_build(snapshot_id, config)
    return pq.read_table(build.persons_path)


def read_silver_households(snapshot_id: str, config: SilverConfig) -> pa.Table:
    """讀取指定快照的模擬家戶 Silver Parquet。"""
    build = _require_silver_build(snapshot_id, config)
    return pq.read_table(build.households_path)


def read_silver_area_units(snapshot_id: str, config: SilverConfig) -> pa.Table:
    """讀取指定快照的區域單元 Silver Parquet。"""
    build = _require_silver_build(snapshot_id, config)
    return pq.read_table(build.area_units_path)


def read_silver_village_units(snapshot_id: str, config: SilverConfig) -> pa.Table:
    """讀取指定快照的本機選配村里單元 Silver Parquet。"""
    build = _require_silver_build(snapshot_id, config)
    if build.village_units_path is None or not build.village_units_path.is_file():
        raise FileNotFoundError(
            f"村里粒度為本機選配，快照 '{snapshot_id}' 未啟用 include_village 輸出。"
        )
    return pq.read_table(build.village_units_path)
