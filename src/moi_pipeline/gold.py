"""dbt Gold 層建置、讀取與商業資料市集治理驗證介面。

從已通過來源契約、粒度契約與三級品質閘門的 Silver 快照觸發 `dbt build`，
產出 Gold mart 資料表與快照隔離的 Parquet 檔案，並持久化 dbt `manifest.json`
以供血緣追蹤與敏感身分欄位排除驗證（見 docs/adr/0005）。
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from moi_pipeline import __version__ as PIPELINE_VERSION
from moi_pipeline._duckdb_utils import write_query_to_parquet
from moi_pipeline.bronze import BronzeConfig, fetch_snapshot, ingest_bronze_snapshot
from moi_pipeline.fixtures import REFERENCE_DATE, write_fixture_csv
from moi_pipeline.quality import QualityConfig, evaluate_quality_gate, fetch_latest_quality_report
from moi_pipeline.silver import SilverConfig, build_silver_models, fetch_silver_build
from moi_pipeline.source_schema import (
    SENSITIVE_IDENTITY_COLUMNS,
    SENSITIVE_IDENTITY_DOC_ALIASES,
    SENSITIVE_IDENTITY_NAME_PATTERNS,
)

GoldBuildOutcome = Literal["built", "quality_gate_failed", "dbt_failed"]

DEFAULT_DBT_PROJECT_DIR = Path(__file__).resolve().parents[2] / "dbt"
MANIFEST_FILENAME = "manifest.json"
TOWNSHIP_HOUSEHOLD_PROFILE_MART = "mart_township_household_profile"
COUNTY_HOUSEHOLD_PROFILE_MART = "mart_county_household_profile"
TOWNSHIP_SERVICE_DEMAND_PROXY_MART = "mart_township_service_demand_proxy"
TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART = "mart_township_operational_risk_exposure"
DATA_QUALITY_SUMMARY_MART = "mart_data_quality_summary"


@dataclass(frozen=True)
class GoldConfig:
    gold_dir: Path
    duckdb_path: Path
    dbt_project_dir: Path = DEFAULT_DBT_PROJECT_DIR
    dbt_profiles_dir: Path | None = None
    gold_schema: str = "gold"
    pipeline_version: str = PIPELINE_VERSION

    @property
    def resolved_profiles_dir(self) -> Path:
        return self.dbt_profiles_dir if self.dbt_profiles_dir is not None else self.dbt_project_dir

    @classmethod
    def from_yaml(cls, path: Path) -> GoldConfig:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"Config YAML must be a mapping: {path}")
        return cls(
            gold_dir=Path(raw["gold_dir"]),
            duckdb_path=Path(raw["duckdb_path"]),
        )


@dataclass(frozen=True)
class GoldBuild:
    snapshot_id: str
    data_version: str
    reference_date: date
    built_at: datetime
    pipeline_version: str
    quality_run_id: str
    gold_schema: str
    manifest_path: Path
    mart_paths: dict[str, Path]
    mart_row_counts: dict[str, int]


@dataclass(frozen=True)
class GoldBuildResult:
    snapshot_id: str
    outcome: GoldBuildOutcome
    build: GoldBuild | None
    dbt_returncode: int | None
    dbt_output: str

    @property
    def is_success(self) -> bool:
        return self.outcome == "built"


@dataclass(frozen=True)
class LineageViolation:
    code: str
    node_id: str
    message: str
    column: str | None = None


@dataclass(frozen=True)
class CommercialLineageAudit:
    commercial_marts: tuple[str, ...]
    inspected_lineage_nodes: tuple[str, ...]
    violations: tuple[LineageViolation, ...]

    @property
    def is_clean(self) -> bool:
        return len(self.violations) == 0


@dataclass(frozen=True)
class PreparedDbtFixture:
    snapshot_id: str
    duckdb_path: Path
    silver_snapshot_dir: Path
    quality_snapshot_dir: Path


_BUILD_SELECT_COLS = """
    snapshot_id,
    data_version,
    reference_date,
    built_at,
    pipeline_version,
    quality_run_id,
    gold_schema,
    manifest_path,
    mart_paths_json,
    mart_row_counts_json
"""


def _connect(duckdb_path: Path) -> duckdb.DuckDBPyConnection:
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(duckdb_path))
    con.execute("SET TimeZone = 'UTC'")
    _ensure_metadata_tables(con)
    return con


def _ensure_metadata_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS gold")
    con.execute("CREATE SEQUENCE IF NOT EXISTS gold.build_seq START 1")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS gold.builds (
            seq BIGINT DEFAULT nextval('gold.build_seq'),
            snapshot_id VARCHAR PRIMARY KEY,
            data_version VARCHAR NOT NULL,
            reference_date DATE NOT NULL,
            built_at TIMESTAMPTZ NOT NULL,
            pipeline_version VARCHAR NOT NULL,
            quality_run_id VARCHAR NOT NULL,
            gold_schema VARCHAR NOT NULL,
            manifest_path VARCHAR NOT NULL,
            mart_paths_json VARCHAR NOT NULL,
            mart_row_counts_json VARCHAR NOT NULL
        )
        """
    )


def _row_to_build(row: tuple[Any, ...]) -> GoldBuild:
    ref_date = row[2]
    built_at = row[3]
    assert isinstance(ref_date, date)
    assert isinstance(built_at, datetime)
    raw_paths = json.loads(str(row[8]))
    raw_counts = json.loads(str(row[9]))
    return GoldBuild(
        snapshot_id=str(row[0]),
        data_version=str(row[1]),
        reference_date=ref_date,
        built_at=built_at.astimezone(UTC),
        pipeline_version=str(row[4]),
        quality_run_id=str(row[5]),
        gold_schema=str(row[6]),
        manifest_path=Path(str(row[7])),
        mart_paths={str(k): Path(str(v)) for k, v in raw_paths.items()},
        mart_row_counts={str(k): int(v) for k, v in raw_counts.items()},
    )


def _resolve_dbt_executable() -> str:
    candidate = Path(sys.executable).parent / ("dbt.exe" if sys.platform == "win32" else "dbt")
    if candidate.is_file():
        return str(candidate)
    found = shutil.which("dbt")
    if found is not None:
        return found
    raise FileNotFoundError("找不到 dbt 執行檔，請確認已透過 uv sync 安裝 dbt-duckdb。")


def _discover_gold_mart_names(manifest: dict[str, Any]) -> tuple[str, ...]:
    names: list[str] = []
    for node in manifest.get("nodes", {}).values():
        if node.get("resource_type") != "model":
            continue
        tags = set(node.get("tags", ()))
        if "gold_mart" in tags or "commercial_mart" in tags:
            names.append(str(node["name"]))
    return tuple(sorted(names))


def _atomic_copy_file(src_path: Path, dest_path: Path) -> None:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_name(f".{dest_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        shutil.copy2(src_path, tmp_path)
        os.replace(tmp_path, dest_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def _upsert_gold_build(con: duckdb.DuckDBPyConnection, build: GoldBuild) -> None:
    mart_paths_json = json.dumps(
        {k: str(v) for k, v in build.mart_paths.items()}, ensure_ascii=False, sort_keys=True
    )
    mart_row_counts_json = json.dumps(
        build.mart_row_counts, ensure_ascii=False, sort_keys=True
    )
    con.execute(
        """
        INSERT INTO gold.builds (
            snapshot_id, data_version, reference_date, built_at, pipeline_version,
            quality_run_id, gold_schema, manifest_path, mart_paths_json, mart_row_counts_json
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (snapshot_id) DO UPDATE SET
            data_version = excluded.data_version,
            reference_date = excluded.reference_date,
            built_at = excluded.built_at,
            pipeline_version = excluded.pipeline_version,
            quality_run_id = excluded.quality_run_id,
            gold_schema = excluded.gold_schema,
            manifest_path = excluded.manifest_path,
            mart_paths_json = excluded.mart_paths_json,
            mart_row_counts_json = excluded.mart_row_counts_json
        """,
        [
            build.snapshot_id,
            build.data_version,
            build.reference_date,
            build.built_at,
            build.pipeline_version,
            build.quality_run_id,
            build.gold_schema,
            str(build.manifest_path),
            mart_paths_json,
            mart_row_counts_json,
        ],
    )


def build_gold_marts(snapshot_id: str, config: GoldConfig) -> GoldBuildResult:
    """以 dbt build 建置指定合格快照的 Gold mart，並輸出 Parquet 與 manifest。"""
    with _connect(config.duckdb_path) as con:
        snapshot = fetch_snapshot(con, snapshot_id)
        if snapshot is None:
            raise KeyError(f"Unknown bronze snapshot_id: {snapshot_id}")

        silver_build = fetch_silver_build(con, snapshot_id)
        quality_report = fetch_latest_quality_report(con, snapshot_id)

    if quality_report is None:
        raise KeyError(
            f"Unknown quality report for snapshot_id: {snapshot_id}; "
            "請先執行 evaluate_quality_gate。"
        )
    if not quality_report.gate_passed:
        return GoldBuildResult(
            snapshot_id=snapshot.snapshot_id,
            outcome="quality_gate_failed",
            build=None,
            dbt_returncode=None,
            dbt_output="品質閘門未通過（含結構性 ERROR），阻止建置 Gold mart。",
        )

    if silver_build is None:
        raise KeyError(
            f"Unknown silver build for snapshot_id: {snapshot_id}; 請先執行 build_silver_models。"
        )
    if not (
        silver_build.households_path.is_file()
        and silver_build.persons_path.is_file()
        and silver_build.area_units_path.is_file()
    ):
        raise FileNotFoundError(
            f"快照 '{snapshot_id}' 的 Silver Parquet 檔案遺失，請重新建置 Silver 模型。"
        )
    if (
        not quality_report.rule_results_path.is_file()
        or quality_report.quarantine_records_path is None
        or not quality_report.quarantine_records_path.is_file()
    ):
        raise FileNotFoundError(
            f"快照 '{snapshot_id}' 的品質閘門 Parquet 檔案遺失，請重新執行 evaluate_quality_gate。"
        )

    snapshot_gold_dir = config.gold_dir / "snapshots" / snapshot.snapshot_id
    run_tmp_dir = snapshot_gold_dir / f".dbt_run_{uuid.uuid4().hex}"
    target_dir = run_tmp_dir / "target"
    logs_dir = run_tmp_dir / "logs"
    target_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)

    dbt_env = os.environ.copy()
    dbt_env.update(
        {
            "MOI_DUCKDB_PATH": config.duckdb_path.resolve().as_posix(),
            "MOI_SILVER_SNAPSHOT_DIR": silver_build.households_path.parent.resolve().as_posix(),
            "MOI_QUALITY_SNAPSHOT_DIR": (
                quality_report.rule_results_path.parent.resolve().as_posix()
            ),
            "MOI_DBT_SCHEMA": config.gold_schema,
            "DBT_PROFILES_DIR": config.resolved_profiles_dir.resolve().as_posix(),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        }
    )

    cmd = [
        _resolve_dbt_executable(),
        "build",
        "--project-dir",
        str(config.dbt_project_dir.resolve()),
        "--profiles-dir",
        str(config.resolved_profiles_dir.resolve()),
        "--target-path",
        str(target_dir.resolve()),
        "--log-path",
        str(logs_dir.resolve()),
        "--no-partial-parse",
    ]

    try:
        proc = subprocess.run(
            cmd,
            env=dbt_env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
        combined_output = "\n".join(part for part in (proc.stdout, proc.stderr) if part).strip()
        if proc.returncode != 0:
            return GoldBuildResult(
                snapshot_id=snapshot.snapshot_id,
                outcome="dbt_failed",
                build=None,
                dbt_returncode=proc.returncode,
                dbt_output=combined_output,
            )

        manifest_src = target_dir / MANIFEST_FILENAME
        manifest_dest = snapshot_gold_dir / MANIFEST_FILENAME
        _atomic_copy_file(manifest_src, manifest_dest)
        manifest = json.loads(manifest_dest.read_text(encoding="utf-8"))
        mart_names = _discover_gold_mart_names(manifest)
    finally:
        shutil.rmtree(run_tmp_dir, ignore_errors=True)
        if snapshot_gold_dir.exists() and not any(snapshot_gold_dir.iterdir()):
            snapshot_gold_dir.rmdir()

    mart_paths: dict[str, Path] = {}
    mart_row_counts: dict[str, int] = {}
    with _connect(config.duckdb_path) as con:
        for mart_name in mart_names:
            dest_path = snapshot_gold_dir / f"{mart_name}.parquet"
            row_count = write_query_to_parquet(
                con,
                f'SELECT * FROM "{config.gold_schema}"."{mart_name}"',
                dest_path,
            )
            mart_paths[mart_name] = dest_path
            mart_row_counts[mart_name] = row_count

        build = GoldBuild(
            snapshot_id=snapshot.snapshot_id,
            data_version=snapshot.data_version,
            reference_date=snapshot.reference_date,
            built_at=datetime.now(UTC),
            pipeline_version=config.pipeline_version,
            quality_run_id=quality_report.run_id,
            gold_schema=config.gold_schema,
            manifest_path=manifest_dest,
            mart_paths=mart_paths,
            mart_row_counts=mart_row_counts,
        )
        _upsert_gold_build(con, build)

    return GoldBuildResult(
        snapshot_id=snapshot.snapshot_id,
        outcome="built",
        build=build,
        dbt_returncode=0,
        dbt_output=combined_output,
    )


def get_gold_build(snapshot_id: str, config: GoldConfig) -> GoldBuild | None:
    """依 snapshot_id 查詢單一 Gold 建置紀錄。"""
    with _connect(config.duckdb_path) as con:
        row = con.execute(
            f"SELECT {_BUILD_SELECT_COLS} FROM gold.builds WHERE snapshot_id = ?",
            [snapshot_id],
        ).fetchone()
    return None if row is None else _row_to_build(row)


def list_gold_builds(config: GoldConfig) -> list[GoldBuild]:
    """依建置順序列出所有 Gold 建置紀錄。"""
    with _connect(config.duckdb_path) as con:
        rows = con.execute(
            f"SELECT {_BUILD_SELECT_COLS} FROM gold.builds ORDER BY seq ASC"
        ).fetchall()
    return [_row_to_build(row) for row in rows]


def read_gold_mart(snapshot_id: str, mart_name: str, config: GoldConfig) -> pa.Table:
    """讀取指定快照的 Gold mart Parquet 檔案。"""
    build = get_gold_build(snapshot_id, config)
    if build is None:
        raise KeyError(f"Unknown gold build for snapshot_id: {snapshot_id}")
    if mart_name not in build.mart_paths:
        raise KeyError(
            f"Unknown gold mart '{mart_name}' for snapshot_id '{snapshot_id}'; "
            f"available: {sorted(build.mart_paths)}"
        )
    return pq.read_table(build.mart_paths[mart_name])


_EXACT_SENSITIVE_NAMES: frozenset[str] = frozenset(
    name.lower() for name in (*SENSITIVE_IDENTITY_COLUMNS, *SENSITIVE_IDENTITY_DOC_ALIASES)
)
_SQL_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_SQL_LINE_COMMENT_RE = re.compile(r"--[^\r\n]*")
_SQL_IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_SQL_SELECT_STAR_RE = re.compile(
    r"\bselect\s+(?:distinct\s+)?(?:[A-Za-z_][A-Za-z0-9_]*\.)?\*",
    re.IGNORECASE,
)


def _is_sensitive_column_name(name: str) -> bool:
    lowered = name.lower()
    if lowered in _EXACT_SENSITIVE_NAMES:
        return True
    return any(pattern in lowered for pattern in SENSITIVE_IDENTITY_NAME_PATTERNS)


def _strip_sql_comments(sql: str) -> str:
    without_block = _SQL_BLOCK_COMMENT_RE.sub(" ", sql)
    return _SQL_LINE_COMMENT_RE.sub(" ", without_block)


def _is_commercial_mart_node(node: dict[str, Any]) -> bool:
    if node.get("resource_type") != "model":
        return False
    tags = set(node.get("tags", ()))
    config = node.get("config") or {}
    meta = config.get("meta") or node.get("meta") or {}
    return "commercial_mart" in tags or meta.get("mart_domain") == "commercial"


def _collect_upstream_lineage(
    start_ids: list[str], parent_map: dict[str, list[str]]
) -> list[str]:
    visited: set[str] = set()
    queue: deque[str] = deque(start_ids)
    ordered: list[str] = []
    while queue:
        node_id = queue.popleft()
        if node_id in visited:
            continue
        visited.add(node_id)
        ordered.append(node_id)
        for parent_id in parent_map.get(node_id, ()):
            if parent_id not in visited:
                queue.append(parent_id)
    return ordered


def _audit_manifest_and_sql(
    lineage_ids: list[str],
    nodes: dict[str, dict[str, Any]],
    sources: dict[str, dict[str, Any]],
) -> list[LineageViolation]:
    violations: list[LineageViolation] = []
    for node_id in lineage_ids:
        entry = nodes.get(node_id) or sources.get(node_id)
        if entry is None:
            continue

        for col_name in entry.get("columns", {}):
            if _is_sensitive_column_name(str(col_name)):
                violations.append(
                    LineageViolation(
                        code="sensitive_column_in_manifest_columns",
                        node_id=node_id,
                        column=str(col_name),
                        message=f"節點 {node_id} 在 manifest 欄位定義包含敏感欄位 '{col_name}'。",
                    )
                )

        if node_id not in nodes:
            continue

        seen_sql_tokens: set[str] = set()
        select_star_flagged = False
        for code_field in ("raw_code", "compiled_code"):
            sql_text = entry.get(code_field)
            if not isinstance(sql_text, str) or not sql_text.strip():
                continue
            cleaned_sql = _strip_sql_comments(sql_text)
            if not select_star_flagged and _SQL_SELECT_STAR_RE.search(cleaned_sql):
                select_star_flagged = True
                violations.append(
                    LineageViolation(
                        code="select_star_in_commercial_lineage",
                        node_id=node_id,
                        message=(
                            f"商業 lineage 節點 {node_id} 使用 SELECT *，可能靜默帶入敏感欄位。"
                        ),
                    )
                )
            for token in _SQL_IDENT_RE.findall(cleaned_sql):
                lowered = token.lower()
                if lowered not in seen_sql_tokens and _is_sensitive_column_name(token):
                    seen_sql_tokens.add(lowered)
                    violations.append(
                        LineageViolation(
                            code="sensitive_column_in_lineage_sql",
                            node_id=node_id,
                            column=token,
                            message=(
                                f"商業 lineage 節點 {node_id} 的 SQL 參照敏感欄位 '{token}'。"
                            ),
                        )
                    )
    return violations


def _audit_duckdb_schemas(
    duckdb_path: Path,
    model_ids: list[str],
    nodes: dict[str, dict[str, Any]],
) -> list[LineageViolation]:
    violations: list[LineageViolation] = []
    with duckdb.connect(str(duckdb_path), read_only=True) as con:
        for node_id in model_ids:
            node = nodes[node_id]
            if (node.get("config") or {}).get("materialized") == "ephemeral":
                continue
            schema_name = str(node.get("schema", "gold"))
            relation_name = str(node.get("alias") or node["name"])
            desc_rows = con.execute(
                f'DESCRIBE "{schema_name}"."{relation_name}"'
            ).fetchall()
            for row in desc_rows:
                col_name = str(row[0])
                if _is_sensitive_column_name(col_name):
                    violations.append(
                        LineageViolation(
                            code="sensitive_column_in_duckdb_schema",
                            node_id=node_id,
                            column=col_name,
                            message=(
                                f"DuckDB 關聯 {schema_name}.{relation_name} "
                                f"包含敏感欄位 '{col_name}'。"
                            ),
                        )
                    )
    return violations


def _audit_parquet_schemas(
    mart_paths: dict[str, Path],
    commercial_marts: list[str],
    nodes: dict[str, dict[str, Any]],
) -> list[LineageViolation]:
    violations: list[LineageViolation] = []
    commercial_names = {str(nodes[nid]["name"]): nid for nid in commercial_marts}
    for mart_name, parquet_path in sorted(mart_paths.items()):
        node_id = commercial_names.get(mart_name)
        if node_id is None:
            continue
        schema = pq.read_schema(parquet_path)
        for field_name in schema.names:
            if _is_sensitive_column_name(field_name):
                violations.append(
                    LineageViolation(
                        code="sensitive_column_in_parquet_schema",
                        node_id=node_id,
                        column=field_name,
                        message=(
                            f"商業 mart Parquet '{parquet_path.name}' "
                            f"包含敏感欄位 '{field_name}'。"
                        ),
                    )
                )
    return violations


def audit_commercial_lineage(
    *,
    manifest_path: Path,
    duckdb_path: Path,
    mart_paths: dict[str, Path] | None = None,
) -> CommercialLineageAudit:
    """驗證所有商業 Gold mart 的 schema（DuckDB / Parquet / manifest）與完整上游 dbt lineage
    皆不含敏感身分欄位（原住民身分、身心障礙、低收入身分），且未使用會靜默洩漏欄位的 SELECT *。
    """
    manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    nodes: dict[str, dict[str, Any]] = manifest.get("nodes", {})
    sources: dict[str, dict[str, Any]] = manifest.get("sources", {})
    parent_map: dict[str, list[str]] = manifest.get("parent_map", {})

    commercial_marts = sorted(
        node_id for node_id, node in nodes.items() if _is_commercial_mart_node(node)
    )
    if not commercial_marts:
        return CommercialLineageAudit(
            commercial_marts=(),
            inspected_lineage_nodes=(),
            violations=(
                LineageViolation(
                    code="no_commercial_marts_found",
                    node_id="manifest",
                    message="manifest 中未找到任何標記為商業 mart 的模型，無法確認商業治理邊界。",
                ),
            ),
        )

    lineage_ids = _collect_upstream_lineage(commercial_marts, parent_map)
    model_ids_in_lineage = [nid for nid in lineage_ids if nid in nodes]

    violations: list[LineageViolation] = []
    violations.extend(_audit_manifest_and_sql(lineage_ids, nodes, sources))
    violations.extend(_audit_duckdb_schemas(duckdb_path, model_ids_in_lineage, nodes))
    if mart_paths:
        violations.extend(_audit_parquet_schemas(mart_paths, commercial_marts, nodes))

    return CommercialLineageAudit(
        commercial_marts=tuple(commercial_marts),
        inspected_lineage_nodes=tuple(lineage_ids),
        violations=tuple(violations),
    )


def prepare_dbt_fixture(
    *,
    work_dir: Path,
    n_households: int = 30,
    seed: int = 42,
    data_version: str = "2023H1_CI",
    reference_date: date | None = None,
    env_file: Path | None = None,
) -> PreparedDbtFixture:
    """以獨立合成 fixture 執行 Bronze -> Silver -> 品質閘門，備妥供 dbt build 執行的本機輸入。"""
    work_dir = Path(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    ref_date = reference_date if reference_date is not None else date.fromisoformat(REFERENCE_DATE)
    duckdb_path = work_dir / "warehouse.duckdb"
    fixture_csv = work_dir / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_CI.csv"

    write_fixture_csv(fixture_csv, n_households=n_households, seed=seed)

    bronze_res = ingest_bronze_snapshot(
        fixture_csv,
        BronzeConfig(
            bronze_dir=work_dir / "bronze",
            duckdb_path=duckdb_path,
            data_version=data_version,
            reference_date=ref_date,
        ),
    )
    if not bronze_res.is_success or bronze_res.snapshot is None:
        raise RuntimeError(f"CI fixture Bronze 匯入失敗：{bronze_res.violations}")
    snapshot_id = bronze_res.snapshot.snapshot_id

    silver_res = build_silver_models(
        snapshot_id,
        SilverConfig(silver_dir=work_dir / "silver", duckdb_path=duckdb_path),
    )
    if not silver_res.is_success or silver_res.build is None:
        raise RuntimeError(f"CI fixture Silver 建置失敗：{silver_res.violations}")

    quality_res = evaluate_quality_gate(
        snapshot_id,
        QualityConfig(quality_dir=work_dir / "quality", duckdb_path=duckdb_path),
    )
    if not quality_res.gate_passed:
        raise RuntimeError("CI fixture 品質閘門未通過，無法進行 dbt build。")

    silver_snapshot_dir = silver_res.build.households_path.parent
    quality_snapshot_dir = quality_res.rule_results_path.parent
    prepared = PreparedDbtFixture(
        snapshot_id=snapshot_id,
        duckdb_path=duckdb_path,
        silver_snapshot_dir=silver_snapshot_dir,
        quality_snapshot_dir=quality_snapshot_dir,
    )

    if env_file is not None:
        env_file = Path(env_file)
        env_file.parent.mkdir(parents=True, exist_ok=True)
        with env_file.open("a", encoding="utf-8") as f:
            f.write(f"MOI_DUCKDB_PATH={prepared.duckdb_path.resolve().as_posix()}\n")
            f.write(
                f"MOI_SILVER_SNAPSHOT_DIR={prepared.silver_snapshot_dir.resolve().as_posix()}\n"
            )
            f.write(
                f"MOI_QUALITY_SNAPSHOT_DIR={prepared.quality_snapshot_dir.resolve().as_posix()}\n"
            )

    return prepared


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="MOI Gold dbt 管線輔助命令列")
    subparsers = parser.add_subparsers(dest="command", required=True)

    prep = subparsers.add_parser(
        "prepare-ci-fixture",
        help="以獨立合成 fixture 建立 Bronze / Silver / Quality，備妥 dbt build 輸入環境。",
    )
    prep.add_argument("--work-dir", type=Path, required=True)
    prep.add_argument("--households", type=int, default=30)
    prep.add_argument("--seed", type=int, default=42)
    prep.add_argument("--data-version", type=str, default="2023H1_CI")
    prep.add_argument("--env-file", type=Path, default=None)

    args = parser.parse_args(argv)
    if args.command == "prepare-ci-fixture":
        prepared = prepare_dbt_fixture(
            work_dir=args.work_dir,
            n_households=args.households,
            seed=args.seed,
            data_version=args.data_version,
            env_file=args.env_file,
        )
        print(f"MOI_DUCKDB_PATH={prepared.duckdb_path.resolve().as_posix()}")
        print(f"MOI_SILVER_SNAPSHOT_DIR={prepared.silver_snapshot_dir.resolve().as_posix()}")
        print(f"MOI_QUALITY_SNAPSHOT_DIR={prepared.quality_snapshot_dir.resolve().as_posix()}")


if __name__ == "__main__":
    main()
