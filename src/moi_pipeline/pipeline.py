"""Prefect 批次編排、執行紀錄與發布控制（目前合格版本保護）。

將 Bronze 登錄、Silver 模型建置、三級品質閘門、dbt Gold 建置與商業 lineage 稽核
串接為單一可執行、可重跑、可稽核的快照批次流程：
- 每個批次步驟皆以 Prefect task 執行並記錄狀態、耗時、嘗試次數與錯誤；
- 確定性領域失敗（契約、粒度、品質 ERROR、dbt 或商業治理違規）快速失敗且不重試，
  暫時性執行期錯誤則依設定透過 Prefect 重試；
- 候選 Gold 寫入獨立 schema（預設 `gold_candidate`），唯有通過品質閘門與治理稽核的
  候選版本才可切換為目前合格版本（`gold_published` 與 `current_release.json`）；
- 含 ERROR 的執行必失敗且不發布 Gold，亦不影響既有目前合格版本。
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
import uuid
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from prefect import flow, get_run_logger, task
from prefect.runtime import flow_run as prefect_flow_run
from prefect.runtime import task_run as prefect_task_run
from prefect.task_runners import SequentialTaskRunner

from moi_pipeline import __version__ as PIPELINE_VERSION
from moi_pipeline._duckdb_utils import sql_literal
from moi_pipeline.bronze import (
    BronzeConfig,
    BronzeIngestionResult,
    IngestionOutcome,
    ingest_bronze_snapshot,
    list_snapshots,
)
from moi_pipeline.fixtures import REFERENCE_DATE, generate_fixture_rows, write_fixture_csv
from moi_pipeline.gold import (
    DEFAULT_DBT_PROJECT_DIR,
    TOWNSHIP_HOUSEHOLD_PROFILE_MART,
    CommercialLineageAudit,
    GoldBuild,
    GoldBuildOutcome,
    GoldBuildResult,
    GoldConfig,
    audit_commercial_lineage,
    build_gold_marts,
)
from moi_pipeline.quality import (
    QualityConfig,
    QualityGateResult,
    QualityGateStatus,
    evaluate_quality_gate,
)
from moi_pipeline.silver import (
    SilverBuild,
    SilverBuildOutcome,
    SilverBuildResult,
    SilverConfig,
    build_silver_models,
)
from moi_pipeline.source_schema import SOURCE_COLUMN_NAMES, SOURCE_FILENAME_PREFIX

StepStatus = Literal["completed", "failed", "skipped"]
ReleaseStatus = Literal["candidate", "published", "superseded"]
PipelineRunStatus = Literal["succeeded", "failed"]
PipelineRunOutcome = Literal[
    "published",
    "candidate_ready",
    "idempotent_reused",
    "contract_failed",
    "granularity_failed",
    "quality_failed",
    "gold_failed",
    "lineage_failed",
    "execution_failed",
]

RUN_MANIFEST_FILENAME = "run_manifest.json"
CURRENT_RELEASE_FILENAME = "current_release.json"


@dataclass(frozen=True)
class PipelineConfig:
    bronze_dir: Path
    silver_dir: Path
    quality_dir: Path
    gold_dir: Path
    duckdb_path: Path
    reference_date: date
    source_filename_prefix: str = SOURCE_FILENAME_PREFIX
    include_village: bool = False
    dbt_project_dir: Path = DEFAULT_DBT_PROJECT_DIR
    dbt_profiles_dir: Path | None = None
    candidate_gold_schema: str = "gold_candidate"
    published_gold_schema: str = "gold_published"
    task_retries: int = 2
    task_retry_delay_seconds: float = 1.0
    pipeline_version: str = PIPELINE_VERSION

    @classmethod
    def from_yaml(cls, path: Path) -> PipelineConfig:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"Config YAML must be a mapping: {path}")
        ref_raw = raw["reference_date"]
        if isinstance(ref_raw, date) and not isinstance(ref_raw, datetime):
            ref_date = ref_raw
        elif isinstance(ref_raw, str):
            ref_date = date.fromisoformat(ref_raw)
        else:
            raise ValueError(f"Invalid reference_date in {path}: {ref_raw!r}")

        include_village = raw.get("include_village", False)
        if not isinstance(include_village, bool):
            raise ValueError(f"Invalid include_village in {path}: {include_village!r}")

        return cls(
            bronze_dir=Path(raw["bronze_dir"]),
            silver_dir=Path(raw["silver_dir"]),
            quality_dir=Path(raw["quality_dir"]),
            gold_dir=Path(raw["gold_dir"]),
            duckdb_path=Path(raw["duckdb_path"]),
            reference_date=ref_date,
            source_filename_prefix=str(
                raw.get("source_filename_prefix", SOURCE_FILENAME_PREFIX)
            ),
            include_village=include_village,
            candidate_gold_schema=str(raw.get("candidate_gold_schema", "gold_candidate")),
            published_gold_schema=str(raw.get("published_gold_schema", "gold_published")),
            task_retries=int(raw.get("task_retries", 2)),
            task_retry_delay_seconds=float(raw.get("task_retry_delay_seconds", 1.0)),
        )

    def bronze_config(
        self, data_version: str, reference_date: date | None = None
    ) -> BronzeConfig:
        return BronzeConfig(
            bronze_dir=self.bronze_dir,
            duckdb_path=self.duckdb_path,
            data_version=data_version,
            reference_date=reference_date if reference_date is not None else self.reference_date,
            source_filename_prefix=self.source_filename_prefix,
            pipeline_version=self.pipeline_version,
        )

    def silver_config(self) -> SilverConfig:
        return SilverConfig(
            silver_dir=self.silver_dir,
            duckdb_path=self.duckdb_path,
            include_village=self.include_village,
            pipeline_version=self.pipeline_version,
        )

    def quality_config(self) -> QualityConfig:
        return QualityConfig(
            quality_dir=self.quality_dir,
            duckdb_path=self.duckdb_path,
            include_village=self.include_village,
            pipeline_version=self.pipeline_version,
        )

    def gold_config(self) -> GoldConfig:
        return GoldConfig(
            gold_dir=self.gold_dir,
            duckdb_path=self.duckdb_path,
            dbt_project_dir=self.dbt_project_dir,
            dbt_profiles_dir=self.dbt_profiles_dir,
            gold_schema=self.candidate_gold_schema,
            pipeline_version=self.pipeline_version,
        )

    @property
    def current_release_json_path(self) -> Path:
        return self.gold_dir / "published" / CURRENT_RELEASE_FILENAME

    def run_manifest_path(self, run_id: str) -> Path:
        return self.gold_dir / "runs" / run_id / RUN_MANIFEST_FILENAME


@dataclass(frozen=True)
class StepRecord:
    name: str
    status: StepStatus
    started_at: datetime
    finished_at: datetime
    duration_seconds: float
    attempts: int
    prefect_task_run_id: str | None = None
    error_message: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "status": self.status,
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat(),
            "duration_seconds": self.duration_seconds,
            "attempts": self.attempts,
            "prefect_task_run_id": self.prefect_task_run_id,
            "error_message": self.error_message,
            "details": self.details,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> StepRecord:
        return cls(
            name=str(data["name"]),
            status=data["status"],
            started_at=datetime.fromisoformat(str(data["started_at"])).astimezone(UTC),
            finished_at=datetime.fromisoformat(str(data["finished_at"])).astimezone(UTC),
            duration_seconds=float(data["duration_seconds"]),
            attempts=int(data["attempts"]),
            prefect_task_run_id=(
                None
                if data.get("prefect_task_run_id") is None
                else str(data["prefect_task_run_id"])
            ),
            error_message=(
                None if data.get("error_message") is None else str(data["error_message"])
            ),
            details=dict(data.get("details") or {}),
        )


@dataclass(frozen=True)
class QualitySummary:
    run_id: str
    status: QualityGateStatus
    total_rules: int
    error_rule_failures: int
    quarantine_rule_failures: int
    warning_rule_failures: int
    quarantine_record_count: int
    rule_results_path: Path
    quarantine_records_path: Path | None

    @classmethod
    def from_gate_result(cls, report: QualityGateResult) -> QualitySummary:
        return cls(
            run_id=report.run_id,
            status=report.status,
            total_rules=len(report.rule_results),
            error_rule_failures=sum(
                1 for r in report.rule_results if r.severity == "ERROR" and r.failed_count > 0
            ),
            quarantine_rule_failures=sum(
                1 for r in report.rule_results if r.severity == "QUARANTINE" and r.failed_count > 0
            ),
            warning_rule_failures=sum(
                1 for r in report.rule_results if r.severity == "WARNING" and r.failed_count > 0
            ),
            quarantine_record_count=report.quarantine_record_count,
            rule_results_path=report.rule_results_path,
            quarantine_records_path=report.quarantine_records_path,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "status": self.status,
            "total_rules": self.total_rules,
            "error_rule_failures": self.error_rule_failures,
            "quarantine_rule_failures": self.quarantine_rule_failures,
            "warning_rule_failures": self.warning_rule_failures,
            "quarantine_record_count": self.quarantine_record_count,
            "rule_results_path": str(self.rule_results_path),
            "quarantine_records_path": (
                None if self.quarantine_records_path is None else str(self.quarantine_records_path)
            ),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> QualitySummary:
        return cls(
            run_id=str(data["run_id"]),
            status=data["status"],
            total_rules=int(data["total_rules"]),
            error_rule_failures=int(data["error_rule_failures"]),
            quarantine_rule_failures=int(data["quarantine_rule_failures"]),
            warning_rule_failures=int(data["warning_rule_failures"]),
            quarantine_record_count=int(data["quarantine_record_count"]),
            rule_results_path=Path(str(data["rule_results_path"])),
            quarantine_records_path=(
                None
                if data.get("quarantine_records_path") is None
                else Path(str(data["quarantine_records_path"]))
            ),
        )


@dataclass(frozen=True)
class SilverLineage:
    persons_path: Path
    households_path: Path
    area_units_path: Path
    village_units_path: Path | None
    person_row_count: int
    household_row_count: int
    area_unit_row_count: int
    village_unit_row_count: int | None

    @classmethod
    def from_silver_build(cls, build: SilverBuild) -> SilverLineage:
        return cls(
            persons_path=build.persons_path,
            households_path=build.households_path,
            area_units_path=build.area_units_path,
            village_units_path=build.village_units_path,
            person_row_count=build.person_row_count,
            household_row_count=build.household_row_count,
            area_unit_row_count=build.area_unit_row_count,
            village_unit_row_count=build.village_unit_row_count,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "persons_path": str(self.persons_path),
            "households_path": str(self.households_path),
            "area_units_path": str(self.area_units_path),
            "village_units_path": (
                None if self.village_units_path is None else str(self.village_units_path)
            ),
            "person_row_count": self.person_row_count,
            "household_row_count": self.household_row_count,
            "area_unit_row_count": self.area_unit_row_count,
            "village_unit_row_count": self.village_unit_row_count,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SilverLineage:
        return cls(
            persons_path=Path(str(data["persons_path"])),
            households_path=Path(str(data["households_path"])),
            area_units_path=Path(str(data["area_units_path"])),
            village_units_path=(
                None
                if data.get("village_units_path") is None
                else Path(str(data["village_units_path"]))
            ),
            person_row_count=int(data["person_row_count"]),
            household_row_count=int(data["household_row_count"]),
            area_unit_row_count=int(data["area_unit_row_count"]),
            village_unit_row_count=(
                None
                if data.get("village_unit_row_count") is None
                else int(data["village_unit_row_count"])
            ),
        )


@dataclass(frozen=True)
class GoldLineage:
    gold_schema: str
    manifest_path: Path
    mart_paths: dict[str, Path]
    mart_row_counts: dict[str, int]

    @classmethod
    def from_gold_build(cls, build: GoldBuild) -> GoldLineage:
        return cls(
            gold_schema=build.gold_schema,
            manifest_path=build.manifest_path,
            mart_paths=dict(build.mart_paths),
            mart_row_counts=dict(build.mart_row_counts),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "gold_schema": self.gold_schema,
            "manifest_path": str(self.manifest_path),
            "mart_paths": {k: str(v) for k, v in sorted(self.mart_paths.items())},
            "mart_row_counts": {k: int(v) for k, v in sorted(self.mart_row_counts.items())},
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> GoldLineage:
        return cls(
            gold_schema=str(data["gold_schema"]),
            manifest_path=Path(str(data["manifest_path"])),
            mart_paths={str(k): Path(str(v)) for k, v in dict(data["mart_paths"]).items()},
            mart_row_counts={str(k): int(v) for k, v in dict(data["mart_row_counts"]).items()},
        )


@dataclass(frozen=True)
class PublishedRelease:
    release_id: str
    snapshot_id: str
    data_version: str
    reference_date: date
    pipeline_version: str
    run_id: str
    quality_run_id: str
    quality_status: QualityGateStatus
    status: ReleaseStatus
    created_at: datetime
    published_at: datetime | None
    supersedes_release_id: str | None
    silver: SilverLineage
    gold: GoldLineage
    quality: QualitySummary

    def to_dict(self) -> dict[str, Any]:
        return {
            "release_id": self.release_id,
            "snapshot_id": self.snapshot_id,
            "data_version": self.data_version,
            "reference_date": self.reference_date.isoformat(),
            "pipeline_version": self.pipeline_version,
            "run_id": self.run_id,
            "quality_run_id": self.quality_run_id,
            "quality_status": self.quality_status,
            "status": self.status,
            "created_at": self.created_at.isoformat(),
            "published_at": None if self.published_at is None else self.published_at.isoformat(),
            "supersedes_release_id": self.supersedes_release_id,
            "silver": self.silver.to_dict(),
            "gold": self.gold.to_dict(),
            "quality": self.quality.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PublishedRelease:
        return cls(
            release_id=str(data["release_id"]),
            snapshot_id=str(data["snapshot_id"]),
            data_version=str(data["data_version"]),
            reference_date=date.fromisoformat(str(data["reference_date"])),
            pipeline_version=str(data["pipeline_version"]),
            run_id=str(data["run_id"]),
            quality_run_id=str(data["quality_run_id"]),
            quality_status=data["quality_status"],
            status=data["status"],
            created_at=datetime.fromisoformat(str(data["created_at"])).astimezone(UTC),
            published_at=(
                None
                if data.get("published_at") is None
                else datetime.fromisoformat(str(data["published_at"])).astimezone(UTC)
            ),
            supersedes_release_id=(
                None
                if data.get("supersedes_release_id") is None
                else str(data["supersedes_release_id"])
            ),
            silver=SilverLineage.from_dict(dict(data["silver"])),
            gold=GoldLineage.from_dict(dict(data["gold"])),
            quality=QualitySummary.from_dict(dict(data["quality"])),
        )


@dataclass(frozen=True)
class PipelineRunManifest:
    run_id: str
    prefect_flow_run_id: str | None
    source_path: Path
    source_filename: str
    source_sha256: str | None
    data_version: str
    reference_date: date
    pipeline_version: str
    force: bool
    auto_publish: bool
    status: PipelineRunStatus
    outcome: PipelineRunOutcome
    snapshot_id: str | None
    bronze_outcome: IngestionOutcome | None
    silver_outcome: SilverBuildOutcome | None
    gold_outcome: GoldBuildOutcome | None
    quality: QualitySummary | None
    silver: SilverLineage | None
    gold: GoldLineage | None
    release_id: str | None
    published_release_id: str | None
    steps: tuple[StepRecord, ...]
    started_at: datetime
    finished_at: datetime
    duration_seconds: float
    error_message: str | None
    manifest_path: Path

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "prefect_flow_run_id": self.prefect_flow_run_id,
            "source_path": str(self.source_path),
            "source_filename": self.source_filename,
            "source_sha256": self.source_sha256,
            "data_version": self.data_version,
            "reference_date": self.reference_date.isoformat(),
            "pipeline_version": self.pipeline_version,
            "force": self.force,
            "auto_publish": self.auto_publish,
            "status": self.status,
            "outcome": self.outcome,
            "snapshot_id": self.snapshot_id,
            "bronze_outcome": self.bronze_outcome,
            "silver_outcome": self.silver_outcome,
            "gold_outcome": self.gold_outcome,
            "quality": None if self.quality is None else self.quality.to_dict(),
            "silver": None if self.silver is None else self.silver.to_dict(),
            "gold": None if self.gold is None else self.gold.to_dict(),
            "release_id": self.release_id,
            "published_release_id": self.published_release_id,
            "steps": [s.to_dict() for s in self.steps],
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat(),
            "duration_seconds": self.duration_seconds,
            "error_message": self.error_message,
            "manifest_path": str(self.manifest_path),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PipelineRunManifest:
        return cls(
            run_id=str(data["run_id"]),
            prefect_flow_run_id=(
                None
                if data.get("prefect_flow_run_id") is None
                else str(data["prefect_flow_run_id"])
            ),
            source_path=Path(str(data["source_path"])),
            source_filename=str(data["source_filename"]),
            source_sha256=(
                None if data.get("source_sha256") is None else str(data["source_sha256"])
            ),
            data_version=str(data["data_version"]),
            reference_date=date.fromisoformat(str(data["reference_date"])),
            pipeline_version=str(data["pipeline_version"]),
            force=bool(data["force"]),
            auto_publish=bool(data["auto_publish"]),
            status=data["status"],
            outcome=data["outcome"],
            snapshot_id=None if data.get("snapshot_id") is None else str(data["snapshot_id"]),
            bronze_outcome=data.get("bronze_outcome"),
            silver_outcome=data.get("silver_outcome"),
            gold_outcome=data.get("gold_outcome"),
            quality=(
                None
                if data.get("quality") is None
                else QualitySummary.from_dict(dict(data["quality"]))
            ),
            silver=(
                None
                if data.get("silver") is None
                else SilverLineage.from_dict(dict(data["silver"]))
            ),
            gold=(
                None if data.get("gold") is None else GoldLineage.from_dict(dict(data["gold"]))
            ),
            release_id=None if data.get("release_id") is None else str(data["release_id"]),
            published_release_id=(
                None
                if data.get("published_release_id") is None
                else str(data["published_release_id"])
            ),
            steps=tuple(StepRecord.from_dict(dict(item)) for item in data.get("steps", ())),
            started_at=datetime.fromisoformat(str(data["started_at"])).astimezone(UTC),
            finished_at=datetime.fromisoformat(str(data["finished_at"])).astimezone(UTC),
            duration_seconds=float(data["duration_seconds"]),
            error_message=(
                None if data.get("error_message") is None else str(data["error_message"])
            ),
            manifest_path=Path(str(data["manifest_path"])),
        )


class PipelineExecutionError(RuntimeError):
    """快照管線失敗時拋出，同時攜帶已持久化的失敗 run manifest。"""

    def __init__(self, message: str, *, manifest: PipelineRunManifest) -> None:
        super().__init__(message)
        self.manifest = manifest
        self.outcome = manifest.outcome


class _NonRetriableStepError(RuntimeError):
    """確定性領域／契約／品質錯誤，不應透過 Prefect 無效重試。"""

    def __init__(
        self,
        message: str,
        *,
        outcome: PipelineRunOutcome,
        payload: Any = None,
    ) -> None:
        super().__init__(message)
        self.outcome = outcome
        self.payload = payload


def _should_retry_task(task: Any, task_run: Any, state: Any) -> bool:
    del task, task_run
    try:
        state.result(raise_on_failure=True)
    except (_NonRetriableStepError, FileNotFoundError, KeyError, ValueError):
        return False
    except Exception:
        return True
    return False


def _atomic_write_json(payload: dict[str, Any], dest_path: Path) -> None:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_name(f".{dest_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        tmp_path.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True),
            encoding="utf-8",
        )
        os.replace(tmp_path, dest_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def _connect(duckdb_path: Path) -> duckdb.DuckDBPyConnection:
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(duckdb_path))
    con.execute("SET TimeZone = 'UTC'")
    _ensure_metadata_tables(con)
    return con


def _ensure_metadata_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS pipeline")
    con.execute("CREATE SEQUENCE IF NOT EXISTS pipeline.run_seq START 1")
    con.execute("CREATE SEQUENCE IF NOT EXISTS pipeline.release_seq START 1")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline.runs (
            seq BIGINT DEFAULT nextval('pipeline.run_seq'),
            run_id VARCHAR PRIMARY KEY,
            prefect_flow_run_id VARCHAR,
            source_path VARCHAR NOT NULL,
            source_filename VARCHAR NOT NULL,
            source_sha256 VARCHAR,
            data_version VARCHAR NOT NULL,
            reference_date DATE NOT NULL,
            pipeline_version VARCHAR NOT NULL,
            force BOOLEAN NOT NULL,
            auto_publish BOOLEAN NOT NULL,
            status VARCHAR NOT NULL,
            outcome VARCHAR NOT NULL,
            snapshot_id VARCHAR,
            release_id VARCHAR,
            published_release_id VARCHAR,
            started_at TIMESTAMPTZ NOT NULL,
            finished_at TIMESTAMPTZ NOT NULL,
            duration_seconds DOUBLE NOT NULL,
            error_message VARCHAR,
            manifest_path VARCHAR NOT NULL,
            manifest_json VARCHAR NOT NULL
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline.releases (
            seq BIGINT DEFAULT nextval('pipeline.release_seq'),
            release_id VARCHAR PRIMARY KEY,
            snapshot_id VARCHAR NOT NULL,
            data_version VARCHAR NOT NULL,
            reference_date DATE NOT NULL,
            pipeline_version VARCHAR NOT NULL,
            run_id VARCHAR NOT NULL,
            quality_run_id VARCHAR NOT NULL,
            quality_status VARCHAR NOT NULL,
            status VARCHAR NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            published_at TIMESTAMPTZ,
            supersedes_release_id VARCHAR,
            release_json VARCHAR NOT NULL
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline.current_release (
            singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
            release_id VARCHAR NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        )
        """
    )


def _fetch_current_release(con: duckdb.DuckDBPyConnection) -> PublishedRelease | None:
    row = con.execute(
        """
        SELECT r.release_json
        FROM pipeline.current_release AS c
        JOIN pipeline.releases AS r ON c.release_id = r.release_id
        WHERE c.singleton_id = 1
        """
    ).fetchone()
    return None if row is None else PublishedRelease.from_dict(json.loads(str(row[0])))


def _fetch_release_by_id(
    con: duckdb.DuckDBPyConnection, release_id: str
) -> PublishedRelease | None:
    row = con.execute(
        "SELECT release_json FROM pipeline.releases WHERE release_id = ?",
        [release_id],
    ).fetchone()
    return None if row is None else PublishedRelease.from_dict(json.loads(str(row[0])))


def _has_valid_release_artifacts(release: PublishedRelease) -> bool:
    if release.quality_status != "passed":
        return False
    if not release.gold.manifest_path.is_file():
        return False
    if not release.quality.rule_results_path.is_file():
        return False
    if not release.gold.mart_paths:
        return False
    return all(path.is_file() for path in release.gold.mart_paths.values())


def _find_reusable_release(
    snapshot_id: str, config: PipelineConfig
) -> PublishedRelease | None:
    with _connect(config.duckdb_path) as con:
        rows = con.execute(
            """
            SELECT release_json
            FROM pipeline.releases
            WHERE snapshot_id = ? AND pipeline_version = ? AND quality_status = 'passed'
            ORDER BY seq DESC
            """,
            [snapshot_id, config.pipeline_version],
        ).fetchall()
    for row in rows:
        candidate = PublishedRelease.from_dict(json.loads(str(row[0])))
        if _has_valid_release_artifacts(candidate):
            return candidate
    return None


def _persist_run_manifest(manifest: PipelineRunManifest, config: PipelineConfig) -> None:
    payload = manifest.to_dict()
    _atomic_write_json(payload, manifest.manifest_path)
    manifest_json = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    with _connect(config.duckdb_path) as con:
        con.execute(
            """
            INSERT INTO pipeline.runs (
                run_id, prefect_flow_run_id, source_path, source_filename, source_sha256,
                data_version, reference_date, pipeline_version, force, auto_publish,
                status, outcome, snapshot_id, release_id, published_release_id,
                started_at, finished_at, duration_seconds, error_message,
                manifest_path, manifest_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                manifest.run_id,
                manifest.prefect_flow_run_id,
                str(manifest.source_path),
                manifest.source_filename,
                manifest.source_sha256,
                manifest.data_version,
                manifest.reference_date,
                manifest.pipeline_version,
                manifest.force,
                manifest.auto_publish,
                manifest.status,
                manifest.outcome,
                manifest.snapshot_id,
                manifest.release_id,
                manifest.published_release_id,
                manifest.started_at,
                manifest.finished_at,
                manifest.duration_seconds,
                manifest.error_message,
                str(manifest.manifest_path),
                manifest_json,
            ],
        )


def _register_candidate_release(
    *,
    run_id: str,
    snapshot_id: str,
    data_version: str,
    reference_date: date,
    silver_build: SilverBuild,
    quality_report: QualityGateResult,
    gold_build: GoldBuild,
    config: PipelineConfig,
) -> PublishedRelease:
    if not quality_report.gate_passed:
        raise _NonRetriableStepError(
            f"快照 '{snapshot_id}' 未通過品質閘門，不得登錄為候選版本。",
            outcome="quality_failed",
        )
    release_id = f"rel_{snapshot_id}_{uuid.uuid4().hex[:8]}"
    created_at = datetime.now(UTC)
    release = PublishedRelease(
        release_id=release_id,
        snapshot_id=snapshot_id,
        data_version=data_version,
        reference_date=reference_date,
        pipeline_version=config.pipeline_version,
        run_id=run_id,
        quality_run_id=quality_report.run_id,
        quality_status=quality_report.status,
        status="candidate",
        created_at=created_at,
        published_at=None,
        supersedes_release_id=None,
        silver=SilverLineage.from_silver_build(silver_build),
        gold=GoldLineage.from_gold_build(gold_build),
        quality=QualitySummary.from_gate_result(quality_report),
    )
    release_json = json.dumps(release.to_dict(), ensure_ascii=False, sort_keys=True)
    with _connect(config.duckdb_path) as con:
        con.execute(
            """
            INSERT INTO pipeline.releases (
                release_id, snapshot_id, data_version, reference_date, pipeline_version,
                run_id, quality_run_id, quality_status, status, created_at,
                published_at, supersedes_release_id, release_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                release.release_id,
                release.snapshot_id,
                release.data_version,
                release.reference_date,
                release.pipeline_version,
                release.run_id,
                release.quality_run_id,
                release.quality_status,
                release.status,
                release.created_at,
                release.published_at,
                release.supersedes_release_id,
                release_json,
            ],
        )
    return release


def promote_release(release_id: str, config: PipelineConfig) -> PublishedRelease:
    """將已通過品質閘門的候選版本原子切換為目前合格版本。"""
    with _connect(config.duckdb_path) as con:
        target = _fetch_release_by_id(con, release_id)
        if target is None:
            raise KeyError(f"Unknown release_id: {release_id}")
        if target.quality_status != "passed":
            raise ValueError(
                f"版本 '{release_id}' 品質狀態為 '{target.quality_status}'，"
                "不得發布為目前合格版本。"
            )
        for mart_name, mart_path in target.gold.mart_paths.items():
            if not mart_path.is_file():
                raise FileNotFoundError(
                    f"版本 '{release_id}' 的 Gold mart 檔案遺失：{mart_name} ({mart_path})"
                )

        previous = _fetch_current_release(con)
        if previous is not None and previous.release_id == target.release_id:
            _atomic_write_json(previous.to_dict(), config.current_release_json_path)
            return previous

        now = datetime.now(UTC)
        supersedes_id = previous.release_id if previous is not None else None
        promoted = replace(
            target,
            status="published",
            published_at=now,
            supersedes_release_id=supersedes_id,
        )
        promoted_json = json.dumps(promoted.to_dict(), ensure_ascii=False, sort_keys=True)

        con.begin()
        try:
            if previous is not None:
                superseded_prev = replace(previous, status="superseded")
                con.execute(
                    """
                    UPDATE pipeline.releases
                    SET status = ?, release_json = ?
                    WHERE release_id = ?
                    """,
                    [
                        "superseded",
                        json.dumps(superseded_prev.to_dict(), ensure_ascii=False, sort_keys=True),
                        previous.release_id,
                    ],
                )

            con.execute(
                """
                UPDATE pipeline.releases
                SET status = ?, published_at = ?, supersedes_release_id = ?, release_json = ?
                WHERE release_id = ?
                """,
                [
                    "published",
                    promoted.published_at,
                    promoted.supersedes_release_id,
                    promoted_json,
                    promoted.release_id,
                ],
            )
            con.execute(
                """
                INSERT INTO pipeline.current_release (singleton_id, release_id, updated_at)
                VALUES (1, ?, ?)
                ON CONFLICT (singleton_id) DO UPDATE SET
                    release_id = excluded.release_id,
                    updated_at = excluded.updated_at
                """,
                [promoted.release_id, now],
            )

            con.execute(f'CREATE SCHEMA IF NOT EXISTS "{config.published_gold_schema}"')
            for mart_name, mart_path in sorted(promoted.gold.mart_paths.items()):
                con.execute(
                    f'CREATE OR REPLACE TABLE "{config.published_gold_schema}"."{mart_name}" '
                    f"AS SELECT * FROM read_parquet({sql_literal(mart_path.as_posix())})"
                )
            con.commit()
        except Exception:
            con.rollback()
            raise

    _atomic_write_json(promoted.to_dict(), config.current_release_json_path)
    return promoted


def get_current_release(config: PipelineConfig) -> PublishedRelease | None:
    """查詢目前合格版本；若尚未發布任何合格版本則回傳 None。"""
    with _connect(config.duckdb_path) as con:
        return _fetch_current_release(con)


def list_releases(config: PipelineConfig) -> list[PublishedRelease]:
    """依登錄順序列出所有候選與已發布版本。"""
    with _connect(config.duckdb_path) as con:
        rows = con.execute(
            "SELECT release_json FROM pipeline.releases ORDER BY seq ASC"
        ).fetchall()
    return [PublishedRelease.from_dict(json.loads(str(row[0]))) for row in rows]


def get_pipeline_run(run_id: str, config: PipelineConfig) -> PipelineRunManifest | None:
    """依 run_id 查詢單一批次執行的 run manifest。"""
    with _connect(config.duckdb_path) as con:
        row = con.execute(
            "SELECT manifest_json FROM pipeline.runs WHERE run_id = ?",
            [run_id],
        ).fetchone()
    return None if row is None else PipelineRunManifest.from_dict(json.loads(str(row[0])))


def list_pipeline_runs(config: PipelineConfig) -> list[PipelineRunManifest]:
    """依執行順序列出所有批次執行的 run manifest。"""
    with _connect(config.duckdb_path) as con:
        rows = con.execute(
            "SELECT manifest_json FROM pipeline.runs ORDER BY seq ASC"
        ).fetchall()
    return [PipelineRunManifest.from_dict(json.loads(str(row[0]))) for row in rows]


def read_run_manifest(manifest_path: Path) -> PipelineRunManifest:
    """從 run_manifest.json 讀取並還原 PipelineRunManifest。"""
    raw = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    return PipelineRunManifest.from_dict(raw)


def read_published_gold_mart(mart_name: str, config: PipelineConfig) -> pa.Table:
    """唯讀查詢目前合格版本的指定 Gold mart Parquet。"""
    current = get_current_release(config)
    if current is None:
        raise LookupError("尚未發布任何目前合格版本，無法查詢已發布 Gold mart。")
    if mart_name not in current.gold.mart_paths:
        raise KeyError(
            f"目前合格版本 '{current.release_id}' 不包含 Gold mart '{mart_name}'；"
            f"可用 mart：{sorted(current.gold.mart_paths)}"
        )
    return pq.read_table(current.gold.mart_paths[mart_name])


_STEP_RUNTIME_TRACKER: dict[str, dict[str, Any]] = {}


def _record_task_runtime(step_token: str) -> tuple[str | None, int]:
    raw_id = getattr(prefect_task_run, "id", None)
    task_run_id = None if raw_id is None else str(raw_id)
    run_count = getattr(prefect_task_run, "run_count", None)
    attempts = int(run_count) if run_count is not None else 1
    state = _STEP_RUNTIME_TRACKER.get(step_token)
    if state is not None:
        state["prefect_task_run_id"] = task_run_id
        state["attempts"] = attempts
    return task_run_id, attempts


@task(name="ingest-bronze-snapshot", retry_condition_fn=_should_retry_task)
def _ingest_bronze_task(
    source_path: Path, bronze_config: BronzeConfig, step_token: str
) -> BronzeIngestionResult:
    _, attempts = _record_task_runtime(step_token)
    logger = get_run_logger()
    logger.info(
        "Bronze 登錄開始：source=%s data_version=%s attempt=%d",
        source_path.name,
        bronze_config.data_version,
        attempts,
    )
    res = ingest_bronze_snapshot(source_path, bronze_config)
    if not res.is_success or res.snapshot is None:
        msg = "; ".join(v.message for v in res.violations) or "Bronze 來源契約驗證失敗"
        raise _NonRetriableStepError(msg, outcome="contract_failed", payload=res)
    return res


@task(name="build-silver-models", retry_condition_fn=_should_retry_task)
def _build_silver_task(
    snapshot_id: str, silver_config: SilverConfig, force: bool, step_token: str
) -> SilverBuildResult:
    _, attempts = _record_task_runtime(step_token)
    logger = get_run_logger()
    logger.info(
        "Silver 建置開始：snapshot_id=%s force=%s attempt=%d",
        snapshot_id,
        force,
        attempts,
    )
    return build_silver_models(snapshot_id, silver_config, force=force)


@task(name="evaluate-quality-gate", retry_condition_fn=_should_retry_task)
def _evaluate_quality_task(
    snapshot_id: str, quality_config: QualityConfig, step_token: str
) -> QualityGateResult:
    _, attempts = _record_task_runtime(step_token)
    logger = get_run_logger()
    logger.info("三級品質閘門評估開始：snapshot_id=%s attempt=%d", snapshot_id, attempts)
    report = evaluate_quality_gate(snapshot_id, quality_config)
    if not report.gate_passed:
        failed_rules = [
            f"{r.rule_id}({r.failed_count})"
            for r in report.rule_results
            if r.severity == "ERROR" and r.failed_count > 0
        ]
        msg = (
            f"品質閘門未通過（結構性 ERROR：{', '.join(failed_rules)}），阻止發布 Gold。"
            if failed_rules
            else "品質閘門未通過，阻止發布 Gold。"
        )
        raise _NonRetriableStepError(msg, outcome="quality_failed", payload=report)
    return report


@task(name="build-gold-marts", retry_condition_fn=_should_retry_task)
def _build_gold_task(
    snapshot_id: str, gold_config: GoldConfig, step_token: str
) -> GoldBuildResult:
    _, attempts = _record_task_runtime(step_token)
    logger = get_run_logger()
    logger.info(
        "Gold dbt 建置開始：snapshot_id=%s schema=%s attempt=%d",
        snapshot_id,
        gold_config.gold_schema,
        attempts,
    )
    res = build_gold_marts(snapshot_id, gold_config)
    if not res.is_success or res.build is None:
        msg = f"Gold dbt 建置失敗（{res.outcome}）：{res.dbt_output[-500:]}"
        raise _NonRetriableStepError(msg, outcome="gold_failed", payload=res)
    return res


@task(name="audit-commercial-lineage", retry_condition_fn=_should_retry_task)
def _audit_lineage_task(
    gold_build: GoldBuild, duckdb_path: Path, step_token: str
) -> CommercialLineageAudit:
    _record_task_runtime(step_token)
    logger = get_run_logger()
    logger.info("商業 lineage 敏感欄位稽核開始：snapshot_id=%s", gold_build.snapshot_id)
    audit = audit_commercial_lineage(
        manifest_path=gold_build.manifest_path,
        duckdb_path=duckdb_path,
        mart_paths=gold_build.mart_paths,
    )
    if not audit.is_clean:
        msg = "; ".join(v.message for v in audit.violations)
        raise _NonRetriableStepError(msg, outcome="lineage_failed", payload=audit)
    return audit


@task(name="register-candidate-release", retry_condition_fn=_should_retry_task)
def _register_candidate_task(
    run_id: str,
    snapshot_id: str,
    data_version: str,
    reference_date: date,
    silver_build: SilverBuild,
    quality_report: QualityGateResult,
    gold_build: GoldBuild,
    config: PipelineConfig,
    step_token: str,
) -> PublishedRelease:
    _record_task_runtime(step_token)
    return _register_candidate_release(
        run_id=run_id,
        snapshot_id=snapshot_id,
        data_version=data_version,
        reference_date=reference_date,
        silver_build=silver_build,
        quality_report=quality_report,
        gold_build=gold_build,
        config=config,
    )


@task(name="promote-release", retry_condition_fn=_should_retry_task)
def _promote_release_task(
    release_id: str, config: PipelineConfig, step_token: str
) -> PublishedRelease:
    _record_task_runtime(step_token)
    logger = get_run_logger()
    logger.info("切換目前合格版本：release_id=%s", release_id)
    return promote_release(release_id, config)


def _run_step(
    *,
    name: str,
    task_fn: Any,
    config: PipelineConfig,
    steps: list[StepRecord],
    args: tuple[Any, ...],
) -> tuple[Any, StepRecord]:
    step_token = uuid.uuid4().hex
    tracker: dict[str, Any] = {"prefect_task_run_id": None, "attempts": 1}
    _STEP_RUNTIME_TRACKER[step_token] = tracker
    started_at = datetime.now(UTC)
    t0 = time.monotonic()
    configured = task_fn.with_options(
        retries=config.task_retries,
        retry_delay_seconds=config.task_retry_delay_seconds,
    )
    try:
        try:
            result = configured(*args, step_token)
        except Exception as exc:
            finished_at = datetime.now(UTC)
            record = StepRecord(
                name=name,
                status="failed",
                started_at=started_at,
                finished_at=finished_at,
                duration_seconds=round(time.monotonic() - t0, 6),
                attempts=int(tracker["attempts"]),
                prefect_task_run_id=tracker["prefect_task_run_id"],
                error_message=str(exc),
            )
            steps.append(record)
            raise
        finished_at = datetime.now(UTC)
        record = StepRecord(
            name=name,
            status="completed",
            started_at=started_at,
            finished_at=finished_at,
            duration_seconds=round(time.monotonic() - t0, 6),
            attempts=int(tracker["attempts"]),
            prefect_task_run_id=tracker["prefect_task_run_id"],
        )
        steps.append(record)
        return result, record
    finally:
        _STEP_RUNTIME_TRACKER.pop(step_token, None)


@flow(
    name="moi-snapshot-pipeline",
    task_runner=SequentialTaskRunner(),
    validate_parameters=False,
)
def run_snapshot_pipeline(
    source_path: Path,
    data_version: str,
    config: PipelineConfig,
    *,
    reference_date: date | None = None,
    force: bool = False,
    auto_publish: bool = True,
) -> PipelineRunManifest:
    """以單一入口執行完整快照批次管線並記錄 run manifest 與發布控制狀態。"""
    source_path = Path(source_path)
    resolved_ref_date = (
        reference_date if reference_date is not None else config.reference_date
    )
    run_id = uuid.uuid4().hex
    raw_flow_id = getattr(prefect_flow_run, "id", None)
    prefect_flow_run_id = None if raw_flow_id is None else str(raw_flow_id)
    started_at = datetime.now(UTC)
    t0 = time.monotonic()
    steps: list[StepRecord] = []
    manifest_path = config.run_manifest_path(run_id)
    logger = get_run_logger()

    snapshot_id: str | None = None
    source_sha256: str | None = None
    bronze_outcome: IngestionOutcome | None = None
    silver_outcome: SilverBuildOutcome | None = None
    gold_outcome: GoldBuildOutcome | None = None
    quality_summary: QualitySummary | None = None
    silver_lineage: SilverLineage | None = None
    gold_lineage: GoldLineage | None = None
    release_id: str | None = None

    def _finalize(
        *,
        status: PipelineRunStatus,
        outcome: PipelineRunOutcome,
        error_message: str | None = None,
    ) -> PipelineRunManifest:
        current = get_current_release(config)
        finished_at = datetime.now(UTC)
        manifest = PipelineRunManifest(
            run_id=run_id,
            prefect_flow_run_id=prefect_flow_run_id,
            source_path=source_path,
            source_filename=source_path.name,
            source_sha256=source_sha256,
            data_version=data_version,
            reference_date=resolved_ref_date,
            pipeline_version=config.pipeline_version,
            force=force,
            auto_publish=auto_publish,
            status=status,
            outcome=outcome,
            snapshot_id=snapshot_id,
            bronze_outcome=bronze_outcome,
            silver_outcome=silver_outcome,
            gold_outcome=gold_outcome,
            quality=quality_summary,
            silver=silver_lineage,
            gold=gold_lineage,
            release_id=release_id,
            published_release_id=None if current is None else current.release_id,
            steps=tuple(steps),
            started_at=started_at,
            finished_at=finished_at,
            duration_seconds=round(time.monotonic() - t0, 6),
            error_message=error_message,
            manifest_path=manifest_path,
        )
        _persist_run_manifest(manifest, config)
        return manifest

    try:
        bronze_cfg = config.bronze_config(data_version, reference_date=resolved_ref_date)
        bronze_res, _ = _run_step(
            name="bronze_ingest",
            task_fn=_ingest_bronze_task,
            config=config,
            steps=steps,
            args=(source_path, bronze_cfg),
        )
        bronze_outcome = bronze_res.outcome
        assert bronze_res.snapshot is not None
        snapshot = bronze_res.snapshot
        snapshot_id = snapshot.snapshot_id
        source_sha256 = snapshot.source_sha256

        silver_res, _ = _run_step(
            name="silver_build",
            task_fn=_build_silver_task,
            config=config,
            steps=steps,
            args=(snapshot_id, config.silver_config(), force),
        )
        silver_outcome = silver_res.outcome
        if silver_res.build is not None:
            silver_lineage = SilverLineage.from_silver_build(silver_res.build)
        elif not silver_res.is_success:
            gran_msg = "; ".join(v.message for v in silver_res.violations) or "Silver 粒度契約失敗"
            steps[-1] = StepRecord(
                name=steps[-1].name,
                status="failed",
                started_at=steps[-1].started_at,
                finished_at=steps[-1].finished_at,
                duration_seconds=steps[-1].duration_seconds,
                attempts=steps[-1].attempts,
                prefect_task_run_id=steps[-1].prefect_task_run_id,
                error_message=gran_msg,
            )

        if (
            not force
            and bronze_outcome == "duplicate_skipped"
            and silver_outcome == "already_built"
            and silver_res.build is not None
        ):
            reusable = _find_reusable_release(snapshot_id, config)
            if reusable is not None:
                quality_summary = reusable.quality
                gold_lineage = reusable.gold
                release_id = reusable.release_id
                current = get_current_release(config)
                if auto_publish and (current is None or current.release_id != reusable.release_id):
                    promoted, _ = _run_step(
                        name="promote_release",
                        task_fn=_promote_release_task,
                        config=config,
                        steps=steps,
                        args=(reusable.release_id, config),
                    )
                    release_id = promoted.release_id
                    logger.info("沿用既有合格版本並切換為目前發布：%s", promoted.release_id)
                    return _finalize(status="succeeded", outcome="published")

                logger.info(
                    "冪等重跑命中既有合格版本，未新增重複快照或版本：%s",
                    reusable.release_id,
                )
                return _finalize(status="succeeded", outcome="idempotent_reused")

        quality_report, _ = _run_step(
            name="quality_gate",
            task_fn=_evaluate_quality_task,
            config=config,
            steps=steps,
            args=(snapshot_id, config.quality_config()),
        )
        quality_summary = QualitySummary.from_gate_result(quality_report)

        if not silver_res.is_success or silver_res.build is None:
            msg = "; ".join(v.message for v in silver_res.violations) or "Silver 粒度契約失敗"
            failed_manifest = _finalize(
                status="failed", outcome="granularity_failed", error_message=msg
            )
            raise PipelineExecutionError(msg, manifest=failed_manifest)

        gold_res, _ = _run_step(
            name="gold_build",
            task_fn=_build_gold_task,
            config=config,
            steps=steps,
            args=(snapshot_id, config.gold_config()),
        )
        gold_outcome = gold_res.outcome
        assert gold_res.build is not None
        gold_build = gold_res.build
        gold_lineage = GoldLineage.from_gold_build(gold_build)

        _run_step(
            name="commercial_lineage_audit",
            task_fn=_audit_lineage_task,
            config=config,
            steps=steps,
            args=(gold_build, config.duckdb_path),
        )

        candidate, _ = _run_step(
            name="register_candidate",
            task_fn=_register_candidate_task,
            config=config,
            steps=steps,
            args=(
                run_id,
                snapshot_id,
                data_version,
                resolved_ref_date,
                silver_res.build,
                quality_report,
                gold_build,
                config,
            ),
        )
        release_id = candidate.release_id

        if auto_publish:
            promoted, _ = _run_step(
                name="promote_release",
                task_fn=_promote_release_task,
                config=config,
                steps=steps,
                args=(candidate.release_id, config),
            )
            release_id = promoted.release_id
            logger.info("快照管線完成並發布目前合格版本：%s", promoted.release_id)
            return _finalize(status="succeeded", outcome="published")

        logger.info("快照管線完成，候選版本待切換：%s", candidate.release_id)
        return _finalize(status="succeeded", outcome="candidate_ready")

    except PipelineExecutionError:
        raise
    except _NonRetriableStepError as exc:
        if isinstance(exc.payload, BronzeIngestionResult):
            bronze_outcome = exc.payload.outcome
        elif isinstance(exc.payload, QualityGateResult):
            quality_summary = QualitySummary.from_gate_result(exc.payload)
        elif isinstance(exc.payload, GoldBuildResult):
            gold_outcome = exc.payload.outcome
        failed_manifest = _finalize(
            status="failed", outcome=exc.outcome, error_message=str(exc)
        )
        raise PipelineExecutionError(str(exc), manifest=failed_manifest) from exc
    except Exception as exc:
        failed_manifest = _finalize(
            status="failed", outcome="execution_failed", error_message=str(exc)
        )
        raise PipelineExecutionError(str(exc), manifest=failed_manifest) from exc


def verify_ci_e2e(
    *,
    work_dir: Path,
    n_households: int = 20,
    seed: int = 42,
    data_version: str = "2023H1_CI",
) -> dict[str, Any]:
    """以獨立合成 fixture 依序驗證成功發布、冪等重跑與品質 ERROR 保護三種端到端情境。"""
    work_dir = Path(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    ref_date = date.fromisoformat(REFERENCE_DATE)
    cfg = PipelineConfig(
        bronze_dir=work_dir / "bronze",
        silver_dir=work_dir / "silver",
        quality_dir=work_dir / "quality",
        gold_dir=work_dir / "gold",
        duckdb_path=work_dir / "warehouse.duckdb",
        reference_date=ref_date,
        task_retries=1,
        task_retry_delay_seconds=0.0,
    )

    good_csv = work_dir / f"{SOURCE_FILENAME_PREFIX}_CI_GOOD.csv"
    write_fixture_csv(good_csv, n_households=n_households, seed=seed)

    # 1. 成功執行並發布目前合格版本
    m_success = run_snapshot_pipeline(good_csv, data_version, cfg)
    if m_success.status != "succeeded" or m_success.outcome != "published":
        raise RuntimeError(f"CI E2E 成功情境未發布：{m_success.outcome}")
    current_v1 = get_current_release(cfg)
    if current_v1 is None or current_v1.release_id != m_success.release_id:
        raise RuntimeError("CI E2E 成功情境後未正確設定目前合格版本。")
    mart_v1 = read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg)

    # 2. 相同來源冪等重跑：不新增 snapshot／release、Gold 不倍增、仍留存稽核 run
    m_idempotent = run_snapshot_pipeline(good_csv, data_version, cfg)
    if m_idempotent.status != "succeeded" or m_idempotent.outcome != "idempotent_reused":
        raise RuntimeError(f"CI E2E 冪等重跑未命中重用：{m_idempotent.outcome}")
    if len(list_snapshots(cfg.bronze_config(data_version))) != 1:
        raise RuntimeError("CI E2E 冪等重跑意外新增重複 Bronze snapshot。")
    if len(list_releases(cfg)) != 1:
        raise RuntimeError("CI E2E 冪等重跑意外新增重複 release。")
    if not read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg).equals(mart_v1):
        raise RuntimeError("CI E2E 冪等重跑改變了已發布 Gold 內容。")

    # 3. 刻意注入結構性 ERROR（重複 person_sn）：新執行失敗且既有目前合格版本維持不變
    corrupted_rows = generate_fixture_rows(n_households=max(2, min(5, n_households)), seed=seed + 1)
    dup_row = dict(corrupted_rows[0])
    dup_row["gender_cd"] = "2" if dup_row["gender_cd"] == "1" else "1"
    corrupted_rows.append(dup_row)
    bad_csv = work_dir / f"{SOURCE_FILENAME_PREFIX}_CI_ERROR.csv"
    with bad_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(SOURCE_COLUMN_NAMES))
        writer.writeheader()
        writer.writerows(corrupted_rows)

    try:
        run_snapshot_pipeline(bad_csv, f"{data_version}_ERR", cfg)
    except PipelineExecutionError as exc:
        m_error = exc.manifest
    else:
        raise RuntimeError("CI E2E 品質失敗情境未攔截重複 person_sn ERROR。")

    if m_error.status != "failed" or m_error.outcome != "quality_failed":
        raise RuntimeError(f"CI E2E 品質失敗情境結果非預期：{m_error.outcome}")
    current_after_error = get_current_release(cfg)
    if current_after_error != current_v1:
        raise RuntimeError("CI E2E 品質失敗情境竟改寫了既有目前合格版本。")
    if not read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg).equals(mart_v1):
        raise RuntimeError("CI E2E 品質失敗情境竟污染了已發布 Gold 資料。")

    return {
        "protected_release_id": current_v1.release_id,
        "snapshot_count": len(list_snapshots(cfg.bronze_config(data_version))),
        "release_count": len(list_releases(cfg)),
        "run_count": len(list_pipeline_runs(cfg)),
        "success_run": m_success.to_dict(),
        "idempotent_run": m_idempotent.to_dict(),
        "error_run": m_error.to_dict(),
    }


def _emit_output(payload: dict[str, Any], *, as_json: bool, summary: str) -> None:
    if as_json:
        print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(summary)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="MOI 快照批次管線編排與發布控制命令列")
    subparsers = parser.add_subparsers(dest="command", required=True)

    run_cmd = subparsers.add_parser("run", help="以單一入口執行完整快照批次流程。")
    run_cmd.add_argument("--source", type=Path, required=True, help="來源 CSV 檔案路徑")
    run_cmd.add_argument("--data-version", type=str, required=True, help="資料版本識別字串")
    run_cmd.add_argument("--config", type=Path, required=True, help="管線設定 YAML 路徑")
    run_cmd.add_argument(
        "--reference-date",
        type=str,
        default=None,
        help="選填資料基準日（YYYY-MM-DD，預設沿用設定檔）",
    )
    run_cmd.add_argument("--force", action="store_true", help="強制重建既有快照的 Silver/Gold")
    run_cmd.add_argument(
        "--no-publish",
        action="store_true",
        help="僅登錄候選版本，不自動切換目前合格版本",
    )
    run_cmd.add_argument("--json", action="store_true", help="以 JSON 格式輸出 run manifest")

    promote_cmd = subparsers.add_parser(
        "promote", help="將既有合格候選版本切換為目前合格版本。"
    )
    promote_cmd.add_argument("--release-id", type=str, required=True, help="候選版本 release_id")
    promote_cmd.add_argument("--config", type=Path, required=True, help="管線設定 YAML 路徑")
    promote_cmd.add_argument("--json", action="store_true", help="以 JSON 格式輸出發布資訊")

    e2e_cmd = subparsers.add_parser(
        "verify-ci-e2e",
        help="以獨立合成 fixture 驗證成功、冪等重跑與品質失敗保護三種端到端情境。",
    )
    e2e_cmd.add_argument("--work-dir", type=Path, required=True, help="CI 暫存工作目錄")
    e2e_cmd.add_argument("--households", type=int, default=20)
    e2e_cmd.add_argument("--seed", type=int, default=42)
    e2e_cmd.add_argument("--data-version", type=str, default="2023H1_CI")
    e2e_cmd.add_argument("--json", action="store_true")

    args = parser.parse_args(argv)

    if args.command == "run":
        cfg = PipelineConfig.from_yaml(args.config)
        ref_date = None if args.reference_date is None else date.fromisoformat(args.reference_date)
        try:
            manifest = run_snapshot_pipeline(
                source_path=args.source,
                data_version=args.data_version,
                config=cfg,
                reference_date=ref_date,
                force=bool(args.force),
                auto_publish=not bool(args.no_publish),
            )
        except PipelineExecutionError as exc:
            _emit_output(
                exc.manifest.to_dict(),
                as_json=bool(args.json),
                summary=(
                    f"[FAILED] run_id={exc.manifest.run_id} outcome={exc.manifest.outcome} "
                    f"published={exc.manifest.published_release_id} error={exc}"
                ),
            )
            return 1

        _emit_output(
            manifest.to_dict(),
            as_json=bool(args.json),
            summary=(
                f"[SUCCEEDED] run_id={manifest.run_id} outcome={manifest.outcome} "
                f"snapshot={manifest.snapshot_id} release={manifest.release_id} "
                f"published={manifest.published_release_id}"
            ),
        )
        return 0

    if args.command == "promote":
        cfg = PipelineConfig.from_yaml(args.config)
        promoted = promote_release(args.release_id, cfg)
        _emit_output(
            promoted.to_dict(),
            as_json=bool(args.json),
            summary=(
                f"[PROMOTED] release_id={promoted.release_id} "
                f"snapshot={promoted.snapshot_id} supersedes={promoted.supersedes_release_id}"
            ),
        )
        return 0

    if args.command == "verify-ci-e2e":
        summary = verify_ci_e2e(
            work_dir=args.work_dir,
            n_households=args.households,
            seed=args.seed,
            data_version=args.data_version,
        )
        _emit_output(
            summary,
            as_json=bool(args.json),
            summary=(
                f"[CI-E2E PASSED] protected_release={summary['protected_release_id']} "
                f"runs={summary['run_count']} releases={summary['release_count']}"
            ),
        )
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
