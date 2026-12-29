"""完整快照執行證據收集、發布保護驗證與公開報表產生器。

依序於指定管線環境執行並記錄三種可稽核情境：
1. 成功執行並發布目前合格版本（`published`）；
2. 相同來源冪等重跑（`idempotent_reused`），驗證快照與版本不倍增、已發布 Gold 不變；
3. 以獨立合成 fixture 注入結構性 ERROR 觸發品質失敗（`quality_failed`），
   驗證失敗版本不得覆蓋既有的目前合格版本與已發布 Gold 內容。

所有產出的 JSON 與 Markdown 證據僅包含彙整統計、耗時、檔案大小、品質規則摘要、
執行環境與 dbt lineage 結構，嚴格排除任何個別模擬人口／家戶明細列與本機絕對路徑
（見 docs/adr/0003），並強制標示官方來源、資料已加工與模擬資料限制。
"""

from __future__ import annotations

import argparse
import csv
import ctypes
import hashlib
import importlib.metadata
import json
import os
import platform
import tempfile
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import prefect
import pyarrow
import streamlit

from moi_pipeline import __version__ as PIPELINE_VERSION
from moi_pipeline.bronze import get_snapshot, list_snapshots
from moi_pipeline.dashboard.logic import SOURCE_ATTRIBUTION_TEXT, STATIC_DATA_LIMITATIONS
from moi_pipeline.fixtures import generate_fixture_rows
from moi_pipeline.gold import (
    COUNTY_HOUSEHOLD_PROFILE_MART,
    TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
    TOWNSHIP_SERVICE_DEMAND_PROXY_MART,
    audit_commercial_lineage,
)
from moi_pipeline.pipeline import (
    PipelineConfig,
    PipelineExecutionError,
    PipelineRunManifest,
    PublishedRelease,
    get_current_release,
    list_pipeline_runs,
    list_releases,
    run_snapshot_pipeline,
)
from moi_pipeline.quality import get_latest_quality_report
from moi_pipeline.source_schema import SOURCE_COLUMN_NAMES, SOURCE_FILENAME_PREFIX

_HASH_CHUNK_BYTES = 1024 * 1024


@dataclass(frozen=True)
class EnvironmentEvidence:
    os_name: str
    os_release: str
    machine: str
    cpu_model: str
    cpu_logical_cores: int | None
    ram_gb: float | None
    python_version: str
    duckdb_version: str
    pyarrow_version: str
    prefect_version: str
    dbt_core_version: str
    dbt_duckdb_version: str
    streamlit_version: str
    pipeline_version: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "os_name": self.os_name,
            "os_release": self.os_release,
            "machine": self.machine,
            "cpu_model": self.cpu_model,
            "cpu_logical_cores": self.cpu_logical_cores,
            "ram_gb": self.ram_gb,
            "python_version": self.python_version,
            "duckdb_version": self.duckdb_version,
            "pyarrow_version": self.pyarrow_version,
            "prefect_version": self.prefect_version,
            "dbt_core_version": self.dbt_core_version,
            "dbt_duckdb_version": self.dbt_duckdb_version,
            "streamlit_version": self.streamlit_version,
            "pipeline_version": self.pipeline_version,
        }


@dataclass(frozen=True)
class StepEvidence:
    name: str
    status: str
    duration_seconds: float
    attempts: int
    prefect_task_run_id: str | None
    error_message: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "status": self.status,
            "duration_seconds": self.duration_seconds,
            "attempts": self.attempts,
            "prefect_task_run_id": self.prefect_task_run_id,
            "error_message": self.error_message,
        }


@dataclass(frozen=True)
class RunEvidence:
    run_id: str
    prefect_flow_run_id: str | None
    source_filename: str
    source_sha256: str | None
    data_version: str
    reference_date: str
    status: str
    outcome: str
    snapshot_id: str | None
    bronze_outcome: str | None
    silver_outcome: str | None
    gold_outcome: str | None
    release_id: str | None
    published_release_id: str | None
    started_at: str
    finished_at: str
    duration_seconds: float
    error_message: str | None
    steps: tuple[StepEvidence, ...]

    @classmethod
    def from_manifest(cls, manifest: PipelineRunManifest) -> RunEvidence:
        return cls(
            run_id=manifest.run_id,
            prefect_flow_run_id=manifest.prefect_flow_run_id,
            source_filename=manifest.source_filename,
            source_sha256=manifest.source_sha256,
            data_version=manifest.data_version,
            reference_date=manifest.reference_date.isoformat(),
            status=manifest.status,
            outcome=manifest.outcome,
            snapshot_id=manifest.snapshot_id,
            bronze_outcome=manifest.bronze_outcome,
            silver_outcome=manifest.silver_outcome,
            gold_outcome=manifest.gold_outcome,
            release_id=manifest.release_id,
            published_release_id=manifest.published_release_id,
            started_at=manifest.started_at.isoformat(),
            finished_at=manifest.finished_at.isoformat(),
            duration_seconds=manifest.duration_seconds,
            error_message=manifest.error_message,
            steps=tuple(
                StepEvidence(
                    name=s.name,
                    status=s.status,
                    duration_seconds=s.duration_seconds,
                    attempts=s.attempts,
                    prefect_task_run_id=s.prefect_task_run_id,
                    error_message=s.error_message,
                )
                for s in manifest.steps
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "prefect_flow_run_id": self.prefect_flow_run_id,
            "source_filename": self.source_filename,
            "source_sha256": self.source_sha256,
            "data_version": self.data_version,
            "reference_date": self.reference_date,
            "status": self.status,
            "outcome": self.outcome,
            "snapshot_id": self.snapshot_id,
            "bronze_outcome": self.bronze_outcome,
            "silver_outcome": self.silver_outcome,
            "gold_outcome": self.gold_outcome,
            "release_id": self.release_id,
            "published_release_id": self.published_release_id,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_seconds": self.duration_seconds,
            "error_message": self.error_message,
            "steps": [s.to_dict() for s in self.steps],
        }


@dataclass(frozen=True)
class StorageEvidence:
    source_csv_bytes: int
    bronze_csv_bytes: int
    silver_file_bytes: dict[str, int]
    silver_total_bytes: int
    quality_file_bytes: dict[str, int]
    quality_total_bytes: int
    gold_file_bytes: dict[str, int]
    gold_total_bytes: int
    duckdb_bytes: int
    silver_to_source_ratio: float
    gold_to_source_ratio: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_csv_bytes": self.source_csv_bytes,
            "bronze_csv_bytes": self.bronze_csv_bytes,
            "silver_file_bytes": dict(sorted(self.silver_file_bytes.items())),
            "silver_total_bytes": self.silver_total_bytes,
            "quality_file_bytes": dict(sorted(self.quality_file_bytes.items())),
            "quality_total_bytes": self.quality_total_bytes,
            "gold_file_bytes": dict(sorted(self.gold_file_bytes.items())),
            "gold_total_bytes": self.gold_total_bytes,
            "duckdb_bytes": self.duckdb_bytes,
            "silver_to_source_ratio": self.silver_to_source_ratio,
            "gold_to_source_ratio": self.gold_to_source_ratio,
        }


@dataclass(frozen=True)
class ReconciliationEvidence:
    source_row_count: int
    unique_person_count: int
    unique_household_count: int
    valid_area_unit_count: int
    valid_county_count: int
    gold_mart_row_counts: dict[str, int]
    source_equals_persons: bool
    gold_township_matches_area_units: bool
    snapshot_evidence_note: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_row_count": self.source_row_count,
            "unique_person_count": self.unique_person_count,
            "unique_household_count": self.unique_household_count,
            "valid_area_unit_count": self.valid_area_unit_count,
            "valid_county_count": self.valid_county_count,
            "gold_mart_row_counts": dict(sorted(self.gold_mart_row_counts.items())),
            "source_equals_persons": self.source_equals_persons,
            "gold_township_matches_area_units": self.gold_township_matches_area_units,
            "snapshot_evidence_note": self.snapshot_evidence_note,
        }


@dataclass(frozen=True)
class QualityRuleEvidence:
    rule_id: str
    severity: str
    entity: str
    affected_column: str
    checked_count: int
    failed_count: int
    failure_rate: float
    passed: bool
    description: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_id": self.rule_id,
            "severity": self.severity,
            "entity": self.entity,
            "affected_column": self.affected_column,
            "checked_count": self.checked_count,
            "failed_count": self.failed_count,
            "failure_rate": self.failure_rate,
            "passed": self.passed,
            "description": self.description,
        }


@dataclass(frozen=True)
class QualityEvidence:
    run_id: str
    status: str
    total_rules: int
    error_rules_total: int
    error_rules_failed: int
    quarantine_rules_total: int
    quarantine_rules_triggered: int
    quarantine_record_count: int
    warning_rules_total: int
    warning_rules_triggered: int
    rules: tuple[QualityRuleEvidence, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "status": self.status,
            "total_rules": self.total_rules,
            "error_rules_total": self.error_rules_total,
            "error_rules_failed": self.error_rules_failed,
            "quarantine_rules_total": self.quarantine_rules_total,
            "quarantine_rules_triggered": self.quarantine_rules_triggered,
            "quarantine_record_count": self.quarantine_record_count,
            "warning_rules_total": self.warning_rules_total,
            "warning_rules_triggered": self.warning_rules_triggered,
            "rules": [r.to_dict() for r in self.rules],
        }


@dataclass(frozen=True)
class LineageEvidence:
    is_clean: bool
    commercial_marts: tuple[str, ...]
    all_gold_marts: tuple[str, ...]
    inspected_nodes: tuple[str, ...]
    dbt_test_count: int
    edges: tuple[tuple[str, str], ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "is_clean": self.is_clean,
            "commercial_marts": list(self.commercial_marts),
            "all_gold_marts": list(self.all_gold_marts),
            "inspected_nodes": list(self.inspected_nodes),
            "dbt_test_count": self.dbt_test_count,
            "edges": [list(edge) for edge in self.edges],
        }


@dataclass(frozen=True)
class IdempotentVerification:
    snapshot_count_before: int
    snapshot_count_after: int
    snapshot_count_unchanged: bool
    release_count_before: int
    release_count_after: int
    release_count_unchanged: bool
    published_release_id_before: str
    published_release_id_after: str | None
    published_release_unchanged: bool
    gold_content_identical: bool
    run_count_after: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "snapshot_count_before": self.snapshot_count_before,
            "snapshot_count_after": self.snapshot_count_after,
            "snapshot_count_unchanged": self.snapshot_count_unchanged,
            "release_count_before": self.release_count_before,
            "release_count_after": self.release_count_after,
            "release_count_unchanged": self.release_count_unchanged,
            "published_release_id_before": self.published_release_id_before,
            "published_release_id_after": self.published_release_id_after,
            "published_release_unchanged": self.published_release_unchanged,
            "gold_content_identical": self.gold_content_identical,
            "run_count_after": self.run_count_after,
        }


@dataclass(frozen=True)
class QualityFailureVerification:
    injected_error_scenario: str
    error_rules_failed: int
    failed_error_rule_ids: tuple[str, ...]
    protected_release_id: str
    published_release_after: str | None
    published_release_preserved: bool
    gold_content_identical: bool
    run_count_after: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "injected_error_scenario": self.injected_error_scenario,
            "error_rules_failed": self.error_rules_failed,
            "failed_error_rule_ids": list(self.failed_error_rule_ids),
            "protected_release_id": self.protected_release_id,
            "published_release_after": self.published_release_after,
            "published_release_preserved": self.published_release_preserved,
            "gold_content_identical": self.gold_content_identical,
            "run_count_after": self.run_count_after,
        }


@dataclass(frozen=True)
class SnapshotEvidenceReport:
    generated_at: str
    data_version: str
    reference_date: str
    source_attribution: str
    data_limitations: tuple[str, ...]
    environment: EnvironmentEvidence
    reconciliation: ReconciliationEvidence
    storage: StorageEvidence
    quality: QualityEvidence
    lineage: LineageEvidence
    success_run: RunEvidence
    idempotent_run: RunEvidence
    idempotent_verification: IdempotentVerification
    quality_failure_run: RunEvidence
    quality_failure_verification: QualityFailureVerification

    def to_dict(self) -> dict[str, Any]:
        return {
            "generated_at": self.generated_at,
            "data_version": self.data_version,
            "reference_date": self.reference_date,
            "source_attribution": self.source_attribution,
            "data_limitations": list(self.data_limitations),
            "environment": self.environment.to_dict(),
            "reconciliation": self.reconciliation.to_dict(),
            "storage": self.storage.to_dict(),
            "quality": self.quality.to_dict(),
            "lineage": self.lineage.to_dict(),
            "success_run": self.success_run.to_dict(),
            "idempotent_run": self.idempotent_run.to_dict(),
            "idempotent_verification": self.idempotent_verification.to_dict(),
            "quality_failure_run": self.quality_failure_run.to_dict(),
            "quality_failure_verification": self.quality_failure_verification.to_dict(),
        }


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(_HASH_CHUNK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def _detect_ram_gb() -> float | None:
    if os.name == "nt":
        class _MemoryStatusEx(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        status = _MemoryStatusEx()
        status.dwLength = ctypes.sizeof(_MemoryStatusEx)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            return round(status.ullTotalPhys / (1024**3), 2)
        return None

    meminfo = Path("/proc/meminfo")
    if meminfo.is_file():
        for line in meminfo.read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.startswith("MemTotal:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    return round(int(parts[1]) / (1024**2), 2)
    return None


def _package_version(name: str) -> str:
    try:
        return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        return "unknown"


def _collect_environment() -> EnvironmentEvidence:
    return EnvironmentEvidence(
        os_name=platform.system(),
        os_release=platform.release(),
        machine=platform.machine(),
        cpu_model=platform.processor() or platform.machine(),
        cpu_logical_cores=os.cpu_count(),
        ram_gb=_detect_ram_gb(),
        python_version=platform.python_version(),
        duckdb_version=duckdb.__version__,
        pyarrow_version=pyarrow.__version__,
        prefect_version=prefect.__version__,
        dbt_core_version=_package_version("dbt-core"),
        dbt_duckdb_version=_package_version("dbt-duckdb"),
        streamlit_version=streamlit.__version__,
        pipeline_version=PIPELINE_VERSION,
    )


def _snapshot_gold_hashes(release: PublishedRelease) -> dict[str, str]:
    return {
        name: _file_sha256(path)
        for name, path in sorted(release.gold.mart_paths.items())
    }


def _collect_storage(
    *,
    source_path: Path,
    bronze_csv_path: Path,
    release: PublishedRelease,
    duckdb_path: Path,
) -> StorageEvidence:
    source_bytes = source_path.stat().st_size
    bronze_bytes = bronze_csv_path.stat().st_size

    silver_paths = [
        release.silver.persons_path,
        release.silver.households_path,
        release.silver.area_units_path,
    ]
    if (
        release.silver.village_units_path is not None
        and release.silver.village_units_path.is_file()
    ):
        silver_paths.append(release.silver.village_units_path)
    silver_file_bytes = {p.name: p.stat().st_size for p in silver_paths}
    silver_total = sum(silver_file_bytes.values())

    quality_paths = [release.quality.rule_results_path]
    if (
        release.quality.quarantine_records_path is not None
        and release.quality.quarantine_records_path.is_file()
    ):
        quality_paths.append(release.quality.quarantine_records_path)
    quality_file_bytes = {p.name: p.stat().st_size for p in quality_paths}
    quality_total = sum(quality_file_bytes.values())

    gold_file_bytes = {p.name: p.stat().st_size for p in sorted(release.gold.mart_paths.values())}
    gold_total = sum(gold_file_bytes.values())

    duckdb_bytes = duckdb_path.stat().st_size if duckdb_path.is_file() else 0
    silver_ratio = round(silver_total / source_bytes, 4) if source_bytes > 0 else 0.0
    gold_ratio = round(gold_total / source_bytes, 6) if source_bytes > 0 else 0.0

    return StorageEvidence(
        source_csv_bytes=source_bytes,
        bronze_csv_bytes=bronze_bytes,
        silver_file_bytes=silver_file_bytes,
        silver_total_bytes=silver_total,
        quality_file_bytes=quality_file_bytes,
        quality_total_bytes=quality_total,
        gold_file_bytes=gold_file_bytes,
        gold_total_bytes=gold_total,
        duckdb_bytes=duckdb_bytes,
        silver_to_source_ratio=silver_ratio,
        gold_to_source_ratio=gold_ratio,
    )


def _collect_lineage(
    *,
    release: PublishedRelease,
    duckdb_path: Path,
) -> LineageEvidence:
    audit = audit_commercial_lineage(
        manifest_path=release.gold.manifest_path,
        duckdb_path=duckdb_path,
        mart_paths=release.gold.mart_paths,
    )
    manifest = json.loads(release.gold.manifest_path.read_text(encoding="utf-8"))
    nodes: dict[str, dict[str, Any]] = manifest.get("nodes", {})
    sources: dict[str, dict[str, Any]] = manifest.get("sources", {})
    parent_map: dict[str, list[str]] = manifest.get("parent_map", {})

    def _short_name(node_id: str) -> str:
        if node_id in nodes:
            return str(nodes[node_id]["name"])
        if node_id in sources:
            src = sources[node_id]
            return f"{src.get('source_name', 'source')}.{src['name']}"
        return node_id

    dbt_test_count = sum(
        1 for node in nodes.values() if node.get("resource_type") == "test"
    )
    model_ids = sorted(
        nid for nid, node in nodes.items() if node.get("resource_type") == "model"
    )
    edge_set: set[tuple[str, str]] = set()
    for child_id in model_ids:
        child_label = _short_name(child_id)
        for parent_id in parent_map.get(child_id, ()):
            if parent_id in nodes or parent_id in sources:
                edge_set.add((_short_name(parent_id), child_label))

    return LineageEvidence(
        is_clean=audit.is_clean,
        commercial_marts=tuple(_short_name(nid) for nid in audit.commercial_marts),
        all_gold_marts=tuple(sorted(release.gold.mart_paths.keys())),
        inspected_nodes=tuple(_short_name(nid) for nid in audit.inspected_lineage_nodes),
        dbt_test_count=dbt_test_count,
        edges=tuple(sorted(edge_set)),
    )


def _count_valid_counties(duckdb_path: Path, published_schema: str) -> int:
    with duckdb.connect(str(duckdb_path), read_only=True) as con:
        query = (
            "SELECT COUNT(DISTINCT coun_cd) "
            f'FROM "{published_schema}"."{COUNTY_HOUSEHOLD_PROFILE_MART}"'
        )
        row = con.execute(query).fetchone()
    return 0 if row is None else int(row[0])


def _write_synthetic_error_csv(dest_path: Path, *, seed: int = 999) -> Path:
    """以獨立生成的合成 fixture 注入重複 person_sn，不接觸任何官方資料列。"""
    rows = generate_fixture_rows(n_households=3, seed=seed)
    dup_row = dict(rows[0])
    dup_row["gender_cd"] = "2" if dup_row["gender_cd"] == "1" else "1"
    rows.append(dup_row)
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    with dest_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(SOURCE_COLUMN_NAMES))
        writer.writeheader()
        writer.writerows(rows)
    return dest_path


def _format_bytes(num_bytes: int) -> str:
    if num_bytes >= 1024**3:
        return f"{num_bytes / (1024**3):.2f} GiB ({num_bytes:,} bytes)"
    if num_bytes >= 1024**2:
        return f"{num_bytes / (1024**2):.2f} MiB ({num_bytes:,} bytes)"
    if num_bytes >= 1024:
        return f"{num_bytes / 1024:.2f} KiB ({num_bytes:,} bytes)"
    return f"{num_bytes:,} bytes"


def run_snapshot_evidence_suite(
    *,
    source_path: Path,
    data_version: str,
    config: PipelineConfig,
    reference_date: date | None = None,
    output_json: Path | None = None,
    output_markdown: Path | None = None,
) -> SnapshotEvidenceReport:
    """執行成功、冪等重跑與品質失敗保護三種情境並產出完整證據報告。"""
    source_path = Path(source_path)
    resolved_ref_date = reference_date if reference_date is not None else config.reference_date
    bronze_cfg = config.bronze_config(data_version, reference_date=resolved_ref_date)

    # 1. 成功執行並發布目前合格版本
    m_success = run_snapshot_pipeline(
        source_path=source_path,
        data_version=data_version,
        config=config,
        reference_date=resolved_ref_date,
        force=False,
        auto_publish=True,
    )
    if m_success.status != "succeeded" or m_success.outcome != "published":
        raise RuntimeError(
            f"全量證據收集：成功情境預期 outcome='published'，實際為 '{m_success.outcome}'。"
        )
    current_v1 = get_current_release(config)
    if current_v1 is None or m_success.snapshot_id is None:
        raise RuntimeError("成功情境執行後未取得目前合格版本或 snapshot_id。")

    snapshot_v1 = get_snapshot(m_success.snapshot_id, bronze_cfg)
    if snapshot_v1 is None:
        raise RuntimeError(f"找不到已登錄的 Bronze 快照：{m_success.snapshot_id}")

    quality_report = get_latest_quality_report(m_success.snapshot_id, config.quality_config())
    if quality_report is None:
        raise RuntimeError(f"找不到品質閘門報告：{m_success.snapshot_id}")

    gold_hashes_v1 = _snapshot_gold_hashes(current_v1)
    snapshot_count_before = len(list_snapshots(bronze_cfg))
    release_count_before = len(list_releases(config))

    storage = _collect_storage(
        source_path=source_path,
        bronze_csv_path=snapshot_v1.bronze_path,
        release=current_v1,
        duckdb_path=config.duckdb_path,
    )
    valid_county_count = _count_valid_counties(config.duckdb_path, config.published_gold_schema)
    mart_counts = dict(current_v1.gold.mart_row_counts)
    township_demand_rows = mart_counts.get(TOWNSHIP_SERVICE_DEMAND_PROXY_MART, -1)
    township_risk_rows = mart_counts.get(TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART, -1)
    reconciliation = ReconciliationEvidence(
        source_row_count=snapshot_v1.source_row_count,
        unique_person_count=current_v1.silver.person_row_count,
        unique_household_count=current_v1.silver.household_row_count,
        valid_area_unit_count=current_v1.silver.area_unit_row_count,
        valid_county_count=valid_county_count,
        gold_mart_row_counts=mart_counts,
        source_equals_persons=(
            snapshot_v1.source_row_count == current_v1.silver.person_row_count
        ),
        gold_township_matches_area_units=(
            township_demand_rows == current_v1.silver.area_unit_row_count
            and township_risk_rows == current_v1.silver.area_unit_row_count
        ),
        snapshot_evidence_note=(
            "本對帳數字為此快照版本實測結果，僅作該版本證據留存，"
            "未硬編碼為所有未來版本之通用規則。"
        ),
    )

    rules_evidence = tuple(
        QualityRuleEvidence(
            rule_id=r.rule_id,
            severity=r.severity,
            entity=r.entity,
            affected_column=r.affected_column,
            checked_count=r.checked_count,
            failed_count=r.failed_count,
            failure_rate=round(r.failure_rate, 6),
            passed=r.passed,
            description=r.description,
        )
        for r in quality_report.rule_results
    )
    quality_evidence = QualityEvidence(
        run_id=quality_report.run_id,
        status=quality_report.status,
        total_rules=len(rules_evidence),
        error_rules_total=sum(1 for r in rules_evidence if r.severity == "ERROR"),
        error_rules_failed=sum(
            1 for r in rules_evidence if r.severity == "ERROR" and r.failed_count > 0
        ),
        quarantine_rules_total=sum(1 for r in rules_evidence if r.severity == "QUARANTINE"),
        quarantine_rules_triggered=sum(
            1 for r in rules_evidence if r.severity == "QUARANTINE" and r.failed_count > 0
        ),
        quarantine_record_count=quality_report.quarantine_record_count,
        warning_rules_total=sum(1 for r in rules_evidence if r.severity == "WARNING"),
        warning_rules_triggered=sum(
            1 for r in rules_evidence if r.severity == "WARNING" and r.failed_count > 0
        ),
        rules=rules_evidence,
    )
    lineage = _collect_lineage(release=current_v1, duckdb_path=config.duckdb_path)

    # 2. 相同來源冪等重跑
    m_idempotent = run_snapshot_pipeline(
        source_path=source_path,
        data_version=data_version,
        config=config,
        reference_date=resolved_ref_date,
        force=False,
        auto_publish=True,
    )
    if m_idempotent.status != "succeeded" or m_idempotent.outcome != "idempotent_reused":
        raise RuntimeError(
            f"全量證據收集：冪等重跑預期 outcome='idempotent_reused'，"
            f"實際為 '{m_idempotent.outcome}'。"
        )
    snapshot_count_after = len(list_snapshots(bronze_cfg))
    release_count_after = len(list_releases(config))
    current_after_idempotent = get_current_release(config)
    gold_hashes_after_idempotent = (
        _snapshot_gold_hashes(current_after_idempotent)
        if current_after_idempotent is not None
        else {}
    )
    idempotent_verification = IdempotentVerification(
        snapshot_count_before=snapshot_count_before,
        snapshot_count_after=snapshot_count_after,
        snapshot_count_unchanged=(snapshot_count_after == snapshot_count_before),
        release_count_before=release_count_before,
        release_count_after=release_count_after,
        release_count_unchanged=(release_count_after == release_count_before),
        published_release_id_before=current_v1.release_id,
        published_release_id_after=(
            None if current_after_idempotent is None else current_after_idempotent.release_id
        ),
        published_release_unchanged=(
            current_after_idempotent is not None
            and current_after_idempotent.release_id == current_v1.release_id
        ),
        gold_content_identical=(gold_hashes_after_idempotent == gold_hashes_v1),
        run_count_after=len(list_pipeline_runs(config)),
    )

    # 3. 品質失敗且舊版本未被覆蓋（以獨立合成 fixture 注入重複 person_sn，不抽樣官方資料）
    with tempfile.TemporaryDirectory(prefix="moi-evidence-error-") as tmp_dir:
        bad_csv = _write_synthetic_error_csv(
            Path(tmp_dir) / f"{SOURCE_FILENAME_PREFIX}_SYNTHETIC_ERROR_TEST.csv"
        )
        try:
            run_snapshot_pipeline(
                source_path=bad_csv,
                data_version=f"{data_version}_ERROR_VERIFY",
                config=config,
                reference_date=resolved_ref_date,
                force=False,
                auto_publish=True,
            )
        except PipelineExecutionError as exc:
            m_error = exc.manifest
        else:
            raise RuntimeError("品質失敗保護驗證未攔截重複 person_sn ERROR。")

    if m_error.status != "failed" or m_error.outcome != "quality_failed":
        raise RuntimeError(
            f"品質失敗保護驗證結果非預期：status={m_error.status}, outcome={m_error.outcome}"
        )

    failed_error_ids: tuple[str, ...] = ()
    error_rules_failed = 0
    if m_error.quality is not None and m_error.snapshot_id is not None:
        error_rules_failed = m_error.quality.error_rule_failures
        err_report = get_latest_quality_report(m_error.snapshot_id, config.quality_config())
        if err_report is not None:
            failed_error_ids = tuple(
                r.rule_id
                for r in err_report.rule_results
                if r.severity == "ERROR" and r.failed_count > 0
            )

    current_after_error = get_current_release(config)
    gold_hashes_after_error = (
        _snapshot_gold_hashes(current_after_error) if current_after_error is not None else {}
    )
    quality_failure_verification = QualityFailureVerification(
        injected_error_scenario=(
            "以獨立生成之合成 fixture 注入重複 person_sn（結構性 ERROR），"
            "完全不讀取或抽樣官方資料列"
        ),
        error_rules_failed=error_rules_failed,
        failed_error_rule_ids=failed_error_ids,
        protected_release_id=current_v1.release_id,
        published_release_after=(
            None if current_after_error is None else current_after_error.release_id
        ),
        published_release_preserved=(
            current_after_error is not None
            and current_after_error.release_id == current_v1.release_id
        ),
        gold_content_identical=(gold_hashes_after_error == gold_hashes_v1),
        run_count_after=len(list_pipeline_runs(config)),
    )

    report = SnapshotEvidenceReport(
        generated_at=datetime.now(UTC).isoformat(),
        data_version=data_version,
        reference_date=resolved_ref_date.isoformat(),
        source_attribution=SOURCE_ATTRIBUTION_TEXT,
        data_limitations=STATIC_DATA_LIMITATIONS,
        environment=_collect_environment(),
        reconciliation=reconciliation,
        storage=storage,
        quality=quality_evidence,
        lineage=lineage,
        success_run=RunEvidence.from_manifest(m_success),
        idempotent_run=RunEvidence.from_manifest(m_idempotent),
        idempotent_verification=idempotent_verification,
        quality_failure_run=RunEvidence.from_manifest(m_error),
        quality_failure_verification=quality_failure_verification,
    )

    if output_json is not None:
        output_json = Path(output_json)
        output_json.parent.mkdir(parents=True, exist_ok=True)
        output_json.write_text(
            json.dumps(report.to_dict(), ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )

    if output_markdown is not None:
        output_markdown = Path(output_markdown)
        output_markdown.parent.mkdir(parents=True, exist_ok=True)
        output_markdown.write_text(render_evidence_markdown(report), encoding="utf-8")

    return report


def render_evidence_markdown(report: SnapshotEvidenceReport) -> str:
    """將結構化快照執行證據渲染為可公開檢視的 Markdown 報告。"""
    env = report.environment
    rec = report.reconciliation
    st = report.storage
    q = report.quality
    lin = report.lineage
    suc = report.success_run
    idem = report.idempotent_run
    idem_v = report.idempotent_verification
    err = report.quality_failure_run
    err_v = report.quality_failure_verification

    lines: list[str] = [
        f"# 完整快照執行證據（資料版本：`{report.data_version}`）",
        "",
        f"> **資料來源與使用聲明**：{report.source_attribution}",
        "> 本文件僅包含彙整後的執行指標、對帳數字、品質規則摘要與血緣結構，",
        "> 不包含任何原始 CSV、來源 PDF、完整 Parquet、DuckDB 檔或個別來源資料列。",
        "",
        "## 使用限制",
        "",
    ]
    for item in report.data_limitations:
        lines.append(f"- {item}")

    ram_text = f"{env.ram_gb:.2f} GB" if env.ram_gb is not None else "未知"
    cores_text = str(env.cpu_logical_cores) if env.cpu_logical_cores is not None else "未知"
    lines.extend(
        [
            "",
            "## 1. 執行環境",
            "",
            "| 項目 | 實測規格 / 版本 |",
            "| --- | --- |",
            f"| 產生時間（UTC） | `{report.generated_at}` |",
            f"| 資料版本 / 基準日 | `{report.data_version}` / `{report.reference_date}` |",
            f"| 作業系統 | `{env.os_name} {env.os_release} ({env.machine})` |",
            f"| CPU / 邏輯核心 | `{env.cpu_model}` / `{cores_text}` |",
            f"| 記憶體 | `{ram_text}` |",
            f"| Python / 管線版本 | `{env.python_version}` / `{env.pipeline_version}` |",
            f"| DuckDB / PyArrow | `{env.duckdb_version}` / `{env.pyarrow_version}` |",
            f"| dbt-core / dbt-duckdb | `{env.dbt_core_version}` / `{env.dbt_duckdb_version}` |",
            f"| Prefect / Streamlit | `{env.prefect_version}` / `{env.streamlit_version}` |",
            "",
            "## 2. 三種執行證據總覽",
            "",
            "| 情境 | Run ID | 狀態 / 結果 | 總耗時（秒） | 發布版本狀態 |",
            "| --- | --- | --- | ---: | --- |",
            (
                f"| 1. 完整快照成功發布 | `{suc.run_id}` | `{suc.status}` / `{suc.outcome}` "
                f"| {suc.duration_seconds:.3f} | 發布 `{suc.published_release_id}` |"
            ),
            (
                f"| 2. 相同來源冪等重跑 | `{idem.run_id}` | `{idem.status}` / `{idem.outcome}` "
                f"| {idem.duration_seconds:.3f} | 維持 `{idem.published_release_id}`"
                f"（快照數 {idem_v.snapshot_count_before}→{idem_v.snapshot_count_after}、"
                f"版本數 {idem_v.release_count_before}→{idem_v.release_count_after}） |"
            ),
            (
                f"| 3. 品質失敗保護（獨立合成 ERROR） | `{err.run_id}` "
                f"| `{err.status}` / `{err.outcome}` "
                f"| {err.duration_seconds:.3f} "
                f"| 保護既有 `{err_v.protected_release_id}` 未被覆蓋 |"
            ),
            "",
            "### 2.1 成功執行各 Prefect 任務耗時",
            "",
            "| 步驟（Prefect Task） | 狀態 | 嘗試次數 | 耗時（秒） | 佔總耗時比例 |",
            "| --- | --- | ---: | ---: | ---: |",
        ]
    )
    total_dur = suc.duration_seconds if suc.duration_seconds > 0 else 1.0
    for step in suc.steps:
        pct = (step.duration_seconds / total_dur) * 100.0
        lines.append(
            f"| `{step.name}` | `{step.status}` | {step.attempts} "
            f"| {step.duration_seconds:.3f} | {pct:.1f}% |"
        )
    lines.append(
        f"| **總耗時** | `{suc.status}` | — | **{suc.duration_seconds:.3f}** | **100.0%** |"
    )

    lines.extend(
        [
            "",
            "### 2.2 冪等重跑驗證結果",
            "",
            f"- 來源檔名：`{idem.source_filename}`（SHA-256：`{idem.source_sha256}`）",
            f"- Bronze 快照數維持不變：`{idem_v.snapshot_count_unchanged}`"
            f"（`{idem_v.snapshot_count_before}` → `{idem_v.snapshot_count_after}`）",
            f"- Release 數維持不變：`{idem_v.release_count_unchanged}`"
            f"（`{idem_v.release_count_before}` → `{idem_v.release_count_after}`）",
            f"- 目前合格版本維持不變：`{idem_v.published_release_unchanged}`"
            f"（`{idem_v.published_release_id_after}`）",
            f"- 已發布 Gold Parquet 檔案雜湊完全一致：`{idem_v.gold_content_identical}`",
            f"- 仍留存可稽核執行紀錄（累計 run 數：`{idem_v.run_count_after}`）",
            "",
            "### 2.3 品質失敗與舊版本保護驗證結果",
            "",
            f"- 測試方式：{err_v.injected_error_scenario}",
            f"- 執行結果：`status={err.status}`、`outcome={err.outcome}`",
            (
                f"- 觸發之結構性 ERROR 規則：`{', '.join(err_v.failed_error_rule_ids)}`"
                f"（共 {err_v.error_rules_failed} 項）"
            ),
            (
                f"- 既有目前合格版本未被覆蓋：`{err_v.published_release_preserved}`"
                f"（保護版本 `{err_v.protected_release_id}`"
                f" → 執行後 `{err_v.published_release_after}`）"
            ),
            f"- 已發布 Gold Parquet 檔案雜湊完全未更動：`{err_v.gold_content_identical}`",
            f"- 失敗執行亦留存稽核紀錄（累計 run 數：`{err_v.run_count_after}`）",
            "",
            "## 3. 輸入與輸出大小與壓縮比",
            "",
            "| 層級 / 檔案 | 大小 | 備註 |",
            "| --- | ---: | --- |",
            (
                f"| 原始來源 CSV（`{suc.source_filename}`） "
                f"| {_format_bytes(st.source_csv_bytes)} | 單一官方快照（僅留本機） |"
            ),
            (
                f"| Bronze 不可變複本 | {_format_bytes(st.bronze_csv_bytes)} "
                "| 保留原始位元組，不做修改 |"
            ),
        ]
    )
    for fname, fsize in sorted(st.silver_file_bytes.items()):
        lines.append(f"| Silver：`{fname}` | {_format_bytes(fsize)} | Parquet 欄式儲存 |")
    lines.append(
        f"| **Silver Parquet 合計** | **{_format_bytes(st.silver_total_bytes)}** "
        f"| 約為來源 CSV 大小的 **{st.silver_to_source_ratio * 100:.2f}%** |"
    )
    for fname, fsize in sorted(st.quality_file_bytes.items()):
        lines.append(
            f"| Quality：`{fname}` | {_format_bytes(fsize)} | 品質規則與欄位級隔離紀錄 |"
        )
    lines.append(
        f"| **Quality Parquet 合計** | **{_format_bytes(st.quality_total_bytes)}** | — |"
    )
    for fname, fsize in sorted(st.gold_file_bytes.items()):
        lines.append(
            f"| Gold：`{fname}` | {_format_bytes(fsize)} | 鄉鎮市區／縣市／品質彙整 mart |"
        )
    lines.append(
        f"| **Gold Parquet 合計** | **{_format_bytes(st.gold_total_bytes)}** "
        f"| 約為來源 CSV 大小的 **{st.gold_to_source_ratio * 100:.4f}%** |"
    )
    lines.append(
        f"| 本機 DuckDB（含 metadata 與 published Gold） "
        f"| {_format_bytes(st.duckdb_bytes)} | 僅留本機 |"
    )

    lines.extend(
        [
            "",
            "## 4. 快照對帳結果",
            "",
            f"> {rec.snapshot_evidence_note}",
            "",
            "| 對帳項目 | 實測列數 / 數量 | 驗證狀態 |",
            "| --- | ---: | --- |",
            (
                f"| 來源 CSV 資料列數（Bronze） | {rec.source_row_count:,} "
                f"| 快照 SHA-256：`{suc.source_sha256}` |"
            ),
            (
                f"| 唯一模擬人口數（`simulated_persons`） | {rec.unique_person_count:,} "
                f"| 與來源列數一致：`{rec.source_equals_persons}` |"
            ),
            (
                f"| 唯一模擬家戶數（`simulated_households`） | {rec.unique_household_count:,} "
                "| 每戶唯一 `household_sn`，同戶屬性一致 |"
            ),
            (
                f"| 有效區域單元數（鄉鎮市區 `area_units`） | {rec.valid_area_unit_count:,} "
                "| 排除 NULL 與代碼 `99` |"
            ),
            f"| 有效縣市數（`coun_cd`） | {rec.valid_county_count:,} | 供縣市總覽彙整 |",
        ]
    )
    for mart_name, row_count in sorted(rec.gold_mart_row_counts.items()):
        lines.append(f"| Gold：`{mart_name}` | {row_count:,} | 已發布至 `gold_published` |")

    lines.extend(
        [
            "",
            "## 5. 自動品質規則與三級品質閘門結果",
            "",
            f"- 品質閘門總判定：**`{q.status.upper()}`**（品質評估 Run ID：`{q.run_id}`）",
            f"- 自動品質規則總數：**{q.total_rules}** 條",
            f"  - `ERROR`：{q.error_rules_total} 條（失敗 **{q.error_rules_failed}** 條）",
            (
                f"  - `QUARANTINE`：{q.quarantine_rules_total} 條"
                f"（觸發 **{q.quarantine_rules_triggered}** 條，"
                f"累計欄位級隔離紀錄 **{q.quarantine_record_count:,}** 筆）"
            ),
            f"  - `WARNING`：{q.warning_rules_total} 條（觸發 **{q.warning_rules_triggered}** 條）",
            "",
            (
                "| 嚴重度 | 規則代碼 | 檢核實體 | 受影響欄位 "
                "| 有效檢查數 | 觸發 / 失敗數 | 比率 | 狀態 |"
            ),
            "| --- | --- | --- | --- | ---: | ---: | ---: | --- |",
        ]
    )
    for r in q.rules:
        status_label = "通過" if r.passed else ("阻擋" if r.severity == "ERROR" else "已記錄")
        lines.append(
            f"| `{r.severity}` | `{r.rule_id}` | `{r.entity}` | `{r.affected_column}` "
            f"| {r.checked_count:,} | {r.failed_count:,} "
            f"| {r.failure_rate * 100:.4f}% | {status_label} |"
        )

    audit_badge = "PASS" if lin.is_clean else "FAIL"
    lines.extend(
        [
            "",
            "## 6. dbt Lineage 與商業治理稽核",
            "",
            f"- 商業資料市集敏感欄位排除稽核（ADR-0005）：**`{audit_badge}`**",
            f"- dbt 自動化資料測試數（`dbt build`）：**{lin.dbt_test_count}** 項",
            f"- 商業 Gold mart：{', '.join(f'`{m}`' for m in lin.commercial_marts)}",
            f"- 稽核覆蓋之上游血緣節點數：{len(lin.inspected_nodes)} 個",
            "",
            "```mermaid",
            "flowchart LR",
        ]
    )
    for parent, child in lin.edges:
        p_id = parent.replace(".", "_")
        c_id = child.replace(".", "_")
        lines.append(f'    {p_id}["{parent}"] --> {c_id}["{child}"]')
    lines.extend(["```", ""])

    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="MOI 快照全量執行證據收集與報表產生工具")
    subparsers = parser.add_subparsers(dest="command", required=True)

    collect_cmd = subparsers.add_parser(
        "collect",
        help="執行成功、冪等重跑與品質失敗保護三種情境，並輸出 JSON 與 Markdown 證據。",
    )
    collect_cmd.add_argument("--source", type=Path, required=True, help="來源 CSV 檔案路徑")
    collect_cmd.add_argument("--data-version", type=str, required=True, help="資料版本識別字串")
    collect_cmd.add_argument("--config", type=Path, required=True, help="管線設定 YAML 路徑")
    collect_cmd.add_argument(
        "--reference-date",
        type=str,
        default=None,
        help="選填資料基準日（YYYY-MM-DD，預設沿用設定檔）",
    )
    collect_cmd.add_argument("--out-json", type=Path, default=None, help="JSON 證據輸出路徑")
    collect_cmd.add_argument("--out-md", type=Path, default=None, help="Markdown 證據輸出路徑")

    args = parser.parse_args(argv)
    if args.command == "collect":
        cfg = PipelineConfig.from_yaml(args.config)
        ref_date = None if args.reference_date is None else date.fromisoformat(args.reference_date)
        report = run_snapshot_evidence_suite(
            source_path=args.source,
            data_version=args.data_version,
            config=cfg,
            reference_date=ref_date,
            output_json=args.out_json,
            output_markdown=args.out_md,
        )
        print(
            f"[EVIDENCE COLLECTED] data_version={report.data_version} "
            f"source_rows={report.reconciliation.source_row_count:,} "
            f"persons={report.reconciliation.unique_person_count:,} "
            f"households={report.reconciliation.unique_household_count:,} "
            f"duration={report.success_run.duration_seconds:.2f}s "
            f"published={report.success_run.published_release_id}"
        )
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
