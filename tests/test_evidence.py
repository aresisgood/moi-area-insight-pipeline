"""Snapshot 執行證據收集與公開報表模組測試（外部行為 seam）。"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest
from prefect.testing.utilities import prefect_test_harness

from moi_pipeline.evidence import (
    SnapshotEvidenceReport,
    render_evidence_markdown,
    run_snapshot_evidence_suite,
)
from moi_pipeline.evidence import main as evidence_main
from moi_pipeline.fixtures import REFERENCE_DATE, write_fixture_csv
from moi_pipeline.pipeline import (
    PipelineConfig,
    get_current_release,
    list_pipeline_runs,
    list_releases,
    read_published_gold_mart,
)
from moi_pipeline.source_schema import SOURCE_FILENAME_PREFIX


@pytest.fixture(scope="module", autouse=True)
def _prefect_harness():
    with prefect_test_harness():
        yield


def _make_config(tmp_path: Path) -> PipelineConfig:
    return PipelineConfig(
        bronze_dir=tmp_path / "bronze",
        silver_dir=tmp_path / "silver",
        quality_dir=tmp_path / "quality",
        gold_dir=tmp_path / "gold",
        duckdb_path=tmp_path / "warehouse.duckdb",
        reference_date=date.fromisoformat(REFERENCE_DATE),
        task_retries=1,
        task_retry_delay_seconds=0.0,
    )


def test_evidence_suite_captures_success_idempotent_and_quality_failure_protection(
    tmp_path: Path,
):
    source_csv = tmp_path / f"{SOURCE_FILENAME_PREFIX}_TEST.csv"
    write_fixture_csv(source_csv, n_households=12, seed=7)
    cfg = _make_config(tmp_path)

    report = run_snapshot_evidence_suite(
        source_path=source_csv,
        data_version="2023H1_TEST",
        config=cfg,
    )

    assert isinstance(report, SnapshotEvidenceReport)

    # 1. 成功執行證據：記錄總耗時、各任務耗時、輸入/輸出大小、環境與對帳數字
    assert report.success_run.status == "succeeded"
    assert report.success_run.outcome == "published"
    assert report.success_run.duration_seconds >= 0.0
    step_names = [s.name for s in report.success_run.steps]
    assert step_names == [
        "bronze_ingest",
        "silver_build",
        "quality_gate",
        "gold_build",
        "commercial_lineage_audit",
        "register_candidate",
        "promote_release",
    ]
    assert all(
        s.status == "completed" and s.duration_seconds >= 0.0 for s in report.success_run.steps
    )

    # 對帳數字依實際輸入動態量測，絕不硬編碼為固定數字
    reconcile = report.reconciliation
    assert reconcile.source_row_count == reconcile.unique_person_count
    assert reconcile.source_row_count > 0
    assert reconcile.unique_household_count > 0
    assert reconcile.unique_household_count <= reconcile.unique_person_count
    assert reconcile.valid_area_unit_count > 0
    assert reconcile.gold_mart_row_counts["mart_township_service_demand_proxy"] == (
        reconcile.valid_area_unit_count
    )
    assert reconcile.gold_mart_row_counts["mart_township_operational_risk_exposure"] == (
        reconcile.valid_area_unit_count
    )

    # 檔案大小與壓縮比
    storage = report.storage
    assert storage.source_csv_bytes == source_csv.stat().st_size
    assert storage.bronze_csv_bytes == storage.source_csv_bytes
    assert storage.silver_total_bytes > 0
    assert storage.quality_total_bytes > 0
    assert storage.gold_total_bytes > 0
    assert storage.duckdb_bytes > 0
    assert storage.silver_to_source_ratio > 0.0

    # 自動品質規則與嚴重度統計
    quality = report.quality
    assert quality.status == "passed"
    assert quality.total_rules == len(quality.rules)
    assert quality.total_rules > 0
    assert quality.error_rules_failed == 0
    assert quality.error_rules_total > 0
    assert quality.quarantine_rules_total > 0
    assert quality.warning_rules_total > 0
    assert quality.quarantine_record_count == sum(
        r.failed_count for r in quality.rules if r.severity == "QUARANTINE"
    )

    # dbt lineage 與商業治理稽核
    assert report.lineage.is_clean is True
    assert len(report.lineage.commercial_marts) >= 4
    assert len(report.lineage.inspected_nodes) >= len(report.lineage.commercial_marts)

    # 執行環境有實際資訊
    assert report.environment.python_version
    assert report.environment.duckdb_version
    assert report.environment.prefect_version
    assert report.environment.dbt_core_version

    # 2. 冪等重跑證據
    assert report.idempotent_run.status == "succeeded"
    assert report.idempotent_run.outcome == "idempotent_reused"
    assert report.idempotent_verification.snapshot_count_unchanged is True
    assert report.idempotent_verification.release_count_unchanged is True
    assert report.idempotent_verification.published_release_unchanged is True
    assert report.idempotent_verification.gold_content_identical is True

    # 3. 品質失敗保護證據
    assert report.quality_failure_run.status == "failed"
    assert report.quality_failure_run.outcome == "quality_failed"
    assert report.quality_failure_verification.error_rules_failed > 0
    assert report.quality_failure_verification.published_release_preserved is True
    assert report.quality_failure_verification.gold_content_identical is True
    assert report.quality_failure_verification.protected_release_id == (
        report.success_run.published_release_id
    )

    # 驗證實際倉儲狀態：目前合格版本仍是第一次成功發布的版本，且共留存 3 筆 run 紀錄
    current = get_current_release(cfg)
    assert current is not None
    assert current.release_id == report.success_run.published_release_id
    assert len(list_releases(cfg)) == 1
    assert len(list_pipeline_runs(cfg)) == 3
    assert len(read_published_gold_mart("mart_township_service_demand_proxy", cfg)) == (
        reconcile.valid_area_unit_count
    )


def test_evidence_outputs_enforce_attribution_and_exclude_paths_and_row_level_data(
    tmp_path: Path,
):
    source_csv = tmp_path / f"{SOURCE_FILENAME_PREFIX}_PUBLIC_SAFE.csv"
    write_fixture_csv(source_csv, n_households=8, seed=19)
    cfg = _make_config(tmp_path)
    out_json = tmp_path / "out" / "evidence.json"
    out_md = tmp_path / "out" / "evidence.md"

    report = run_snapshot_evidence_suite(
        source_path=source_csv,
        data_version="2023H1_SAFE",
        config=cfg,
        output_json=out_json,
        output_markdown=out_md,
    )

    assert out_json.is_file()
    assert out_md.is_file()

    json_text = out_json.read_text(encoding="utf-8")
    md_text = out_md.read_text(encoding="utf-8")
    assert md_text == render_evidence_markdown(report)

    # 強制標示來源、已加工與模擬資料限制
    for text in (json_text, md_text):
        assert "社會經濟資料服務平台" in text
        assert "已加工" in text
        assert "不代表真實" in text
        # 不得洩漏本機絕對路徑或個別隔離值欄位
        assert str(tmp_path) not in text
        assert tmp_path.as_posix() not in text
        assert '"raw_value"' not in text
        assert '"entity_key"' not in text

    # Markdown 具備面試官可檢視之關鍵章節
    for heading in (
        "## 1. 執行環境",
        "## 2. 三種執行證據總覽",
        "## 3. 輸入與輸出大小與壓縮比",
        "## 4. 快照對帳結果",
        "## 5. 自動品質規則與三級品質閘門結果",
        "## 6. dbt Lineage 與商業治理稽核",
        "```mermaid",
    ):
        assert heading in md_text

    parsed = json.loads(json_text)
    assert parsed["reconciliation"]["source_row_count"] == report.reconciliation.source_row_count
    assert "不硬編碼" in parsed["reconciliation"]["snapshot_evidence_note"] or (
        "未硬編碼" in parsed["reconciliation"]["snapshot_evidence_note"]
    )


def test_evidence_cli_collect_runs_from_yaml_config(tmp_path: Path):
    source_csv = tmp_path / f"{SOURCE_FILENAME_PREFIX}_CLI.csv"
    write_fixture_csv(source_csv, n_households=6, seed=31)
    cfg_yaml = tmp_path / "config.yaml"
    cfg_yaml.write_text(
        "\n".join(
            [
                f"bronze_dir: {(tmp_path / 'bronze').as_posix()}",
                f"silver_dir: {(tmp_path / 'silver').as_posix()}",
                f"quality_dir: {(tmp_path / 'quality').as_posix()}",
                f"gold_dir: {(tmp_path / 'gold').as_posix()}",
                f"duckdb_path: {(tmp_path / 'warehouse.duckdb').as_posix()}",
                f'reference_date: "{REFERENCE_DATE}"',
                "include_village: false",
                "task_retries: 0",
                "task_retry_delay_seconds: 0.0",
            ]
        ),
        encoding="utf-8",
    )
    out_json = tmp_path / "cli_evidence.json"
    out_md = tmp_path / "cli_evidence.md"

    exit_code = evidence_main(
        [
            "collect",
            "--source",
            str(source_csv),
            "--data-version",
            "2023H1_CLI",
            "--config",
            str(cfg_yaml),
            "--out-json",
            str(out_json),
            "--out-md",
            str(out_md),
        ]
    )

    assert exit_code == 0
    assert out_json.is_file()
    assert out_md.is_file()
    payload = json.loads(out_json.read_text(encoding="utf-8"))
    assert payload["success_run"]["outcome"] == "published"
    assert payload["idempotent_run"]["outcome"] == "idempotent_reused"
    assert payload["quality_failure_run"]["outcome"] == "quality_failed"
    assert payload["quality_failure_verification"]["published_release_preserved"] is True

