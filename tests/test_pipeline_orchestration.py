import asyncio
import csv
import json
import os
from datetime import date
from pathlib import Path
from uuid import UUID

import duckdb
import pytest
from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import FlowRunFilter, FlowRunFilterId
from prefect.testing.utilities import prefect_test_harness

from moi_pipeline.bronze import list_snapshots
from moi_pipeline.gold import (
    COUNTY_HOUSEHOLD_PROFILE_MART,
    DATA_QUALITY_SUMMARY_MART,
    TOWNSHIP_HOUSEHOLD_PROFILE_MART,
    TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
    TOWNSHIP_SERVICE_DEMAND_PROXY_MART,
    list_gold_builds,
)
from moi_pipeline.pipeline import (
    PipelineConfig,
    PipelineExecutionError,
    get_current_release,
    get_pipeline_run,
    list_pipeline_runs,
    list_releases,
    promote_release,
    read_published_gold_mart,
    read_run_manifest,
    run_snapshot_pipeline,
    verify_ci_e2e,
)
from moi_pipeline.pipeline import main as pipeline_main
from moi_pipeline.source_schema import SOURCE_COLUMN_NAMES


@pytest.fixture(scope="module", autouse=True)
def _prefect_harness():
    with prefect_test_harness():
        yield


def _make_pipeline_config(
    tmp_path: Path,
    *,
    reference_date: date = date(2023, 6, 30),
    task_retries: int = 0,
    task_retry_delay_seconds: float = 0.0,
) -> PipelineConfig:
    return PipelineConfig(
        bronze_dir=tmp_path / "bronze",
        silver_dir=tmp_path / "silver",
        quality_dir=tmp_path / "quality",
        gold_dir=tmp_path / "gold",
        duckdb_path=tmp_path / "warehouse.duckdb",
        reference_date=reference_date,
        task_retries=task_retries,
        task_retry_delay_seconds=task_retry_delay_seconds,
    )


def _write_rows_csv(path: Path, rows: list[dict[str, str]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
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


def test_full_snapshot_pipeline_publishes_release_and_persists_observable_manifest(
    tmp_path: Path,
):
    source_csv = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv",
        [
            _clean_row(1, 100, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1"),
            _clean_row(2, 100, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1"),
            _clean_row(3, 200, coun_cd="09007", addr_city_cd="09007010", household_type_cd="5"),
        ],
    )
    cfg = _make_pipeline_config(tmp_path)

    manifest = run_snapshot_pipeline(
        source_path=source_csv,
        data_version="2023H1",
        config=cfg,
    )

    assert manifest.status == "succeeded"
    assert manifest.outcome == "published"
    assert manifest.prefect_flow_run_id is not None
    assert manifest.data_version == "2023H1"
    assert manifest.reference_date == date(2023, 6, 30)
    assert manifest.snapshot_id is not None
    assert manifest.release_id is not None
    assert manifest.published_release_id == manifest.release_id
    assert manifest.duration_seconds >= 0.0
    assert manifest.error_message is None

    # 外部可觀察品質狀態與 Silver / Gold 對應關係
    assert manifest.quality is not None
    assert manifest.quality.status == "passed"
    assert manifest.quality.error_rule_failures == 0
    assert manifest.silver is not None
    assert manifest.silver.person_row_count == 3
    assert manifest.silver.household_row_count == 2
    assert manifest.silver.area_unit_row_count == 2
    assert manifest.gold is not None
    expected_marts = {
        TOWNSHIP_HOUSEHOLD_PROFILE_MART,
        COUNTY_HOUSEHOLD_PROFILE_MART,
        TOWNSHIP_SERVICE_DEMAND_PROXY_MART,
        TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
        DATA_QUALITY_SUMMARY_MART,
    }
    assert set(manifest.gold.mart_paths.keys()) == expected_marts
    assert manifest.gold.manifest_path.is_file()

    # 步驟狀態、耗時與嘗試次數可從 run manifest 觀察
    assert len(manifest.steps) > 0
    assert all(s.status == "completed" for s in manifest.steps)
    assert all(s.duration_seconds >= 0.0 for s in manifest.steps)
    assert all(s.attempts >= 1 for s in manifest.steps)

    # Run manifest 同時持久化於 JSON 與 DuckDB，可由外部介面讀回
    assert manifest.manifest_path.is_file()
    assert read_run_manifest(manifest.manifest_path) == manifest
    assert get_pipeline_run(manifest.run_id, cfg) == manifest
    assert list_pipeline_runs(cfg) == [manifest]

    # 目前合格版本與已發布 Gold 查詢介面一致，且 current_release.json 存在
    current = get_current_release(cfg)
    assert current is not None
    assert current.release_id == manifest.release_id
    assert current.snapshot_id == manifest.snapshot_id
    assert current.status == "published"
    assert current.published_at is not None
    assert list_releases(cfg) == [current]

    current_json_path = cfg.gold_dir / "published" / "current_release.json"
    assert current_json_path.is_file()
    raw_current = json.loads(current_json_path.read_text(encoding="utf-8"))
    assert raw_current["release_id"] == current.release_id
    assert raw_current["snapshot_id"] == current.snapshot_id

    township_table = read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg)
    assert township_table.num_rows == 14  # 2 個鄉鎮市區 × 7 種家戶型態
    assert {r["addr_city_cd"] for r in township_table.to_pylist()} == {"09007010", "63000010"}

    # DuckDB 已發布 schema 同步具備唯讀可查的 Gold mart 表
    with duckdb.connect(str(cfg.duckdb_path), read_only=True) as con:
        pub_relation = f'"{cfg.published_gold_schema}"."{TOWNSHIP_HOUSEHOLD_PROFILE_MART}"'
        count = con.execute(f"SELECT COUNT(*) FROM {pub_relation}").fetchone()
        assert count is not None and int(count[0]) == 14


def test_candidate_release_stays_unpublished_until_explicitly_promoted(tmp_path: Path):
    cfg = _make_pipeline_config(tmp_path)
    csv_v1 = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv",
        [_clean_row(1, 100, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1")],
    )
    csv_v2 = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2024H1.csv",
        [
            _clean_row(10, 200, coun_cd="65000", addr_city_cd="65000010", household_type_cd="2"),
            _clean_row(11, 201, coun_cd="09007", addr_city_cd="09007010", household_type_cd="5"),
        ],
    )

    m1 = run_snapshot_pipeline(csv_v1, "2023H1", cfg, auto_publish=True)
    assert m1.outcome == "published"
    assert m1.release_id is not None

    # v2 僅建立候選版本，不切換目前合格版本
    m2 = run_snapshot_pipeline(
        csv_v2, "2024H1", cfg, reference_date=date(2024, 6, 30), auto_publish=False
    )
    assert m2.status == "succeeded"
    assert m2.outcome == "candidate_ready"
    assert m2.release_id is not None
    assert m2.release_id != m1.release_id
    assert m2.published_release_id == m1.release_id

    current_before = get_current_release(cfg)
    assert current_before is not None
    assert current_before.release_id == m1.release_id
    assert {
        r["addr_city_cd"]
        for r in read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg).to_pylist()
    } == {"63000010"}

    # 明確切換候選版本為目前合格版本，舊版本轉為 superseded
    promoted = promote_release(m2.release_id, cfg)
    assert promoted.release_id == m2.release_id
    assert promoted.status == "published"
    assert promoted.supersedes_release_id == m1.release_id

    current_after = get_current_release(cfg)
    assert current_after == promoted
    assert {
        r["addr_city_cd"]
        for r in read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg).to_pylist()
    } == {"09007010", "65000010"}

    releases_by_id = {r.release_id: r for r in list_releases(cfg)}
    assert releases_by_id[m1.release_id].status == "superseded"
    assert releases_by_id[m2.release_id].status == "published"


def test_idempotent_rerun_reuses_snapshot_and_release_while_recording_audit_run(
    tmp_path: Path,
):
    cfg = _make_pipeline_config(tmp_path)
    source_csv = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv",
        [
            _clean_row(1, 100, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1"),
            _clean_row(2, 100, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1"),
            _clean_row(3, 200, coun_cd="09007", addr_city_cd="09007010", household_type_cd="5"),
        ],
    )

    m1 = run_snapshot_pipeline(source_csv, "2023H1", cfg)
    mart_after_first = read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg)

    m2 = run_snapshot_pipeline(source_csv, "2023H1", cfg)
    mart_after_second = read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg)

    assert m2.status == "succeeded"
    assert m2.outcome == "idempotent_reused"
    assert m2.run_id != m1.run_id
    assert m2.snapshot_id == m1.snapshot_id
    assert m2.bronze_outcome == "duplicate_skipped"
    assert m2.silver_outcome == "already_built"
    assert m2.release_id == m1.release_id
    assert m2.published_release_id == m1.release_id
    assert m2.quality is not None and m2.quality.status == "passed"
    assert m2.silver is not None and m2.silver.person_row_count == 3
    assert m2.gold is not None

    # 外部結果只有一個 snapshot 與一個 release，且兩次執行皆留下獨立 run manifest
    assert len(list_snapshots(cfg.bronze_config("2023H1"))) == 1
    assert len(list_releases(cfg)) == 1
    assert [r.run_id for r in list_pipeline_runs(cfg)] == [m1.run_id, m2.run_id]
    assert mart_after_second.equals(mart_after_first)


def test_force_rebuild_and_same_version_revision_preserve_history(tmp_path: Path):
    cfg = _make_pipeline_config(tmp_path)
    source_v1 = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv",
        [
            _clean_row(1, 100, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1"),
            _clean_row(2, 200, coun_cd="63000", addr_city_cd="63000010", household_type_cd="2"),
        ],
    )

    m1 = run_snapshot_pipeline(source_v1, "2023H1", cfg)
    mart_v1 = read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg)

    # force=True 強制重建相同快照：不新增 Bronze snapshot，但重建 Silver / Quality / Gold 且結果一致
    m_forced = run_snapshot_pipeline(source_v1, "2023H1", cfg, force=True)
    assert m_forced.status == "succeeded"
    assert m_forced.outcome == "published"
    assert m_forced.snapshot_id == m1.snapshot_id
    assert m_forced.bronze_outcome == "duplicate_skipped"
    assert m_forced.silver_outcome == "built"
    assert len(list_snapshots(cfg.bronze_config("2023H1"))) == 1
    assert read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg).equals(mart_v1)

    # 同資料版本修正版（不同 SHA-256）：建立新快照並記錄取代關係，不覆寫舊來源
    source_rev = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1_rev2.csv",
        [
            _clean_row(1, 100, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1"),
            _clean_row(2, 200, coun_cd="63000", addr_city_cd="63000010", household_type_cd="2"),
            _clean_row(3, 300, coun_cd="09007", addr_city_cd="09007010", household_type_cd="5"),
        ],
    )
    m_rev = run_snapshot_pipeline(source_rev, "2023H1", cfg)
    assert m_rev.status == "succeeded"
    assert m_rev.outcome == "published"
    assert m_rev.bronze_outcome == "revision_registered"
    assert m_rev.snapshot_id != m1.snapshot_id

    snapshots = list_snapshots(cfg.bronze_config("2023H1"))
    assert len(snapshots) == 2
    assert snapshots[1].supersedes_snapshot_id == snapshots[0].snapshot_id
    assert snapshots[0].bronze_path.is_file()
    assert snapshots[1].bronze_path.is_file()

    current = get_current_release(cfg)
    assert current is not None
    assert current.release_id == m_rev.release_id
    assert current.supersedes_release_id == m_forced.release_id
    assert {
        r["addr_city_cd"]
        for r in read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg).to_pylist()
    } == {"09007010", "63000010"}


def test_error_source_fails_without_publishing_gold_and_reports_prefect_failure(
    tmp_path: Path,
):
    cfg = _make_pipeline_config(tmp_path, task_retries=2, task_retry_delay_seconds=0.0)
    bad_csv = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_bad_dup.csv",
        [
            _clean_row(1, 100, gender_cd="1"),
            _clean_row(1, 100, gender_cd="2"),  # 重複 person_sn -> ERROR
        ],
    )

    state = run_snapshot_pipeline(bad_csv, "2023H1", cfg, return_state=True)
    assert state.is_failed() is True

    with pytest.raises(PipelineExecutionError) as exc_info:
        state.result(raise_on_failure=True)

    manifest = exc_info.value.manifest
    assert manifest.status == "failed"
    assert manifest.outcome == "quality_failed"
    assert manifest.quality is not None
    assert manifest.quality.status == "failed"
    assert manifest.quality.error_rule_failures >= 1
    assert manifest.gold is None
    assert manifest.release_id is None
    assert manifest.published_release_id is None
    assert manifest.error_message
    assert manifest.manifest_path.is_file()
    assert read_run_manifest(manifest.manifest_path) == manifest

    # 確定性 ERROR 不浪費重試，且存在失敗步驟紀錄
    assert any(s.status == "failed" and s.error_message for s in manifest.steps)
    assert all(s.attempts == 1 for s in manifest.steps)

    # 驗證 Prefect 後端確實記錄每個步驟的狀態、耗時與失敗步驟的錯誤狀態
    async def _fetch_task_runs(flow_run_id: str):
        async with get_client() as client:
            return await client.read_task_runs(
                flow_run_filter=FlowRunFilter(id=FlowRunFilterId(any_=[UUID(flow_run_id)]))
            )

    assert manifest.prefect_flow_run_id is not None
    prefect_tasks = asyncio.run(_fetch_task_runs(manifest.prefect_flow_run_id))
    assert len(prefect_tasks) > 0
    assert any(tr.state is not None and tr.state.is_failed() for tr in prefect_tasks)
    assert all(tr.total_run_time is not None for tr in prefect_tasks)

    # 未發布任何 Gold 或目前合格版本
    assert get_current_release(cfg) is None
    assert list_releases(cfg) == []
    assert list_gold_builds(cfg.gold_config()) == []
    with pytest.raises(LookupError):
        read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg)


def test_published_release_is_protected_when_subsequent_error_sources_fail(tmp_path: Path):
    cfg = _make_pipeline_config(tmp_path)
    good_csv = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv",
        [
            _clean_row(1, 100, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1"),
            _clean_row(2, 200, coun_cd="09007", addr_city_cd="09007010", household_type_cd="5"),
        ],
    )
    run_snapshot_pipeline(good_csv, "2023H1", cfg)
    v1_release = get_current_release(cfg)
    assert v1_release is not None
    v1_mart = read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg)

    # 1. 送入同戶建物屬性衝突（品質 ERROR）的新來源
    conflict_csv = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2024H1_conflict.csv",
        [
            _clean_row(10, 900, coun_cd="65000", addr_city_cd="65000010", b_age="10"),
            _clean_row(11, 900, coun_cd="65000", addr_city_cd="65000010", b_age="25"),
        ],
    )
    with pytest.raises(PipelineExecutionError) as err_quality:
        run_snapshot_pipeline(conflict_csv, "2024H1", cfg, reference_date=date(2024, 6, 30))

    assert err_quality.value.manifest.status == "failed"
    assert err_quality.value.manifest.outcome == "quality_failed"
    assert err_quality.value.manifest.published_release_id == v1_release.release_id

    # 2. 送入違反來源契約（缺欄）的新來源
    broken_contract_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2024H1_broken.csv"
    broken_contract_csv.write_text("person_sn,household_sn\n1,100\n", encoding="utf-8")
    with pytest.raises(PipelineExecutionError) as err_contract:
        run_snapshot_pipeline(broken_contract_csv, "2024H1", cfg, reference_date=date(2024, 6, 30))

    assert err_contract.value.manifest.status == "failed"
    assert err_contract.value.manifest.outcome == "contract_failed"
    assert err_contract.value.manifest.published_release_id == v1_release.release_id

    # 3. 再次重送相同 ERROR 來源仍必須失敗（不得誤判為冪等成功）
    with pytest.raises(PipelineExecutionError):
        run_snapshot_pipeline(conflict_csv, "2024H1", cfg, reference_date=date(2024, 6, 30))

    # 目前合格版本與已發布 Gold 內容完全維持 v1 不變
    assert get_current_release(cfg) == v1_release
    assert list_releases(cfg) == [v1_release]
    assert read_published_gold_mart(TOWNSHIP_HOUSEHOLD_PROFILE_MART, cfg).equals(v1_mart)
    with duckdb.connect(str(cfg.duckdb_path), read_only=True) as con:
        pub_rel = f'"{cfg.published_gold_schema}"."{TOWNSHIP_HOUSEHOLD_PROFILE_MART}"'
        rows = con.execute(f"SELECT DISTINCT addr_city_cd FROM {pub_rel}").fetchall()
        townships = {str(r[0]) for r in rows}
        assert townships == {"09007010", "63000010"}


def test_transient_filesystem_error_is_retried_and_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    cfg = _make_pipeline_config(tmp_path, task_retries=2, task_retry_delay_seconds=0.0)
    source_csv = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_retry.csv",
        [_clean_row(1, 100, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1")],
    )

    real_replace = os.replace
    injected = {"failed_once": False}

    def flaky_replace(src, dst):
        if not injected["failed_once"] and "snapshots" in str(dst):
            injected["failed_once"] = True
            raise PermissionError("simulated transient file lock")
        return real_replace(src, dst)

    monkeypatch.setattr(os, "replace", flaky_replace)

    manifest = run_snapshot_pipeline(source_csv, "2023H1", cfg)
    assert manifest.status == "succeeded"
    assert manifest.outcome == "published"
    assert injected["failed_once"] is True
    assert any(s.attempts >= 2 for s in manifest.steps)
    assert get_current_release(cfg) is not None


def test_pipeline_config_loads_from_example_yaml():
    example_yaml = Path(__file__).resolve().parents[1] / "config" / "config.example.yaml"
    cfg = PipelineConfig.from_yaml(example_yaml)
    assert cfg.bronze_dir == Path("data/bronze")
    assert cfg.silver_dir == Path("data/silver")
    assert cfg.quality_dir == Path("data/quality")
    assert cfg.gold_dir == Path("data/gold")
    assert cfg.duckdb_path == Path("data/warehouse.duckdb")
    assert cfg.reference_date == date(2023, 6, 30)
    assert cfg.include_village is False
    assert cfg.task_retries >= 1


def test_cli_single_entry_runs_promotes_and_fails_nonzero_on_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    config_yaml = tmp_path / "config.yaml"
    config_yaml.write_text(
        "\n".join(
            [
                f"bronze_dir: {(tmp_path / 'bronze').as_posix()}",
                f"silver_dir: {(tmp_path / 'silver').as_posix()}",
                f"quality_dir: {(tmp_path / 'quality').as_posix()}",
                f"gold_dir: {(tmp_path / 'gold').as_posix()}",
                f"duckdb_path: {(tmp_path / 'warehouse.duckdb').as_posix()}",
                'data_version: "2023H1"',
                'reference_date: "2023-06-30"',
                "include_village: false",
                "task_retries: 0",
                "task_retry_delay_seconds: 0.0",
            ]
        ),
        encoding="utf-8",
    )
    good_csv = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_cli.csv",
        [_clean_row(1, 100, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1")],
    )

    rc = pipeline_main(
        [
            "run",
            "--source",
            str(good_csv),
            "--data-version",
            "2023H1",
            "--config",
            str(config_yaml),
            "--no-publish",
            "--json",
        ]
    )
    assert rc == 0
    out_candidate = json.loads(capsys.readouterr().out)
    assert out_candidate["status"] == "succeeded"
    assert out_candidate["outcome"] == "candidate_ready"
    release_id = out_candidate["release_id"]
    assert release_id is not None

    rc_promote = pipeline_main(
        [
            "promote",
            "--release-id",
            release_id,
            "--config",
            str(config_yaml),
            "--json",
        ]
    )
    assert rc_promote == 0
    out_promoted = json.loads(capsys.readouterr().out)
    assert out_promoted["release_id"] == release_id
    assert out_promoted["status"] == "published"

    bad_csv = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_cli_bad.csv",
        [
            _clean_row(1, 100, gender_cd="1"),
            _clean_row(1, 100, gender_cd="2"),
        ],
    )
    rc_bad = pipeline_main(
        [
            "run",
            "--source",
            str(bad_csv),
            "--data-version",
            "2024H1",
            "--config",
            str(config_yaml),
            "--reference-date",
            "2024-06-30",
            "--json",
        ]
    )
    assert rc_bad != 0
    out_bad = json.loads(capsys.readouterr().out)
    assert out_bad["status"] == "failed"
    assert out_bad["outcome"] == "quality_failed"
    assert out_bad["published_release_id"] == release_id


def test_verify_ci_e2e_covers_success_idempotent_rerun_and_error_protection(
    tmp_path: Path,
):
    summary = verify_ci_e2e(work_dir=tmp_path / "ci_e2e", n_households=8, seed=11)
    assert summary["success_run"]["outcome"] == "published"
    assert summary["idempotent_run"]["outcome"] == "idempotent_reused"
    assert summary["error_run"]["outcome"] == "quality_failed"
    assert summary["protected_release_id"] == summary["success_run"]["release_id"]
    assert summary["error_run"]["published_release_id"] == summary["protected_release_id"]



