"""Streamlit 唯讀展示層與 Gold 唯讀查詢邊界測試。"""

from __future__ import annotations

import ast
import csv
import hashlib
import io
import re
import shutil
from datetime import date
from pathlib import Path

import pandas as pd
import pytest
from prefect.testing.utilities import prefect_test_harness
from streamlit.testing.v1 import AppTest

from moi_pipeline.dashboard.logic import (
    RATIO_SPECS_BY_MART,
    SORTABLE_METRICS_BY_MART,
    SOURCE_ATTRIBUTION_TEXT,
    apply_area_filter,
    available_county_codes,
    available_township_codes,
    build_known_limitations,
    export_aggregated_csv,
    format_ratio_with_denominator,
    sort_by_single_metric,
)
from moi_pipeline.dashboard.store import (
    ALLOWED_GOLD_MARTS,
    TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
    DashboardConfig,
    DashboardDataIntegrityError,
    PublishedDashboardData,
    is_composite_score_column,
    load_published_dashboard_data,
)
from moi_pipeline.pipeline import (
    PipelineConfig,
    PipelineExecutionError,
    run_snapshot_pipeline,
)
from moi_pipeline.source_schema import SOURCE_COLUMN_NAMES


@pytest.fixture(scope="module", autouse=True)
def _prefect_harness():
    with prefect_test_harness():
        yield


def _write_rows_csv(path: Path, rows: list[dict[str, str]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(SOURCE_COLUMN_NAMES))
        writer.writeheader()
        writer.writerows(rows)
    return path


def _row(person_sn: int, household_sn: int, **overrides: str) -> dict[str, str]:
    base = {
        "person_sn": str(person_sn),
        "household_sn": str(household_sn),
        "coun_cd": "63000",
        "addr_city_cd": "63000010",
        "addr_village_cd": "NA",
        "gender_cd": "1",
        "birthday_date": "1988-05-10",
        "birth_place_cd": "63000",
        "education_cd": "2",
        "marriage_cd": "2",
        "living_type_cd": "1",
        "household_type_cd": "1",
        "disability_lv": "0",
        "low_type_cd": "N",
        "move_cnt": "1",
        "movein_date": "2012-03-01",
        "first_child_birthday": "NA",
        "first_own_house_year": "2015",
        "child_cnt": "0",
        "is_living_same_county": "1",
        "having_house_type_cd": "A",
        "floor_group_cd": "3",
        "purpose_group_cd": "A",
        "materials_group_cd": "A",
        "b_area": "40.00",
        "b_age": "10",
        "is_in_active_fault": "0",
        "is_in_lique_faction": "0",
        "is_in_dip_slope": "0",
    }
    base.update(overrides)
    return base


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _make_pipeline_config(base_dir: Path) -> PipelineConfig:
    return PipelineConfig(
        bronze_dir=base_dir / "bronze",
        silver_dir=base_dir / "silver",
        quality_dir=base_dir / "quality",
        gold_dir=base_dir / "gold",
        duckdb_path=base_dir / "warehouse.duckdb",
        reference_date=date(2023, 6, 30),
        task_retries=0,
        task_retry_delay_seconds=0.0,
    )


def test_missing_duckdb_returns_none_without_creating_files(tmp_path: Path):
    db_path = tmp_path / "nonexistent" / "warehouse.duckdb"
    cfg = DashboardConfig(duckdb_path=db_path)

    result = load_published_dashboard_data(cfg)

    assert result is None
    assert not db_path.exists()
    assert not db_path.parent.exists()


@pytest.mark.parametrize(
    "forbidden_schema",
    ["bronze", "silver", "quality", "gold_candidate", "staging", "main", "pipeline", "raw"],
)
def test_dashboard_config_rejects_non_published_schemas(tmp_path: Path, forbidden_schema: str):
    with pytest.raises(ValueError):
        DashboardConfig(
            duckdb_path=tmp_path / "warehouse.duckdb",
            published_gold_schema=forbidden_schema,
        )


def test_store_reads_only_current_published_gold_and_ignores_candidate_and_failed_runs(
    tmp_path: Path,
):
    pipe_cfg = _make_pipeline_config(tmp_path)

    # 1. 發布 v1 合格版本（2 縣市、3 鄉鎮市區，含前導零 09007、未知風險代碼與隔離異常）
    v1_csv = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv",
        [
            _row(1, 101, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1",
                 is_in_active_fault="1", is_in_lique_faction="3", is_in_dip_slope="0", b_age="35"),
            _row(2, 102, coun_cd="63000", addr_city_cd="63000010", household_type_cd="4",
                 is_in_active_fault="0", is_in_lique_faction="4", is_in_dip_slope="2", b_age="-5"),
            _row(3, 103, coun_cd="63000", addr_city_cd="63000020", household_type_cd="2",
                 is_in_active_fault="0", is_in_lique_faction="1", is_in_dip_slope="1", b_age="15"),
            _row(4, 104, coun_cd="09007", addr_city_cd="09007010", household_type_cd="1",
                 birthday_date="2025-01-01",  # 未來生日 -> QUARANTINE
                 is_in_active_fault="2", is_in_lique_faction="4", is_in_dip_slope="2", b_age="20"),
        ],
    )
    m_v1 = run_snapshot_pipeline(v1_csv, "2023H1", pipe_cfg, auto_publish=True)
    assert m_v1.outcome == "published"

    # 2. 建立未發布的 v2 候選版本（auto_publish=False -> 僅進入 gold_candidate）
    v2_candidate_csv = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H2_CAND.csv",
        [
            _row(10, 201, coun_cd="64000", addr_city_cd="64000010", household_type_cd="7"),
        ],
    )
    m_cand = run_snapshot_pipeline(v2_candidate_csv, "2023H2_CAND", pipe_cfg, auto_publish=False)
    assert m_cand.outcome == "candidate_ready"

    # 3. 送入含重複 person_sn 的結構性 ERROR 來源 -> 必失敗且不得覆蓋 v1
    bad_csv = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H2_ERR.csv",
        [
            _row(99, 301, coun_cd="65000", addr_city_cd="65000010", gender_cd="1"),
            _row(99, 301, coun_cd="65000", addr_city_cd="65000010", gender_cd="2"),
        ],
    )
    with pytest.raises(PipelineExecutionError):
        run_snapshot_pipeline(bad_csv, "2023H2_ERR", pipe_cfg, auto_publish=True)

    # 4. 刪除本機 bronze / silver / quality Parquet 目錄，證明展示層完全不依賴 Bronze/Silver
    shutil.rmtree(pipe_cfg.bronze_dir)
    shutil.rmtree(pipe_cfg.silver_dir)
    shutil.rmtree(pipe_cfg.quality_dir)

    db_hash_before = _sha256(pipe_cfg.duckdb_path)

    data = load_published_dashboard_data(DashboardConfig(duckdb_path=pipe_cfg.duckdb_path))

    assert data is not None
    assert data.metadata.release_id == m_v1.release_id
    assert data.metadata.data_version == "2023H1"
    assert data.metadata.reference_date == date(2023, 6, 30)
    assert data.metadata.quality_status == "passed"
    assert data.metadata.status == "published"
    assert data.metadata.quality_error_rule_failures == 0
    assert data.metadata.quality_quarantine_record_count >= 2  # b_age=-5 與未來生日

    # 只能看到 v1 的縣市與鄉鎮市區，不得看到 v2 候選（64000）或失敗版本（65000）
    assert set(data.county_household_profile["coun_cd"]) == {"63000", "09007"}
    assert set(data.township_service_demand_proxy["addr_city_cd"]) == {
        "63000010",
        "63000020",
        "09007010",
    }
    assert set(data.township_operational_risk_exposure["addr_city_cd"]) == {
        "63000010",
        "63000020",
        "09007010",
    }
    assert not data.data_quality_summary.empty

    # DuckDB 檔案位元組必須完全未更動（嚴格唯讀）
    assert _sha256(pipe_cfg.duckdb_path) == db_hash_before


@pytest.fixture(scope="module")
def published_warehouse(
    tmp_path_factory: pytest.TempPathFactory,
) -> tuple[Path, PublishedDashboardData]:
    """建立一次真實的已發布 Gold 測試資料庫供篩選、排序、母數、匯出與 Streamlit UI 測試共用。"""
    base_dir = tmp_path_factory.mktemp("dashboard_published")
    pipe_cfg = _make_pipeline_config(base_dir)

    # 手算可驗證資料集（2 縣市、3 鄉鎮市區）：
    # - 63000 / 63000010（2 戶、3 人）：
    #   * 戶 101（2 人，型態 1，屋齡 35，面積 50，用途 A，建材 A，斷層 1，液化 3，坡地 0）
    #   * 戶 102（1 人，型態 4，屋齡 -5 [QUARANTINE]，面積 30，用途 F，建材 B，
    #            斷層 0，液化 4 [未知]，坡地 2 [未知]）
    #   => 斷層比率 = 1/2 (有效母數 2), 液化比率 = 1/1 (有效母數 1, 缺值 1),
    #      坡地比率 = 0/1 (有效母數 1), 屋齡30+比率 = 1/1 (有效母數 1, 缺值/隔離 1)
    # - 63000 / 63000020（1 戶、1 人）：
    #   * 戶 103（1 人，型態 2，屋齡 15，面積 80，用途 A，建材 A，斷層 0，液化 1，坡地 1）
    #   => 斷層 = 0/1 (有效母數 1), 液化 = 1/1 (有效母數 1), 坡地 = 1/1 (有效母數 1)
    # - 09007 / 09007010（前導零連江縣，1 戶、1 人）：
    #   * 戶 104（1 人，型態 1，未來生日 2025-01-01 [QUARANTINE]，屋齡 20，面積 60，
    #            用途 Q，建材 D，斷層 2 [未知]，液化 4 [未知]，坡地 2 [未知]）
    #   => 年齡有效母數 = 0（比率 NULL）, 斷層/液化/坡地有效母數皆 = 0（比率 NULL）
    source_csv = _write_rows_csv(
        base_dir / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv",
        [
            _row(1, 101, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1",
                 birthday_date="1990-01-01", purpose_group_cd="A", materials_group_cd="A",
                 b_age="35", b_area="50.00",
                 is_in_active_fault="1", is_in_lique_faction="3", is_in_dip_slope="0"),
            _row(2, 101, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1",
                 birthday_date="1950-01-01", purpose_group_cd="A", materials_group_cd="A",
                 b_age="35", b_area="50.00",
                 is_in_active_fault="1", is_in_lique_faction="3", is_in_dip_slope="0"),
            _row(3, 102, coun_cd="63000", addr_city_cd="63000010", household_type_cd="4",
                 birthday_date="1985-06-01", purpose_group_cd="F", materials_group_cd="B",
                 b_age="-5", b_area="30.00",
                 is_in_active_fault="0", is_in_lique_faction="4", is_in_dip_slope="2"),
            _row(4, 103, coun_cd="63000", addr_city_cd="63000020", household_type_cd="2",
                 birthday_date="2015-03-01", purpose_group_cd="A", materials_group_cd="A",
                 b_age="15", b_area="80.00",
                 is_in_active_fault="0", is_in_lique_faction="1", is_in_dip_slope="1"),
            _row(5, 104, coun_cd="09007", addr_city_cd="09007010", household_type_cd="1",
                 birthday_date="2025-01-01", purpose_group_cd="Q", materials_group_cd="D",
                 b_age="20", b_area="60.00",
                 is_in_active_fault="2", is_in_lique_faction="4", is_in_dip_slope="2"),
        ],
    )
    manifest = run_snapshot_pipeline(source_csv, "2023H1", pipe_cfg, auto_publish=True)
    assert manifest.outcome == "published"

    data = load_published_dashboard_data(DashboardConfig(duckdb_path=pipe_cfg.duckdb_path))
    assert data is not None
    return pipe_cfg.duckdb_path, data


def test_area_filtering_preserves_leading_zeros_and_cascades_correctly(
    published_warehouse: tuple[Path, PublishedDashboardData],
):
    _, data = published_warehouse

    assert available_county_codes(data) == ["09007", "63000"]
    assert available_township_codes(data, selected_counties=["63000"]) == ["63000010", "63000020"]
    assert available_township_codes(data, selected_counties=["09007"]) == ["09007010"]

    # 僅篩選前導零縣市 09007
    filtered_county = apply_area_filter(data, selected_counties=["09007"])
    assert set(filtered_county.county_household_profile["coun_cd"]) == {"09007"}
    assert set(filtered_county.township_household_profile["addr_city_cd"]) == {"09007010"}
    assert set(filtered_county.township_service_demand_proxy["addr_city_cd"]) == {"09007010"}
    assert set(filtered_county.township_operational_risk_exposure["addr_city_cd"]) == {"09007010"}

    # 篩選單一鄉鎮市區 63000020（且忽略不屬於 63000 的過期鄉鎮選項 09007010）
    filtered_township = apply_area_filter(
        data, selected_counties=["63000"], selected_townships=["63000020", "09007010"]
    )
    assert set(filtered_township.county_household_profile["coun_cd"]) == {"63000"}
    assert set(filtered_township.township_household_profile["addr_city_cd"]) == {"63000020"}
    assert set(filtered_township.township_service_demand_proxy["addr_city_cd"]) == {"63000020"}
    assert set(filtered_township.township_operational_risk_exposure["addr_city_cd"]) == {"63000020"}

    # 僅選鄉鎮市區時，縣市總覽對應至所屬上層縣市
    township_only = apply_area_filter(data, selected_townships=["09007010"])
    assert set(township_only.county_household_profile["coun_cd"]) == {"09007"}
    assert set(township_only.township_service_demand_proxy["addr_city_cd"]) == {"09007010"}


def test_every_gold_ratio_column_has_paired_valid_denominator_and_handles_zero_denominator(
    published_warehouse: tuple[Path, PublishedDashboardData],
):
    _, data = published_warehouse

    for mart_name in ALLOWED_GOLD_MARTS:
        df = data.mart_table(mart_name)
        ratio_cols = {c for c in df.columns if c.endswith("_ratio")}
        registered = {spec.ratio_col: spec for spec in RATIO_SPECS_BY_MART[mart_name]}
        assert ratio_cols == set(registered.keys()), f"{mart_name} 比率與有效母數對應缺漏"
        for spec in registered.values():
            assert spec.numerator_col in df.columns
            assert spec.denominator_col in df.columns
            assert spec.missing_col in df.columns

    # 有效母數為 0（NULL 比率）不得偽裝為 0.0%
    assert format_ratio_with_denominator(None, 0, 0, unit="戶") == "無有效母數（0 戶）"
    assert format_ratio_with_denominator(float("nan"), 0, 0, unit="人") == "無有效母數（0 人）"
    assert format_ratio_with_denominator(0.5, 1, 2, unit="戶") == "50.0%（1 / 2 戶）"


def test_single_metric_sorting_is_transparent_nulls_last_and_forbids_composite_scores(
    published_warehouse: tuple[Path, PublishedDashboardData],
):
    _, data = published_warehouse

    # 全部可選排序指標都不含綜合分數名稱
    for mart_name, specs in SORTABLE_METRICS_BY_MART.items():
        assert len(specs) >= 1
        df = data.mart_table(mart_name)
        for spec in specs:
            assert spec.column in df.columns
            assert not is_composite_score_column(spec.column)

    # 依活動斷層帶暴露比率降冪排序：63000010 (0.5) > 63000020 (0.0) > 09007010 (NULL 排最後)
    sorted_desc = sort_by_single_metric(
        data.township_operational_risk_exposure,
        TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
        "active_fault_exposure_ratio",
        ascending=False,
    )
    assert list(sorted_desc["addr_city_cd"]) == ["63000010", "63000020", "09007010"]
    assert list(sorted_desc.columns) == list(data.township_operational_risk_exposure.columns)

    # 依活動斷層帶暴露比率升冪排序：63000020 (0.0) < 63000010 (0.5)，NULL 仍在最後
    sorted_asc = sort_by_single_metric(
        data.township_operational_risk_exposure,
        TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
        "active_fault_exposure_ratio",
        ascending=True,
    )
    assert list(sorted_asc["addr_city_cd"]) == ["63000020", "63000010", "09007010"]

    # 拒絕任何未授權或綜合分數欄位
    with pytest.raises(ValueError):
        sort_by_single_metric(
            data.township_operational_risk_exposure,
            TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
            "composite_site_score",
        )


def test_known_limitations_surfaces_warning_and_quarantine_rules(
    published_warehouse: tuple[Path, PublishedDashboardData],
):
    _, data = published_warehouse
    limitations = build_known_limitations(data.data_quality_summary)
    assert len(limitations) >= 2
    joined = "\n".join(limitations)
    assert "QUARANTINE" in joined
    assert "WARNING" in joined


def test_export_aggregated_csv_allows_only_aggregated_gold_and_blocks_individual_rows(
    published_warehouse: tuple[Path, PublishedDashboardData],
):
    _, data = published_warehouse
    filtered = apply_area_filter(data, selected_counties=["63000"])
    csv_bytes = export_aggregated_csv(
        filtered.township_operational_risk_exposure,
        TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
        data.metadata,
    )

    text = csv_bytes.decode("utf-8-sig")
    rows = list(csv.DictReader(io.StringIO(text)))
    assert len(rows) == 2
    assert {r["addr_city_cd"] for r in rows} == {"63000010", "63000020"}
    assert rows[0]["data_version"] == "2023H1"
    assert rows[0]["release_id"] == data.metadata.release_id
    assert rows[0]["source_attribution"] == SOURCE_ATTRIBUTION_TEXT
    forbidden_cols = (
        "person_sn",
        "household_sn",
        "addr_village_cd",
        "disability_lv",
        "low_type_cd",
    )
    for forbidden in forbidden_cols:
        assert forbidden not in rows[0]

    # 注入個別識別欄位時必拒絕匯出
    leaked_df = pd.DataFrame({"person_sn": [1], "addr_city_cd": ["63000010"]})
    with pytest.raises(DashboardDataIntegrityError):
        export_aggregated_csv(leaked_df, TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART, data.metadata)

    # 非白名單 mart 必拒絕匯出
    with pytest.raises(ValueError):
        export_aggregated_csv(
            filtered.township_operational_risk_exposure,
            "silver_persons",
            data.metadata,
        )


DASHBOARD_PKG_DIR = (
    Path(__file__).resolve().parents[1] / "src" / "moi_pipeline" / "dashboard"
)
DASHBOARD_APP_PATH = DASHBOARD_PKG_DIR / "app.py"


def _collect_all_rendered_text(at: AppTest) -> str:
    parts: list[str] = []
    for elem in (
        list(at.title)
        + list(at.header)
        + list(at.subheader)
        + list(at.markdown)
        + list(at.caption)
        + list(at.info)
        + list(at.warning)
        + list(at.error)
        + list(at.success)
    ):
        parts.append(str(elem.value))
    for metric in at.metric:
        parts.append(f"{metric.label}: {metric.value} {metric.delta or ''}")
    return "\n".join(parts)


def test_dashboard_app_handles_unpublished_database_without_writing_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    missing_db = tmp_path / "empty" / "warehouse.duckdb"
    monkeypatch.setenv("MOI_DUCKDB_PATH", str(missing_db))
    monkeypatch.delenv("MOI_CONFIG", raising=False)
    monkeypatch.delenv("MOI_PUBLISHED_GOLD_SCHEMA", raising=False)

    at = AppTest.from_file(str(DASHBOARD_APP_PATH))
    at.run(timeout=30)

    assert not at.exception
    rendered = _collect_all_rendered_text(at)
    assert "尚未發布" in rendered
    assert not missing_db.exists()


def test_dashboard_app_renders_metadata_limitations_filters_denominators_sorting_and_readonly(
    published_warehouse: tuple[Path, PublishedDashboardData],
    monkeypatch: pytest.MonkeyPatch,
):
    duckdb_path, data = published_warehouse
    db_hash_before = _sha256(duckdb_path)

    monkeypatch.setenv("MOI_DUCKDB_PATH", str(duckdb_path))
    monkeypatch.delenv("MOI_CONFIG", raising=False)
    monkeypatch.delenv("MOI_PUBLISHED_GOLD_SCHEMA", raising=False)

    at = AppTest.from_file(str(DASHBOARD_APP_PATH))
    at.run(timeout=30)
    assert not at.exception

    rendered = _collect_all_rendered_text(at)
    # 資料版本、資料基準日、品質狀態與資料限制皆須清楚呈現在畫面上
    assert "2023H1" in rendered
    assert "2023-06-30" in rendered
    assert "PASSED" in rendered or "已通過" in rendered
    assert "社會經濟資料服務平台" in rendered
    assert "模擬資料" in rendered
    assert "戶籍所在建物屬性" in rendered
    assert "敏感身分" in rendered
    assert "綜合分數" in rendered
    assert "QUARANTINE" in rendered
    assert "WARNING" in rendered

    # 畫面必須呈現縣市總覽、鄉鎮市區家戶輪廓、服務需求代理指標、營運風險暴露與資料品質摘要共 5 張表
    assert len(at.dataframe) >= 5
    all_df_columns = [col for df_el in at.dataframe for col in df_el.value.columns]
    assert any("有效母數" in str(col) for col in all_df_columns)
    for forbidden in ("person_sn", "household_sn", "addr_village_cd", "disability_lv"):
        assert forbidden not in all_df_columns

    # 套用縣市篩選：只選前導零連江縣 09007
    at.sidebar.multiselect(key="filter_counties").select("09007").run(timeout=30)
    assert not at.exception

    county_table = at.dataframe[0].value
    risk_table = at.dataframe[3].value
    assert set(county_table["縣市代碼"]) == {"09007"}
    assert list(risk_table["鄉鎮市區代碼"]) == ["09007010"]
    # 09007010 環境標記皆為未知代碼，有效母數為 0，必須顯示無有效母數而非 0.0%
    assert risk_table.loc[0, "活動斷層帶暴露比率（分子 / 有效母數）"] == "無有效母數（0 戶）"

    # 切換縣市篩選為 63000 並篩選單一鄉鎮 63000020
    at.sidebar.multiselect(key="filter_counties").set_value(["63000"]).run(timeout=30)
    assert not at.exception
    at.sidebar.multiselect(key="filter_townships").set_value(["63000020"]).run(timeout=30)
    assert not at.exception

    demand_table = at.dataframe[2].value
    risk_table_filtered = at.dataframe[3].value
    assert list(demand_table["鄉鎮市區代碼"]) == ["63000020"]
    assert list(risk_table_filtered["鄉鎮市區代碼"]) == ["63000020"]

    # 清除篩選並驗證單一透明指標排序（依順逆向坡暴露比率降冪：63000020 > 63000010 > 09007010）
    at.sidebar.multiselect(key="filter_counties").set_value([]).run(timeout=30)
    at.sidebar.multiselect(key="filter_townships").set_value([]).run(timeout=30)
    at.selectbox(key="sort_risk_metric").select("dip_slope_exposure_ratio").run(timeout=30)
    assert not at.exception

    risk_sorted = at.dataframe[3].value
    assert list(risk_sorted["鄉鎮市區代碼"]) == ["63000020", "63000010", "09007010"]

    # 確認整趟 Streamlit 互動過程完全沒有寫入 DuckDB
    assert _sha256(duckdb_path) == db_hash_before
    assert data.metadata.data_version == "2023H1"


def test_dashboard_package_has_no_write_paths_or_bronze_silver_queries():
    """靜態驗證展示層套件完全不含寫入路徑、非唯讀 DuckDB 連線或 Bronze／Silver 查詢路徑。"""
    py_files = sorted(DASHBOARD_PKG_DIR.glob("*.py"))
    assert len(py_files) >= 3

    forbidden_import_prefixes = (
        "moi_pipeline.bronze",
        "moi_pipeline.silver",
        "moi_pipeline.quality",
        "moi_pipeline.contract",
        "moi_pipeline.gold",
        "moi_pipeline.pipeline",
        "moi_pipeline.fixtures",
    )
    forbidden_sql_pattern = re.compile(
        r"\b("
        r"INSERT\s+INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM|"
        r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:TABLE|SCHEMA|VIEW|SEQUENCE)|"
        r"DROP\s+(?:TABLE|SCHEMA|VIEW)|ALTER\s+TABLE|COPY\s+\(|ATTACH\s+|"
        r"read_parquet|read_csv|bronze\.|silver\.|quality\.|gold_candidate\."
        r")",
        re.IGNORECASE,
    )

    for py_file in py_files:
        source = py_file.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(py_file))

        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith(forbidden_import_prefixes), (
                        f"{py_file.name} 禁止匯入非展示層模組：{alias.name}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith(forbidden_import_prefixes), (
                    f"{py_file.name} 禁止匯入非展示層模組：{node.module}"
                )
            elif isinstance(node, ast.Call):
                # 檢查所有 duckdb.connect(...) 都明確帶 read_only=True
                if (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr == "connect"
                    and isinstance(node.func.value, ast.Name)
                    and node.func.value.id == "duckdb"
                ):
                    ro_kw = [kw for kw in node.keywords if kw.arg == "read_only"]
                    assert len(ro_kw) == 1 and isinstance(ro_kw[0].value, ast.Constant), (
                        f"{py_file.name} 的 duckdb.connect 必須明確傳入 read_only=True"
                    )
                    assert ro_kw[0].value.value is True

                # 檢查無檔案寫入呼叫
                if isinstance(node.func, ast.Attribute):
                    assert node.func.attr not in {
                        "write_text",
                        "write_bytes",
                        "to_parquet",
                        "unlink",
                        "mkdir",
                    }, f"{py_file.name} 禁止包含寫入／檔案變更呼叫：{node.func.attr}"
                if isinstance(node.func, ast.Name) and node.func.id == "open":
                    raise AssertionError(f"{py_file.name} 禁止直接使用 open() 寫入或讀取任意檔案")

            # 檢查字串常數不含 DDL/DML 寫入語句或 Bronze/Silver/Candidate 查詢語句
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                match = forbidden_sql_pattern.search(node.value)
                assert match is None, (
                    f"{py_file.name} 包含禁止的寫入或 Bronze/Silver 查詢字串：{match.group(0)!r}"
                )


def test_dashboard_config_loads_from_yaml_and_env(tmp_path: Path):
    cfg_file = tmp_path / "config.yaml"
    db_file = tmp_path / "warehouse.duckdb"
    cfg_file.write_text(
        f"duckdb_path: {db_file.as_posix()}\npublished_gold_schema: gold_published\n",
        encoding="utf-8",
    )

    from_yaml = DashboardConfig.from_yaml(cfg_file)
    assert from_yaml.duckdb_path == db_file
    assert from_yaml.published_gold_schema == "gold_published"

    from_env_cfg = DashboardConfig.from_env({"MOI_CONFIG": str(cfg_file)})
    assert from_env_cfg.duckdb_path == db_file
    assert from_env_cfg.published_gold_schema == "gold_published"

    override_db = tmp_path / "override.duckdb"
    from_env_override = DashboardConfig.from_env(
        {
            "MOI_CONFIG": str(cfg_file),
            "MOI_DUCKDB_PATH": str(override_db),
            "MOI_PUBLISHED_GOLD_SCHEMA": "gold_release",
        }
    )
    assert from_env_override.duckdb_path == override_db
    assert from_env_override.published_gold_schema == "gold_release"


def test_store_returns_none_when_only_unpublished_candidate_exists(tmp_path: Path):
    pipe_cfg = _make_pipeline_config(tmp_path)
    cand_csv = _write_rows_csv(
        tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_CAND_ONLY.csv",
        [_row(1, 101, coun_cd="63000", addr_city_cd="63000010", household_type_cd="1")],
    )
    m_cand = run_snapshot_pipeline(cand_csv, "2023H1_CAND", pipe_cfg, auto_publish=False)
    assert m_cand.outcome == "candidate_ready"

    assert load_published_dashboard_data(DashboardConfig(duckdb_path=pipe_cfg.duckdb_path)) is None


def test_store_rejects_unqualified_current_release_and_app_shows_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    import json

    import duckdb

    db_path = tmp_path / "corrupted.duckdb"
    bad_payload = {
        "release_id": "rel_bad",
        "snapshot_id": "snap_bad",
        "data_version": "2023H1_BAD",
        "reference_date": "2023-06-30",
        "pipeline_version": "0.1.0",
        "run_id": "run_bad",
        "quality_run_id": "q_bad",
        "quality_status": "failed",
        "status": "published",
        "published_at": "2026-01-01T00:00:00+00:00",
        "supersedes_release_id": None,
        "quality": {
            "total_rules": 1,
            "error_rule_failures": 1,
            "quarantine_rule_failures": 0,
            "warning_rule_failures": 0,
            "quarantine_record_count": 0,
        },
    }
    with duckdb.connect(str(db_path)) as con:
        con.execute("CREATE SCHEMA pipeline")
        con.execute(
            "CREATE TABLE pipeline.releases (release_id VARCHAR PRIMARY KEY, release_json VARCHAR)"
        )
        con.execute(
            "CREATE TABLE pipeline.current_release "
            "(singleton_id INTEGER PRIMARY KEY, release_id VARCHAR)"
        )
        con.execute(
            "INSERT INTO pipeline.releases VALUES (?, ?)",
            ["rel_bad", json.dumps(bad_payload)],
        )
        con.execute("INSERT INTO pipeline.current_release VALUES (1, 'rel_bad')")

    with pytest.raises(DashboardDataIntegrityError):
        load_published_dashboard_data(DashboardConfig(duckdb_path=db_path))

    monkeypatch.setenv("MOI_DUCKDB_PATH", str(db_path))
    monkeypatch.delenv("MOI_CONFIG", raising=False)
    monkeypatch.delenv("MOI_PUBLISHED_GOLD_SCHEMA", raising=False)

    at = AppTest.from_file(str(DASHBOARD_APP_PATH))
    at.run(timeout=30)
    assert not at.exception
    assert len(at.error) == 1
    assert "驗證失敗" in str(at.error[0].value)


def test_verify_clean_data_dir_flags_restricted_files(tmp_path: Path):
    from moi_pipeline.docker_smoke import verify_clean_data_dir

    clean_dir = tmp_path / "clean_data"
    clean_dir.mkdir()
    (clean_dir / "README.md").write_text("ok", encoding="utf-8")
    verify_clean_data_dir(clean_dir)

    (clean_dir / "leaked.csv").write_text("a,b\n1,2\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="leaked.csv"):
        verify_clean_data_dir(clean_dir)
