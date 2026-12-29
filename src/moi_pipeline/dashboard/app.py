"""商業據點營運與區域洞察資料產品 — 唯讀 Streamlit 展示層。

本應用只透過 `moi_pipeline.dashboard.store` 唯讀查詢目前合格版本的已發布 Gold mart
與發布 metadata；不直接讀取 Bronze／Silver、不執行清洗、不定義指標、不產生綜合分數，
且不包含任何寫入路徑。
"""

from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st

from moi_pipeline.dashboard.logic import (
    SORTABLE_METRICS_BY_MART,
    SOURCE_ATTRIBUTION_TEXT,
    STATIC_DATA_LIMITATIONS,
    SortMetricSpec,
    apply_area_filter,
    available_county_codes,
    available_township_codes,
    build_county_household_display,
    build_known_limitations,
    build_operational_risk_display,
    build_quality_summary_display,
    build_service_demand_display,
    build_township_household_display,
    export_aggregated_csv,
    format_county_label,
    format_household_type_label,
    format_ratio_with_denominator,
    sort_by_single_metric,
)
from moi_pipeline.dashboard.store import (
    COUNTY_HOUSEHOLD_PROFILE_MART,
    DATA_QUALITY_SUMMARY_MART,
    TOWNSHIP_HOUSEHOLD_PROFILE_MART,
    TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
    TOWNSHIP_SERVICE_DEMAND_PROXY_MART,
    DashboardConfig,
    DashboardDataIntegrityError,
    PublishedDashboardData,
    ReleaseMetadata,
    load_published_dashboard_data,
)


def _render_sort_controls(
    mart_name: str, *, metric_key: str, order_key: str
) -> tuple[SortMetricSpec, bool]:
    specs = SORTABLE_METRICS_BY_MART[mart_name]
    spec_by_col = {spec.column: spec for spec in specs}
    col1, col2 = st.columns([3, 1])
    with col1:
        selected_col = st.selectbox(
            "排序依據（單一透明指標，無綜合分數）",
            options=[spec.column for spec in specs],
            format_func=lambda c: f"{spec_by_col[c].label}（{c}）",
            key=metric_key,
        )
    with col2:
        order_label = st.selectbox(
            "排序方向",
            options=["由高到低（降冪）", "由低到高（升冪）"],
            key=order_key,
        )
    return spec_by_col[selected_col], order_label.startswith("由低到高")


def _render_csv_download(
    df: pd.DataFrame,
    *,
    mart_name: str,
    metadata: ReleaseMetadata,
    button_label: str,
    key: str,
) -> None:
    csv_bytes = export_aggregated_csv(df, mart_name, metadata)
    filename = f"{mart_name}_{metadata.data_version}_{metadata.release_id}.csv"
    st.download_button(
        label=button_label,
        data=csv_bytes,
        file_name=filename,
        mime="text/csv",
        key=key,
        help="僅匯出目前篩選後的已聚合 Gold 結果，不包含任何個別模擬人口或模擬家戶列。",
    )


def _render_household_profile_chart(
    df: pd.DataFrame, *, area_col: str, area_label: str
) -> None:
    if df.empty:
        st.info("目前篩選條件下無符合的區域單元資料。")
        return
    plot_df = df.copy()
    plot_df["區域"] = (
        [format_county_label(str(v)) for v in plot_df[area_col]]
        if area_col == "coun_cd"
        else plot_df[area_col].astype(str)
    )
    plot_df["家戶型態"] = [
        format_household_type_label(str(v)) for v in plot_df["household_type_cd"]
    ]
    plot_df["比率與有效母數"] = [
        format_ratio_with_denominator(r, n, d, unit="戶")
        for r, n, d in zip(
            plot_df["household_type_ratio"],
            plot_df["household_count"],
            plot_df["valid_household_count"],
            strict=True,
        )
    ]
    chart = (
        alt.Chart(plot_df)
        .mark_bar()
        .encode(
            x=alt.X("區域:N", title=area_label),
            y=alt.Y(
                "household_type_ratio:Q",
                title="家戶型態比率（依各區有效母數計算）",
                axis=alt.Axis(format="%"),
            ),
            color=alt.Color("家戶型態:N", title="家戶型態"),
            xOffset="家戶型態:N",
            tooltip=[
                alt.Tooltip("區域:N", title=area_label),
                alt.Tooltip("家戶型態:N", title="家戶型態"),
                alt.Tooltip("比率與有效母數:N", title="比率（分子 / 有效母數）"),
                alt.Tooltip("household_count:Q", title="分子（該型態家戶數）", format=","),
                alt.Tooltip("valid_household_count:Q", title="有效母數（戶）", format=","),
                alt.Tooltip("missing_household_count:Q", title="缺值數（戶）", format=","),
                alt.Tooltip("total_household_count:Q", title="模擬家戶總數（戶）", format=","),
            ],
        )
        .properties(height=340)
    )
    st.altair_chart(chart, width="stretch")


def _render_service_demand_charts(df: pd.DataFrame, sort_spec: SortMetricSpec) -> None:
    if df.empty:
        st.info("目前篩選條件下無符合的鄉鎮市區資料。")
        return

    # 1. 所選單一透明指標比較圖（排除非數值代碼欄位）
    if sort_spec.column != "addr_city_cd":
        valid_plot = df[df[sort_spec.column].notna()].copy()
        zero_denom_count = int(df[sort_spec.column].isna().sum())
        if not valid_plot.empty:
            valid_plot["鄉鎮市區代碼"] = valid_plot["addr_city_cd"].astype(str)
            tooltips: list[alt.Tooltip] = [
                alt.Tooltip("鄉鎮市區代碼:N", title="鄉鎮市區代碼"),
                alt.Tooltip("coun_cd:N", title="縣市代碼"),
            ]
            if sort_spec.is_ratio and sort_spec.numerator_col and sort_spec.denominator_col:
                valid_plot["比率與有效母數"] = [
                    format_ratio_with_denominator(r, n, d, unit=sort_spec.unit)
                    for r, n, d in zip(
                        valid_plot[sort_spec.column],
                        valid_plot[sort_spec.numerator_col],
                        valid_plot[sort_spec.denominator_col],
                        strict=True,
                    )
                ]
                tooltips.append(
                    alt.Tooltip("比率與有效母數:N", title=f"{sort_spec.label}（分子 / 有效母數）")
                )
            else:
                tooltips.append(
                    alt.Tooltip(f"{sort_spec.column}:Q", title=sort_spec.label, format=",.2f")
                )
            if sort_spec.denominator_col:
                tooltips.append(
                    alt.Tooltip(
                        f"{sort_spec.denominator_col}:Q",
                        title=f"有效母數（{sort_spec.unit}）",
                        format=",",
                    )
                )
            if sort_spec.missing_col:
                tooltips.append(
                    alt.Tooltip(
                        f"{sort_spec.missing_col}:Q",
                        title=f"缺值／隔離數（{sort_spec.unit}）",
                        format=",",
                    )
                )
            y_axis = (
                alt.Axis(format="%") if sort_spec.is_ratio else alt.Axis()
            )
            chart = (
                alt.Chart(valid_plot)
                .mark_bar()
                .encode(
                    x=alt.X(
                        "鄉鎮市區代碼:N",
                        sort=list(valid_plot["鄉鎮市區代碼"]),
                        title="區域單元（鄉鎮市區代碼）",
                    ),
                    y=alt.Y(f"{sort_spec.column}:Q", title=sort_spec.label, axis=y_axis),
                    tooltip=tooltips,
                )
                .properties(height=300)
            )
            st.altair_chart(chart, width="stretch")
        if zero_denom_count > 0:
            st.caption(
                f"另有 {zero_denom_count} 個鄉鎮市區在「{sort_spec.label}」無有效母數（NULL），"
                "已於下方明細表標示為「無有效母數」且不繪製為 0%。"
            )

    # 2. 年齡區間代理分布圖（含有效年齡母數 tooltip）
    age_groups = (
        ("0-14 歲", "age_0_14_person_ratio", "age_0_14_person_count"),
        ("15-24 歲", "age_15_24_person_ratio", "age_15_24_person_count"),
        ("25-44 歲", "age_25_44_person_ratio", "age_25_44_person_count"),
        ("45-64 歲", "age_45_64_person_ratio", "age_45_64_person_count"),
        ("65 歲以上", "age_65_plus_person_ratio", "age_65_plus_person_count"),
    )
    age_rows: list[dict[str, object]] = []
    for _, row in df.iterrows():
        valid_age = int(row["valid_age_person_count"])
        missing_age = int(row["missing_age_person_count"])
        for label, ratio_col, count_col in age_groups:
            ratio_val = row[ratio_col]
            if pd.isna(ratio_val):
                continue
            age_rows.append(
                {
                    "鄉鎮市區代碼": str(row["addr_city_cd"]),
                    "年齡區間": label,
                    "比率": float(ratio_val),
                    "比率與有效母數": format_ratio_with_denominator(
                        ratio_val, row[count_col], valid_age, unit="人"
                    ),
                    "有效母數（人）": valid_age,
                    "缺值／隔離數（人）": missing_age,
                }
            )
    if age_rows:
        st.markdown("##### 年齡區間模擬人口分布（依有效年齡母數計算）")
        age_df = pd.DataFrame(age_rows)
        age_chart = (
            alt.Chart(age_df)
            .mark_bar()
            .encode(
                x=alt.X(
                    "鄉鎮市區代碼:N",
                    sort=list(df["addr_city_cd"].astype(str)),
                    title="區域單元（鄉鎮市區代碼）",
                ),
                y=alt.Y("比率:Q", title="模擬人口比率", axis=alt.Axis(format="%")),
                color=alt.Color(
                    "年齡區間:N",
                    sort=[g[0] for g in age_groups],
                    title="年齡區間",
                ),
                xOffset="年齡區間:N",
                tooltip=[
                    alt.Tooltip("鄉鎮市區代碼:N", title="鄉鎮市區代碼"),
                    alt.Tooltip("年齡區間:N", title="年齡區間"),
                    alt.Tooltip("比率與有效母數:N", title="比率（分子 / 有效母數）"),
                    alt.Tooltip("有效母數（人）:Q", title="年齡有效母數（人）", format=","),
                    alt.Tooltip("缺值／隔離數（人）:Q", title="缺值／隔離數（人）", format=","),
                ],
            )
            .properties(height=300)
        )
        st.altair_chart(age_chart, width="stretch")


def _render_operational_risk_chart(df: pd.DataFrame) -> None:
    if df.empty:
        st.info("目前篩選條件下無符合的鄉鎮市區資料。")
        return

    risk_specs = (
        (
            "活動斷層帶",
            "active_fault_exposure_ratio",
            "active_fault_exposed_household_count",
            "active_fault_valid_household_count",
            "active_fault_missing_household_count",
        ),
        (
            "土壤液化潛勢區（低／中／高合計）",
            "liquefaction_exposure_ratio",
            "liquefaction_exposed_household_count",
            "liquefaction_valid_household_count",
            "liquefaction_missing_household_count",
        ),
        (
            "順逆向坡",
            "dip_slope_exposure_ratio",
            "dip_slope_exposed_household_count",
            "dip_slope_valid_household_count",
            "dip_slope_missing_household_count",
        ),
    )
    records: list[dict[str, object]] = []
    skipped_zero_denom = 0
    for _, row in df.iterrows():
        for label, ratio_col, num_col, denom_col, miss_col in risk_specs:
            ratio_val = row[ratio_col]
            if pd.isna(ratio_val):
                skipped_zero_denom += 1
                continue
            records.append(
                {
                    "鄉鎮市區代碼": str(row["addr_city_cd"]),
                    "環境暴露類型": label,
                    "暴露比率": float(ratio_val),
                    "比率與有效母數": format_ratio_with_denominator(
                        ratio_val, row[num_col], row[denom_col], unit="戶"
                    ),
                    "暴露家戶數（分子）": int(row[num_col]),
                    "有效母數（戶）": int(row[denom_col]),
                    "缺值數（戶）": int(row[miss_col]),
                }
            )
    if records:
        risk_plot_df = pd.DataFrame(records)
        chart = (
            alt.Chart(risk_plot_df)
            .mark_bar()
            .encode(
                x=alt.X(
                    "鄉鎮市區代碼:N",
                    sort=list(df["addr_city_cd"].astype(str)),
                    title="區域單元（鄉鎮市區代碼）",
                ),
                y=alt.Y("暴露比率:Q", title="環境暴露標記比率", axis=alt.Axis(format="%")),
                color=alt.Color("環境暴露類型:N", title="環境暴露標記"),
                xOffset="環境暴露類型:N",
                tooltip=[
                    alt.Tooltip("鄉鎮市區代碼:N", title="鄉鎮市區代碼"),
                    alt.Tooltip("環境暴露類型:N", title="環境暴露標記"),
                    alt.Tooltip("比率與有效母數:N", title="比率（分子 / 有效母數）"),
                    alt.Tooltip("暴露家戶數（分子）:Q", title="暴露家戶數（分子）", format=","),
                    alt.Tooltip("有效母數（戶）:Q", title="有效母數（戶）", format=","),
                    alt.Tooltip("缺值數（戶）:Q", title="缺值數（戶）", format=","),
                ],
            )
            .properties(height=340)
        )
        st.altair_chart(chart, width="stretch")
    if skipped_zero_denom > 0:
        st.caption(
            f"共有 {skipped_zero_denom} 組鄉鎮市區 × 環境暴露項目因有效母數為 0"
            "（皆為 NULL 或未知代碼）而未繪製長條，詳見下方明細表中標示之「無有效母數」。"
        )


def _render_header_and_limitations(data: PublishedDashboardData) -> None:
    meta = data.metadata
    st.title("商業據點營運與區域洞察資料產品")
    st.caption(
        "唯讀展示層 — 僅查詢目前合格版本的已發布 Gold mart 與發布 metadata；"
        "無任何寫入路徑，亦不查詢 Bronze／Silver 或未發布候選版本。"
    )

    c1, c2, c3, c4 = st.columns(4)
    c1.metric(
        "資料版本",
        meta.data_version,
        help=f"snapshot_id: {meta.snapshot_id}",
    )
    c2.metric("資料基準日", meta.reference_date.isoformat())
    c3.metric(
        "品質狀態",
        f"已通過（{meta.quality_status.upper()}）",
        delta=(
            f"ERROR {meta.quality_error_rule_failures} ｜ "
            f"隔離 {meta.quality_quarantine_record_count} 筆 ｜ "
            f"WARNING {meta.quality_warning_rule_failures} 項"
        ),
        delta_color="off",
    )
    published_str = (
        meta.published_at.strftime("%Y-%m-%d %H:%M UTC")
        if meta.published_at is not None
        else "未記錄"
    )
    c4.metric(
        "目前合格發布版本",
        meta.release_id,
        delta=published_str,
        delta_color="off",
    )

    known_limitations = build_known_limitations(data.data_quality_summary)
    st.warning(
        f"**資料來源與使用限制** — {SOURCE_ATTRIBUTION_TEXT}\n\n"
        + "\n".join(f"- {item}" for item in STATIC_DATA_LIMITATIONS)
    )
    if known_limitations:
        with st.expander(
            f"本版本已揭露之品質限制與隔離摘要（共 {len(known_limitations)} 項）",
            expanded=True,
        ):
            for line in known_limitations:
                st.markdown(f"- {line}")


def render_dashboard(config: DashboardConfig | None = None) -> None:
    st.set_page_config(
        page_title="商業據點營運與區域洞察資料產品（唯讀）",
        layout="wide",
    )
    resolved_config = DashboardConfig.from_env() if config is None else config

    try:
        data = load_published_dashboard_data(resolved_config)
    except DashboardDataIntegrityError as exc:
        st.title("商業據點營運與區域洞察資料產品")
        st.error(f"已發布 Gold 資料或發布 metadata 驗證失敗：{exc}")
        return

    if data is None:
        st.title("商業據點營運與區域洞察資料產品")
        st.info(
            "尚未發布合格的目前版本（目前無可查詢的已發布 Gold mart）。"
            "請先執行批次管線（例如 `uv run moi-run-pipeline run ...`）並通過品質閘門後再重新檢視。"
        )
        st.caption(SOURCE_ATTRIBUTION_TEXT)
        return

    _render_header_and_limitations(data)

    # Sidebar：縣市與鄉鎮市區篩選（保留前導零）
    st.sidebar.header("區域單元篩選")
    st.sidebar.caption("唯讀展示層：篩選僅作用於目前合格版本的已聚合 Gold 結果。")

    county_options = available_county_codes(data)
    selected_counties = st.sidebar.multiselect(
        "縣市代碼（coun_cd）",
        options=county_options,
        format_func=format_county_label,
        key="filter_counties",
    )
    township_options = available_township_codes(data, selected_counties)
    if "filter_townships" in st.session_state:
        st.session_state["filter_townships"] = [
            t for t in st.session_state["filter_townships"] if t in township_options
        ]
    selected_townships = st.sidebar.multiselect(
        "鄉鎮市區代碼（addr_city_cd）",
        options=township_options,
        key="filter_townships",
    )

    views = apply_area_filter(
        data,
        selected_counties=selected_counties,
        selected_townships=selected_townships,
    )

    tab_county, tab_township, tab_demand, tab_risk, tab_quality = st.tabs(
        [
            "縣市總覽",
            "鄉鎮市區家戶輪廓",
            "服務需求代理指標",
            "營運風險暴露",
            "資料品質摘要與限制",
        ]
    )

    with tab_county:
        st.subheader("縣市總覽 — 家戶輪廓（mart_county_household_profile）")
        if views.selected_townships and not views.selected_counties:
            st.caption(
                "已顯示所選鄉鎮市區所屬之上層縣市總覽"
                "（維持 Gold 縣市層級預先彙整結果，不於展示層重算）。"
            )
        sort_spec, ascending = _render_sort_controls(
            COUNTY_HOUSEHOLD_PROFILE_MART,
            metric_key="sort_county_metric",
            order_key="sort_county_order",
        )
        sorted_county = sort_by_single_metric(
            views.county_household_profile,
            COUNTY_HOUSEHOLD_PROFILE_MART,
            sort_spec.column,
            ascending=ascending,
        )
        _render_household_profile_chart(
            sorted_county, area_col="coun_cd", area_label="縣市（coun_cd）"
        )
        st.dataframe(
            build_county_household_display(sorted_county),
            width="stretch",
            hide_index=True,
        )
        _render_csv_download(
            sorted_county,
            mart_name=COUNTY_HOUSEHOLD_PROFILE_MART,
            metadata=data.metadata,
            button_label="匯出縣市總覽聚合 CSV",
            key="download_county_csv",
        )

    with tab_township:
        st.subheader("鄉鎮市區明細 — 家戶輪廓（mart_township_household_profile）")
        sort_spec, ascending = _render_sort_controls(
            TOWNSHIP_HOUSEHOLD_PROFILE_MART,
            metric_key="sort_township_profile_metric",
            order_key="sort_township_profile_order",
        )
        sorted_township = sort_by_single_metric(
            views.township_household_profile,
            TOWNSHIP_HOUSEHOLD_PROFILE_MART,
            sort_spec.column,
            ascending=ascending,
        )
        _render_household_profile_chart(
            sorted_township, area_col="addr_city_cd", area_label="鄉鎮市區（addr_city_cd）"
        )
        st.dataframe(
            build_township_household_display(sorted_township),
            width="stretch",
            hide_index=True,
        )
        _render_csv_download(
            sorted_township,
            mart_name=TOWNSHIP_HOUSEHOLD_PROFILE_MART,
            metadata=data.metadata,
            button_label="匯出鄉鎮市區家戶輪廓聚合 CSV",
            key="download_township_profile_csv",
        )

    with tab_demand:
        st.subheader("鄉鎮市區明細 — 服務需求代理指標（mart_township_service_demand_proxy）")
        st.caption(
            "以家庭型態、年齡區間與戶籍所在建物屬性推估之區域背景代理指標，非實際消費或銷售預測；"
            "每個比率均並列顯示有效母數，排序僅依單一透明指標且無綜合分數。"
        )
        sort_spec, ascending = _render_sort_controls(
            TOWNSHIP_SERVICE_DEMAND_PROXY_MART,
            metric_key="sort_demand_metric",
            order_key="sort_demand_order",
        )
        sorted_demand = sort_by_single_metric(
            views.township_service_demand_proxy,
            TOWNSHIP_SERVICE_DEMAND_PROXY_MART,
            sort_spec.column,
            ascending=ascending,
        )
        _render_service_demand_charts(sorted_demand, sort_spec)
        st.dataframe(
            build_service_demand_display(sorted_demand),
            width="stretch",
            hide_index=True,
        )
        _render_csv_download(
            sorted_demand,
            mart_name=TOWNSHIP_SERVICE_DEMAND_PROXY_MART,
            metadata=data.metadata,
            button_label="匯出服務需求代理指標聚合 CSV",
            key="download_demand_csv",
        )

    with tab_risk:
        st.subheader("鄉鎮市區明細 — 營運風險暴露（mart_township_operational_risk_exposure）")
        st.caption(
            "彙整模擬家戶之戶籍所在建物屬性落入活動斷層帶、土壤液化潛勢區與順逆向坡標記之聚合比率，"
            "不表示災害發生機率或預期損失；NULL 與官方未知代碼不進入有效母數，無綜合分數。"
        )
        sort_spec, ascending = _render_sort_controls(
            TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
            metric_key="sort_risk_metric",
            order_key="sort_risk_order",
        )
        sorted_risk = sort_by_single_metric(
            views.township_operational_risk_exposure,
            TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
            sort_spec.column,
            ascending=ascending,
        )
        _render_operational_risk_chart(sorted_risk)
        st.dataframe(
            build_operational_risk_display(sorted_risk),
            width="stretch",
            hide_index=True,
        )
        _render_csv_download(
            sorted_risk,
            mart_name=TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
            metadata=data.metadata,
            button_label="匯出營運風險暴露聚合 CSV",
            key="download_risk_csv",
        )

    with tab_quality:
        st.subheader("資料品質摘要與限制（mart_data_quality_summary）")
        st.caption(
            "顯示目前合格版本最新一次品質閘門評估之各規則檢查筆數（有效母數）、失敗筆數、隔離紀錄數與已知限制；"
            "不包含個別模擬人口或模擬家戶隔離列。"
        )
        sort_spec, ascending = _render_sort_controls(
            DATA_QUALITY_SUMMARY_MART,
            metric_key="sort_quality_metric",
            order_key="sort_quality_order",
        )
        sorted_quality = sort_by_single_metric(
            data.data_quality_summary,
            DATA_QUALITY_SUMMARY_MART,
            sort_spec.column,
            ascending=ascending,
        )
        st.dataframe(
            build_quality_summary_display(sorted_quality),
            width="stretch",
            hide_index=True,
        )
        _render_csv_download(
            sorted_quality,
            mart_name=DATA_QUALITY_SUMMARY_MART,
            metadata=data.metadata,
            button_label="匯出資料品質摘要聚合 CSV",
            key="download_quality_csv",
        )


def main() -> None:
    render_dashboard()


if __name__ == "__main__":
    main()
