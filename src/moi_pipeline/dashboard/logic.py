"""展示層純資料檢視邏輯：區域篩選、比率有效母數配對、單一指標排序與聚合匯出。

本模組僅處理已由 Gold mart 預先聚合的資料表：
- 不定義或重算商業指標，不執行資料清洗，不存取資料庫；
- 每個比率均強制配對對應之分子、有效母數與缺值數；
- 排序僅接受單一透明 Gold 欄位，不產生任何綜合分數；
- 匯出僅限已聚合 Gold 結果並附上來源與模擬資料限制標示。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import pandas as pd

from moi_pipeline.dashboard.store import (
    COUNTY_HOUSEHOLD_PROFILE_MART,
    DATA_QUALITY_SUMMARY_MART,
    TOWNSHIP_HOUSEHOLD_PROFILE_MART,
    TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
    TOWNSHIP_SERVICE_DEMAND_PROXY_MART,
    PublishedDashboardData,
    ReleaseMetadata,
    is_composite_score_column,
    validate_mart_dataframe_columns,
)

SOURCE_ATTRIBUTION_TEXT = (
    "資料來源：內政部社會經濟資料服務平台（已加工聚合；"
    "模擬資料不代表真實母體或實際商業結果）"
)

STATIC_DATA_LIMITATIONS: tuple[str, ...] = (
    "資料來源與加工標示：本產品源自內政部社會經濟資料服務平台"
    "「112 年人＋建物＋地理資訊模擬資料」，經批次管線加工彙整為區域洞察資料產品。",
    "模擬資料限制：僅供展示資料工程方法與區域背景比較，不代表真實臺灣人口、即時市場資料、"
    "實際消費或銷售預測；服務需求代理指標為替代量測，營運風險暴露不表示災害發生機率或預期損失。",
    "粒度與模型界線：區域單元以鄉鎮市區代碼為主（縣市供總覽），不等同門市商圈或實際服務半徑；"
    "屋齡、面積、用途、建材與環境標記為附著於模擬家戶之戶籍所在建物屬性，"
    "來源無建物唯一識別碼，不得推論為唯一建物數。",
    "治理與缺值原則：商業資料市集排除敏感身分屬性（原住民身分、身心障礙、低收入身分）；"
    "排序僅針對單一透明指標，不提供綜合分數；NULL、未知代碼與 QUARANTINE 隔離值退出對應有效母數，"
    "絕不自動猜測改值。",
)

# 已知標準縣市代碼對照（仍一律保留含前導零之原始代碼，未知代碼原樣顯示）。
COUNTY_NAME_MAP: dict[str, str] = {
    "63000": "臺北市",
    "64000": "高雄市",
    "65000": "新北市",
    "66000": "臺中市",
    "67000": "臺南市",
    "68000": "桃園市",
    "10002": "宜蘭縣",
    "10004": "新竹縣",
    "10005": "苗栗縣",
    "10007": "彰化縣",
    "10008": "南投縣",
    "10009": "雲林縣",
    "10010": "嘉義縣",
    "10013": "屏東縣",
    "10014": "臺東縣",
    "10015": "花蓮縣",
    "10016": "澎湖縣",
    "10017": "基隆市",
    "10018": "新竹市",
    "10020": "嘉義市",
    "09007": "連江縣",
    "09020": "金門縣",
}

HOUSEHOLD_TYPE_LABELS: dict[str, str] = {
    "1": "1（單人戶）",
    "2": "2（夫婦戶）",
    "3": "3（單親戶）",
    "4": "4（核心戶）",
    "5": "5（祖孫戶）",
    "6": "6（三代戶）",
    "7": "7（其他戶）",
}

PURPOSE_GROUP_LABELS: dict[str, str] = {
    "A": "A（住家用）",
    "F": "F（住商用）",
    "G": "G（代碼 G）",
    "L": "L（代碼 L）",
    "Q": "Q（代碼 Q）",
}

MATERIALS_GROUP_LABELS: dict[str, str] = {
    "A": "A（鋼骨／鋼筋混凝土造）",
    "B": "B（磚造）",
    "C": "C（代碼 C）",
    "D": "D（代碼 D）",
}


def format_county_label(code: str) -> str:
    name = COUNTY_NAME_MAP.get(code)
    return f"{code}（{name}）" if name else code


def format_household_type_label(code: str) -> str:
    return HOUSEHOLD_TYPE_LABELS.get(code, code)


def format_purpose_label(code: Any) -> str:
    if code is None or pd.isna(code):
        return "無有效母數"
    text = str(code)
    return PURPOSE_GROUP_LABELS.get(text, text)


def format_materials_label(code: Any) -> str:
    if code is None or pd.isna(code):
        return "無有效母數"
    text = str(code)
    return MATERIALS_GROUP_LABELS.get(text, text)


@dataclass(frozen=True)
class RatioColumnSpec:
    ratio_col: str
    numerator_col: str
    denominator_col: str
    missing_col: str
    label: str
    unit: str


RATIO_SPECS_BY_MART: dict[str, tuple[RatioColumnSpec, ...]] = {
    COUNTY_HOUSEHOLD_PROFILE_MART: (
        RatioColumnSpec(
            ratio_col="household_type_ratio",
            numerator_col="household_count",
            denominator_col="valid_household_count",
            missing_col="missing_household_count",
            label="家戶型態比率",
            unit="戶",
        ),
    ),
    TOWNSHIP_HOUSEHOLD_PROFILE_MART: (
        RatioColumnSpec(
            ratio_col="household_type_ratio",
            numerator_col="household_count",
            denominator_col="valid_household_count",
            missing_col="missing_household_count",
            label="家戶型態比率",
            unit="戶",
        ),
    ),
    TOWNSHIP_SERVICE_DEMAND_PROXY_MART: (
        RatioColumnSpec(
            ratio_col="single_person_household_ratio",
            numerator_col="single_person_household_count",
            denominator_col="valid_household_type_count",
            missing_col="missing_household_type_count",
            label="單人戶比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="couple_household_ratio",
            numerator_col="couple_household_count",
            denominator_col="valid_household_type_count",
            missing_col="missing_household_type_count",
            label="夫婦戶比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="nuclear_and_parent_household_ratio",
            numerator_col="nuclear_and_parent_household_count",
            denominator_col="valid_household_type_count",
            missing_col="missing_household_type_count",
            label="單親與核心戶比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="multigenerational_household_ratio",
            numerator_col="multigenerational_household_count",
            denominator_col="valid_household_type_count",
            missing_col="missing_household_type_count",
            label="祖孫與三代戶比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="other_household_type_ratio",
            numerator_col="other_household_type_count",
            denominator_col="valid_household_type_count",
            missing_col="missing_household_type_count",
            label="其他家戶型態比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="age_0_14_person_ratio",
            numerator_col="age_0_14_person_count",
            denominator_col="valid_age_person_count",
            missing_col="missing_age_person_count",
            label="0-14 歲比率",
            unit="人",
        ),
        RatioColumnSpec(
            ratio_col="age_15_24_person_ratio",
            numerator_col="age_15_24_person_count",
            denominator_col="valid_age_person_count",
            missing_col="missing_age_person_count",
            label="15-24 歲比率",
            unit="人",
        ),
        RatioColumnSpec(
            ratio_col="age_25_44_person_ratio",
            numerator_col="age_25_44_person_count",
            denominator_col="valid_age_person_count",
            missing_col="missing_age_person_count",
            label="25-44 歲比率",
            unit="人",
        ),
        RatioColumnSpec(
            ratio_col="age_45_64_person_ratio",
            numerator_col="age_45_64_person_count",
            denominator_col="valid_age_person_count",
            missing_col="missing_age_person_count",
            label="45-64 歲比率",
            unit="人",
        ),
        RatioColumnSpec(
            ratio_col="age_65_plus_person_ratio",
            numerator_col="age_65_plus_person_count",
            denominator_col="valid_age_person_count",
            missing_col="missing_age_person_count",
            label="65 歲以上比率",
            unit="人",
        ),
        RatioColumnSpec(
            ratio_col="building_age_30_plus_ratio",
            numerator_col="building_age_30_plus_household_count",
            denominator_col="valid_building_age_household_count",
            missing_col="missing_building_age_household_count",
            label="屋齡 30 年以上比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="residential_purpose_ratio",
            numerator_col="residential_purpose_household_count",
            denominator_col="valid_purpose_household_count",
            missing_col="missing_purpose_household_count",
            label="住家用比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="mixed_commercial_purpose_ratio",
            numerator_col="mixed_commercial_purpose_household_count",
            denominator_col="valid_purpose_household_count",
            missing_col="missing_purpose_household_count",
            label="住商用比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="dominant_purpose_ratio",
            numerator_col="dominant_purpose_household_count",
            denominator_col="valid_purpose_household_count",
            missing_col="missing_purpose_household_count",
            label="主要用途比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="concrete_steel_materials_ratio",
            numerator_col="concrete_steel_materials_household_count",
            denominator_col="valid_materials_household_count",
            missing_col="missing_materials_household_count",
            label="鋼骨／鋼筋混凝土造比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="brick_materials_ratio",
            numerator_col="brick_materials_household_count",
            denominator_col="valid_materials_household_count",
            missing_col="missing_materials_household_count",
            label="磚造比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="dominant_materials_ratio",
            numerator_col="dominant_materials_household_count",
            denominator_col="valid_materials_household_count",
            missing_col="missing_materials_household_count",
            label="主要建材比率",
            unit="戶",
        ),
    ),
    TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART: (
        RatioColumnSpec(
            ratio_col="active_fault_exposure_ratio",
            numerator_col="active_fault_exposed_household_count",
            denominator_col="active_fault_valid_household_count",
            missing_col="active_fault_missing_household_count",
            label="活動斷層帶暴露比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="liquefaction_exposure_ratio",
            numerator_col="liquefaction_exposed_household_count",
            denominator_col="liquefaction_valid_household_count",
            missing_col="liquefaction_missing_household_count",
            label="土壤液化潛勢區暴露比率（低／中／高合計）",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="liquefaction_low_ratio",
            numerator_col="liquefaction_low_household_count",
            denominator_col="liquefaction_valid_household_count",
            missing_col="liquefaction_missing_household_count",
            label="土壤液化低潛勢比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="liquefaction_medium_ratio",
            numerator_col="liquefaction_medium_household_count",
            denominator_col="liquefaction_valid_household_count",
            missing_col="liquefaction_missing_household_count",
            label="土壤液化中潛勢比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="liquefaction_high_ratio",
            numerator_col="liquefaction_high_household_count",
            denominator_col="liquefaction_valid_household_count",
            missing_col="liquefaction_missing_household_count",
            label="土壤液化高潛勢比率",
            unit="戶",
        ),
        RatioColumnSpec(
            ratio_col="dip_slope_exposure_ratio",
            numerator_col="dip_slope_exposed_household_count",
            denominator_col="dip_slope_valid_household_count",
            missing_col="dip_slope_missing_household_count",
            label="順逆向坡暴露比率",
            unit="戶",
        ),
    ),
    DATA_QUALITY_SUMMARY_MART: (
        RatioColumnSpec(
            ratio_col="failure_ratio",
            numerator_col="failed_count",
            denominator_col="checked_count",
            missing_col="missing_count",
            label="規則觸發／失敗比率",
            unit="筆",
        ),
    ),
}


@dataclass(frozen=True)
class SortMetricSpec:
    column: str
    label: str
    denominator_col: str | None = None
    numerator_col: str | None = None
    missing_col: str | None = None
    is_ratio: bool = False
    unit: str = "戶"


def _ratio_sort_spec(mart_name: str, ratio_col: str) -> SortMetricSpec:
    for spec in RATIO_SPECS_BY_MART[mart_name]:
        if spec.ratio_col == ratio_col:
            return SortMetricSpec(
                column=spec.ratio_col,
                label=spec.label,
                denominator_col=spec.denominator_col,
                numerator_col=spec.numerator_col,
                missing_col=spec.missing_col,
                is_ratio=True,
                unit=spec.unit,
            )
    raise KeyError(f"找不到 {mart_name} 的比率定義：{ratio_col}")


SORTABLE_METRICS_BY_MART: dict[str, tuple[SortMetricSpec, ...]] = {
    COUNTY_HOUSEHOLD_PROFILE_MART: (
        _ratio_sort_spec(COUNTY_HOUSEHOLD_PROFILE_MART, "household_type_ratio"),
        SortMetricSpec(
            column="household_count",
            label="該型態模擬家戶數（分子）",
            denominator_col="valid_household_count",
            unit="戶",
        ),
        SortMetricSpec(
            column="valid_household_count",
            label="家戶型態有效母數",
            unit="戶",
        ),
        SortMetricSpec(
            column="total_household_count",
            label="縣市模擬家戶總數",
            unit="戶",
        ),
        SortMetricSpec(column="coun_cd", label="縣市代碼", unit=""),
    ),
    TOWNSHIP_HOUSEHOLD_PROFILE_MART: (
        _ratio_sort_spec(TOWNSHIP_HOUSEHOLD_PROFILE_MART, "household_type_ratio"),
        SortMetricSpec(
            column="household_count",
            label="該型態模擬家戶數（分子）",
            denominator_col="valid_household_count",
            unit="戶",
        ),
        SortMetricSpec(
            column="valid_household_count",
            label="家戶型態有效母數",
            unit="戶",
        ),
        SortMetricSpec(
            column="total_household_count",
            label="鄉鎮市區模擬家戶總數",
            unit="戶",
        ),
        SortMetricSpec(column="addr_city_cd", label="鄉鎮市區代碼", unit=""),
    ),
    TOWNSHIP_SERVICE_DEMAND_PROXY_MART: (
        _ratio_sort_spec(
            TOWNSHIP_SERVICE_DEMAND_PROXY_MART, "single_person_household_ratio"
        ),
        _ratio_sort_spec(TOWNSHIP_SERVICE_DEMAND_PROXY_MART, "couple_household_ratio"),
        _ratio_sort_spec(
            TOWNSHIP_SERVICE_DEMAND_PROXY_MART, "nuclear_and_parent_household_ratio"
        ),
        _ratio_sort_spec(
            TOWNSHIP_SERVICE_DEMAND_PROXY_MART, "multigenerational_household_ratio"
        ),
        _ratio_sort_spec(TOWNSHIP_SERVICE_DEMAND_PROXY_MART, "age_0_14_person_ratio"),
        _ratio_sort_spec(TOWNSHIP_SERVICE_DEMAND_PROXY_MART, "age_15_24_person_ratio"),
        _ratio_sort_spec(TOWNSHIP_SERVICE_DEMAND_PROXY_MART, "age_25_44_person_ratio"),
        _ratio_sort_spec(TOWNSHIP_SERVICE_DEMAND_PROXY_MART, "age_45_64_person_ratio"),
        _ratio_sort_spec(TOWNSHIP_SERVICE_DEMAND_PROXY_MART, "age_65_plus_person_ratio"),
        _ratio_sort_spec(TOWNSHIP_SERVICE_DEMAND_PROXY_MART, "building_age_30_plus_ratio"),
        SortMetricSpec(
            column="avg_building_age_years",
            label="平均屋齡（年）",
            denominator_col="valid_building_age_household_count",
            missing_col="missing_building_age_household_count",
            unit="戶",
        ),
        SortMetricSpec(
            column="avg_building_area",
            label="平均建物面積（來源原始單位）",
            denominator_col="valid_building_area_household_count",
            missing_col="missing_building_area_household_count",
            unit="戶",
        ),
        _ratio_sort_spec(TOWNSHIP_SERVICE_DEMAND_PROXY_MART, "residential_purpose_ratio"),
        _ratio_sort_spec(
            TOWNSHIP_SERVICE_DEMAND_PROXY_MART, "mixed_commercial_purpose_ratio"
        ),
        _ratio_sort_spec(
            TOWNSHIP_SERVICE_DEMAND_PROXY_MART, "concrete_steel_materials_ratio"
        ),
        SortMetricSpec(column="total_household_count", label="模擬家戶總數", unit="戶"),
        SortMetricSpec(column="total_person_count", label="模擬人口總數", unit="人"),
        SortMetricSpec(column="addr_city_cd", label="鄉鎮市區代碼", unit=""),
    ),
    TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART: (
        _ratio_sort_spec(
            TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART, "active_fault_exposure_ratio"
        ),
        _ratio_sort_spec(
            TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART, "liquefaction_exposure_ratio"
        ),
        _ratio_sort_spec(
            TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART, "liquefaction_high_ratio"
        ),
        _ratio_sort_spec(
            TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART, "liquefaction_medium_ratio"
        ),
        _ratio_sort_spec(
            TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART, "liquefaction_low_ratio"
        ),
        _ratio_sort_spec(
            TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART, "dip_slope_exposure_ratio"
        ),
        SortMetricSpec(column="total_household_count", label="模擬家戶總數", unit="戶"),
        SortMetricSpec(column="addr_city_cd", label="鄉鎮市區代碼", unit=""),
    ),
    DATA_QUALITY_SUMMARY_MART: (
        _ratio_sort_spec(DATA_QUALITY_SUMMARY_MART, "failure_ratio"),
        SortMetricSpec(
            column="failed_count",
            label="失敗／觸發筆數（分子）",
            denominator_col="checked_count",
            unit="筆",
        ),
        SortMetricSpec(
            column="checked_count",
            label="規則有效母數（檢核筆數）",
            unit="筆",
        ),
        SortMetricSpec(
            column="quarantine_record_count",
            label="欄位級隔離紀錄數",
            unit="筆",
        ),
        SortMetricSpec(column="rule_id", label="規則代碼", unit=""),
    ),
}

_TIE_BREAKERS_BY_MART: dict[str, tuple[str, ...]] = {
    COUNTY_HOUSEHOLD_PROFILE_MART: ("coun_cd", "household_type_cd"),
    TOWNSHIP_HOUSEHOLD_PROFILE_MART: ("addr_city_cd", "household_type_cd"),
    TOWNSHIP_SERVICE_DEMAND_PROXY_MART: ("addr_city_cd",),
    TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART: ("addr_city_cd",),
    DATA_QUALITY_SUMMARY_MART: ("rule_id",),
}


@dataclass(frozen=True)
class FilteredDashboardViews:
    selected_counties: tuple[str, ...]
    selected_townships: tuple[str, ...]
    county_household_profile: pd.DataFrame
    township_household_profile: pd.DataFrame
    township_service_demand_proxy: pd.DataFrame
    township_operational_risk_exposure: pd.DataFrame


def available_county_codes(data: PublishedDashboardData) -> list[str]:
    """取得目前合格版本的所有有效縣市代碼（保留前導零並依代碼排序）。"""
    codes: set[str] = set()
    for df in (
        data.county_household_profile,
        data.township_service_demand_proxy,
        data.township_operational_risk_exposure,
    ):
        if "coun_cd" in df.columns and not df.empty:
            codes.update(str(v) for v in df["coun_cd"].dropna().unique())
    return sorted(codes)


def available_township_codes(
    data: PublishedDashboardData,
    selected_counties: Sequence[str] = (),
) -> list[str]:
    """依已選縣市取得可選的鄉鎮市區代碼清單（保留前導零）。"""
    county_set = {str(c) for c in selected_counties}
    codes: set[str] = set()
    for df in (
        data.township_service_demand_proxy,
        data.township_operational_risk_exposure,
        data.township_household_profile,
    ):
        if df.empty or "addr_city_cd" not in df.columns:
            continue
        subset = df
        if county_set and "coun_cd" in df.columns:
            subset = df[df["coun_cd"].astype(str).isin(county_set)]
        codes.update(str(v) for v in subset["addr_city_cd"].dropna().unique())
    return sorted(codes)


def apply_area_filter(
    data: PublishedDashboardData,
    *,
    selected_counties: Sequence[str] = (),
    selected_townships: Sequence[str] = (),
) -> FilteredDashboardViews:
    """純列篩選各 Gold mart；不重算任何商業指標。"""
    county_list = tuple(sorted({str(c) for c in selected_counties}))
    valid_townships = set(available_township_codes(data, county_list))
    township_list = tuple(
        sorted(str(t) for t in selected_townships if str(t) in valid_townships)
    )

    def _filter_township_df(df: pd.DataFrame) -> pd.DataFrame:
        out = df
        if county_list and "coun_cd" in out.columns:
            out = out[out["coun_cd"].astype(str).isin(county_list)]
        if township_list and "addr_city_cd" in out.columns:
            out = out[out["addr_city_cd"].astype(str).isin(township_list)]
        return out.reset_index(drop=True)

    township_profile = _filter_township_df(data.township_household_profile)
    service_demand = _filter_township_df(data.township_service_demand_proxy)
    risk_exposure = _filter_township_df(data.township_operational_risk_exposure)

    county_df = data.county_household_profile
    if county_list:
        county_df = county_df[county_df["coun_cd"].astype(str).isin(county_list)]
    elif township_list:
        parent_counties = set(service_demand["coun_cd"].astype(str).unique()) | set(
            risk_exposure["coun_cd"].astype(str).unique()
        )
        county_df = county_df[county_df["coun_cd"].astype(str).isin(parent_counties)]

    return FilteredDashboardViews(
        selected_counties=county_list,
        selected_townships=township_list,
        county_household_profile=county_df.reset_index(drop=True),
        township_household_profile=township_profile,
        township_service_demand_proxy=service_demand,
        township_operational_risk_exposure=risk_exposure,
    )


def format_ratio_with_denominator(
    ratio: Any,
    numerator: Any,
    denominator: Any,
    *,
    unit: str = "戶",
) -> str:
    """將單一比率與其對應分子、有效母數合併為明確文字；有效母數為 0 時標示無有效母數。"""
    if denominator is None or pd.isna(denominator) or int(denominator) <= 0:
        return f"無有效母數（0 {unit}）"
    if ratio is None or pd.isna(ratio):
        return f"無有效母數（0 {unit}）"
    num_int = 0 if (numerator is None or pd.isna(numerator)) else int(numerator)
    denom_int = int(denominator)
    return f"{float(ratio) * 100:.1f}%（{num_int:,} / {denom_int:,} {unit}）"


def sort_by_single_metric(
    df: pd.DataFrame,
    mart_name: str,
    metric_col: str,
    *,
    ascending: bool = False,
) -> pd.DataFrame:
    """僅依使用者明確選擇的單一透明 Gold 欄位排序（NULL 固定置底），不產生綜合分數。"""
    if mart_name not in SORTABLE_METRICS_BY_MART:
        raise ValueError(f"不支援的 Gold mart 排序目標：{mart_name!r}")
    allowed_cols = {spec.column for spec in SORTABLE_METRICS_BY_MART[mart_name]}
    if is_composite_score_column(metric_col) or metric_col not in allowed_cols:
        raise ValueError(
            f"排序指標 '{metric_col}' 不在 '{mart_name}' 允許的單一透明指標清單中。"
        )
    if metric_col not in df.columns:
        raise KeyError(f"Gold mart '{mart_name}' 缺少排序欄位 '{metric_col}'。")
    if df.empty:
        return df.copy()

    tie_breakers = [
        col
        for col in _TIE_BREAKERS_BY_MART.get(mart_name, ())
        if col != metric_col and col in df.columns
    ]
    by_cols = [metric_col, *tie_breakers]
    asc_flags = [ascending, *([True] * len(tie_breakers))]
    return df.sort_values(
        by=by_cols,
        ascending=asc_flags,
        na_position="last",
        kind="mergesort",
    ).reset_index(drop=True)


def build_known_limitations(quality_summary_df: pd.DataFrame) -> tuple[str, ...]:
    """從目前合格版本的 mart_data_quality_summary 擷取需揭露之已知資料限制與隔離異常。"""
    if quality_summary_df.empty or "is_known_limitation" not in quality_summary_df.columns:
        return ()
    flagged = quality_summary_df[quality_summary_df["is_known_limitation"].astype(bool)]
    items: list[str] = []
    for _, row in flagged.iterrows():
        ratio_text = format_ratio_with_denominator(
            row.get("failure_ratio"),
            row.get("failed_count"),
            row.get("checked_count"),
            unit="筆",
        )
        items.append(
            f"[{row['severity']}] {row['rule_id']}（欄位：{row['affected_column']}，"
            f"觸發／有效母數：{ratio_text}）— {row['description']}"
        )
    return tuple(items)


def export_aggregated_csv(
    df: pd.DataFrame,
    mart_name: str,
    metadata: ReleaseMetadata,
) -> bytes:
    """匯出已聚合 Gold 結果為 UTF-8 BOM CSV，禁止任何個別模擬人口／家戶列或敏感欄位。"""
    validate_mart_dataframe_columns(mart_name, df)

    export_df = df.copy()
    export_df["release_id"] = metadata.release_id
    export_df["source_attribution"] = SOURCE_ATTRIBUTION_TEXT
    return export_df.to_csv(index=False).encode("utf-8-sig")



def format_number_or_na(value: Any, *, decimals: int = 1, suffix: str = "") -> str:
    """格式化平均／中位數；無有效母數（NULL）時顯示無有效母數。"""
    if value is None or pd.isna(value):
        return "無有效母數"
    return f"{float(value):.{decimals}f}{suffix}"


def _format_ratio_series(
    df: pd.DataFrame,
    ratio_col: str,
    numerator_col: str,
    denominator_col: str,
    *,
    unit: str,
) -> list[str]:
    return [
        format_ratio_with_denominator(r, n, d, unit=unit)
        for r, n, d in zip(
            df[ratio_col],
            df[numerator_col],
            df[denominator_col],
            strict=True,
        )
    ]


def build_county_household_display(df: pd.DataFrame) -> pd.DataFrame:
    """建立縣市家戶輪廓展示表，每個比率皆並列顯示分子、有效母數與缺值數。"""
    if df.empty:
        return pd.DataFrame(
            columns=[
                "縣市代碼",
                "縣市名稱",
                "納入鄉鎮市區數",
                "家戶型態",
                "家戶型態比率（分子 / 有效母數）",
                "分子（該型態家戶數）",
                "有效母數（有效型態家戶數）",
                "缺值數",
                "模擬家戶總數",
            ]
        )
    return pd.DataFrame(
        {
            "縣市代碼": df["coun_cd"].astype(str),
            "縣市名稱": [format_county_label(str(c)) for c in df["coun_cd"]],
            "納入鄉鎮市區數": df["township_count"].astype(int),
            "家戶型態": [format_household_type_label(str(t)) for t in df["household_type_cd"]],
            "家戶型態比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "household_type_ratio",
                "household_count",
                "valid_household_count",
                unit="戶",
            ),
            "分子（該型態家戶數）": df["household_count"].astype(int),
            "有效母數（有效型態家戶數）": df["valid_household_count"].astype(int),
            "缺值數": df["missing_household_count"].astype(int),
            "模擬家戶總數": df["total_household_count"].astype(int),
        }
    )


def build_township_household_display(df: pd.DataFrame) -> pd.DataFrame:
    """建立鄉鎮市區家戶輪廓明細展示表，每個比率皆並列顯示分子與有效母數。"""
    if df.empty:
        return pd.DataFrame(
            columns=[
                "縣市代碼",
                "鄉鎮市區代碼",
                "家戶型態",
                "家戶型態比率（分子 / 有效母數）",
                "分子（該型態家戶數）",
                "有效母數（有效型態家戶數）",
                "缺值數",
                "模擬家戶總數",
            ]
        )
    return pd.DataFrame(
        {
            "縣市代碼": df["coun_cd"].astype(str),
            "鄉鎮市區代碼": df["addr_city_cd"].astype(str),
            "家戶型態": [format_household_type_label(str(t)) for t in df["household_type_cd"]],
            "家戶型態比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "household_type_ratio",
                "household_count",
                "valid_household_count",
                unit="戶",
            ),
            "分子（該型態家戶數）": df["household_count"].astype(int),
            "有效母數（有效型態家戶數）": df["valid_household_count"].astype(int),
            "缺值數": df["missing_household_count"].astype(int),
            "模擬家戶總數": df["total_household_count"].astype(int),
        }
    )


def build_service_demand_display(df: pd.DataFrame) -> pd.DataFrame:
    """建立鄉鎮市區服務需求代理指標展示表，所有比率皆配對對應有效母數。"""
    if df.empty:
        return pd.DataFrame(
            columns=[
                "縣市代碼",
                "鄉鎮市區代碼",
                "模擬家戶總數",
                "模擬人口總數",
                "家庭型態有效母數（戶）",
                "年齡有效母數（人）",
                "屋齡有效母數（戶）",
                "面積有效母數（戶）",
                "用途有效母數（戶）",
                "建材有效母數（戶）",
            ]
        )
    return pd.DataFrame(
        {
            "縣市代碼": df["coun_cd"].astype(str),
            "鄉鎮市區代碼": df["addr_city_cd"].astype(str),
            "模擬家戶總數": df["total_household_count"].astype(int),
            "模擬人口總數": df["total_person_count"].astype(int),
            "單人戶比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "single_person_household_ratio",
                "single_person_household_count",
                "valid_household_type_count",
                unit="戶",
            ),
            "夫婦戶比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "couple_household_ratio",
                "couple_household_count",
                "valid_household_type_count",
                unit="戶",
            ),
            "單親與核心戶比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "nuclear_and_parent_household_ratio",
                "nuclear_and_parent_household_count",
                "valid_household_type_count",
                unit="戶",
            ),
            "祖孫與三代戶比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "multigenerational_household_ratio",
                "multigenerational_household_count",
                "valid_household_type_count",
                unit="戶",
            ),
            "其他家戶型態比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "other_household_type_ratio",
                "other_household_type_count",
                "valid_household_type_count",
                unit="戶",
            ),
            "家庭型態有效母數（戶）": df["valid_household_type_count"].astype(int),
            "家庭型態缺值數": df["missing_household_type_count"].astype(int),
            "0-14 歲比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "age_0_14_person_ratio",
                "age_0_14_person_count",
                "valid_age_person_count",
                unit="人",
            ),
            "15-24 歲比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "age_15_24_person_ratio",
                "age_15_24_person_count",
                "valid_age_person_count",
                unit="人",
            ),
            "25-44 歲比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "age_25_44_person_ratio",
                "age_25_44_person_count",
                "valid_age_person_count",
                unit="人",
            ),
            "45-64 歲比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "age_45_64_person_ratio",
                "age_45_64_person_count",
                "valid_age_person_count",
                unit="人",
            ),
            "65 歲以上比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "age_65_plus_person_ratio",
                "age_65_plus_person_count",
                "valid_age_person_count",
                unit="人",
            ),
            "年齡有效母數（人）": df["valid_age_person_count"].astype(int),
            "年齡缺值／隔離數": df["missing_age_person_count"].astype(int),
            "平均屋齡（年）": [
                format_number_or_na(v, decimals=1) for v in df["avg_building_age_years"]
            ],
            "屋齡中位數（年）": [
                format_number_or_na(v, decimals=1) for v in df["median_building_age_years"]
            ],
            "屋齡 30 年以上比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "building_age_30_plus_ratio",
                "building_age_30_plus_household_count",
                "valid_building_age_household_count",
                unit="戶",
            ),
            "屋齡有效母數（戶）": df["valid_building_age_household_count"].astype(int),
            "屋齡缺值／隔離數": df["missing_building_age_household_count"].astype(int),
            "平均建物面積（來源原始單位）": [
                format_number_or_na(v, decimals=2) for v in df["avg_building_area"]
            ],
            "建物面積中位數（來源原始單位）": [
                format_number_or_na(v, decimals=2) for v in df["median_building_area"]
            ],
            "面積有效母數（戶）": df["valid_building_area_household_count"].astype(int),
            "面積缺值／隔離數": df["missing_building_area_household_count"].astype(int),
            "主要用途代碼": [format_purpose_label(v) for v in df["dominant_purpose_group_cd"]],
            "主要用途比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "dominant_purpose_ratio",
                "dominant_purpose_household_count",
                "valid_purpose_household_count",
                unit="戶",
            ),
            "住家用比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "residential_purpose_ratio",
                "residential_purpose_household_count",
                "valid_purpose_household_count",
                unit="戶",
            ),
            "住商用比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "mixed_commercial_purpose_ratio",
                "mixed_commercial_purpose_household_count",
                "valid_purpose_household_count",
                unit="戶",
            ),
            "用途有效母數（戶）": df["valid_purpose_household_count"].astype(int),
            "用途缺值數": df["missing_purpose_household_count"].astype(int),
            "主要建材代碼": [
                format_materials_label(v) for v in df["dominant_materials_group_cd"]
            ],
            "主要建材比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "dominant_materials_ratio",
                "dominant_materials_household_count",
                "valid_materials_household_count",
                unit="戶",
            ),
            "鋼骨／鋼筋混凝土造比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "concrete_steel_materials_ratio",
                "concrete_steel_materials_household_count",
                "valid_materials_household_count",
                unit="戶",
            ),
            "磚造比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "brick_materials_ratio",
                "brick_materials_household_count",
                "valid_materials_household_count",
                unit="戶",
            ),
            "建材有效母數（戶）": df["valid_materials_household_count"].astype(int),
            "建材缺值數": df["missing_materials_household_count"].astype(int),
        }
    )


def build_operational_risk_display(df: pd.DataFrame) -> pd.DataFrame:
    """建立鄉鎮市區營運風險暴露展示表，所有暴露比率皆配對對應有效母數與缺值數。"""
    if df.empty:
        return pd.DataFrame(
            columns=[
                "縣市代碼",
                "鄉鎮市區代碼",
                "模擬家戶總數",
                "活動斷層帶暴露比率（分子 / 有效母數）",
                "斷層有效母數（戶）",
                "土壤液化潛勢區暴露比率（分子 / 有效母數）",
                "液化有效母數（戶）",
                "順逆向坡暴露比率（分子 / 有效母數）",
                "順逆向坡有效母數（戶）",
            ]
        )
    return pd.DataFrame(
        {
            "縣市代碼": df["coun_cd"].astype(str),
            "鄉鎮市區代碼": df["addr_city_cd"].astype(str),
            "模擬家戶總數": df["total_household_count"].astype(int),
            "活動斷層帶暴露比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "active_fault_exposure_ratio",
                "active_fault_exposed_household_count",
                "active_fault_valid_household_count",
                unit="戶",
            ),
            "斷層有效母數（戶）": df["active_fault_valid_household_count"].astype(int),
            "斷層缺值數": df["active_fault_missing_household_count"].astype(int),
            "土壤液化潛勢區暴露比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "liquefaction_exposure_ratio",
                "liquefaction_exposed_household_count",
                "liquefaction_valid_household_count",
                unit="戶",
            ),
            "液化高潛勢比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "liquefaction_high_ratio",
                "liquefaction_high_household_count",
                "liquefaction_valid_household_count",
                unit="戶",
            ),
            "液化中潛勢比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "liquefaction_medium_ratio",
                "liquefaction_medium_household_count",
                "liquefaction_valid_household_count",
                unit="戶",
            ),
            "液化低潛勢比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "liquefaction_low_ratio",
                "liquefaction_low_household_count",
                "liquefaction_valid_household_count",
                unit="戶",
            ),
            "液化有效母數（戶）": df["liquefaction_valid_household_count"].astype(int),
            "液化缺值數": df["liquefaction_missing_household_count"].astype(int),
            "順逆向坡暴露比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "dip_slope_exposure_ratio",
                "dip_slope_exposed_household_count",
                "dip_slope_valid_household_count",
                unit="戶",
            ),
            "順逆向坡有效母數（戶）": df["dip_slope_valid_household_count"].astype(int),
            "順逆向坡缺值數": df["dip_slope_missing_household_count"].astype(int),
        }
    )


def build_quality_summary_display(df: pd.DataFrame) -> pd.DataFrame:
    """建立資料品質摘要展示表，每條規則皆顯示觸發比率、有效母數與隔離筆數。"""
    if df.empty:
        return pd.DataFrame(
            columns=[
                "嚴重度",
                "規則代碼",
                "檢核對象",
                "受影響欄位",
                "觸發／失敗比率（分子 / 有效母數）",
                "失敗筆數（分子）",
                "有效母數（檢核筆數）",
                "缺值／未納入數",
                "對象總筆數",
                "隔離紀錄數",
                "已知限制",
                "規則說明",
            ]
        )
    return pd.DataFrame(
        {
            "嚴重度": df["severity"].astype(str),
            "規則代碼": df["rule_id"].astype(str),
            "檢核對象": df["entity"].astype(str),
            "受影響欄位": df["affected_column"].astype(str),
            "觸發／失敗比率（分子 / 有效母數）": _format_ratio_series(
                df,
                "failure_ratio",
                "failed_count",
                "checked_count",
                unit="筆",
            ),
            "失敗筆數（分子）": df["failed_count"].astype(int),
            "有效母數（檢核筆數）": df["checked_count"].astype(int),
            "缺值／未納入數": df["missing_count"].astype(int),
            "對象總筆數": df["scope_total_count"].astype(int),
            "隔離紀錄數": df["quarantine_record_count"].astype(int),
            "已知限制": [
                "是" if bool(v) else "否" for v in df["is_known_limitation"]
            ],
            "規則說明": df["description"].astype(str),
        }
    )
