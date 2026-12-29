{{
    config(
        materialized='table',
        tags=['commercial_mart', 'gold_mart'],
        meta={'mart_domain': 'commercial'}
    )
}}

-- 營運風險暴露商業 Gold mart：
-- 依有效鄉鎮市區彙整戶籍所在建物之活動斷層帶、土壤液化潛勢區與順逆向坡標記聚合比率。
-- 僅反映環境暴露標記之聚合結果，不表示災害發生機率或預期損失，亦不產生任何綜合選址分數。
WITH area_units AS (
    SELECT
        snapshot_id,
        data_version,
        reference_date,
        coun_cd,
        addr_city_cd
    FROM {{ ref('stg_silver_area_units') }}
),
valid_area_households AS (
    SELECT
        snapshot_id,
        addr_city_cd,
        is_in_active_fault,
        is_in_lique_faction,
        is_in_dip_slope,
        is_valid_active_fault,
        is_valid_liquefaction,
        is_valid_dip_slope
    FROM {{ ref('stg_silver_households') }}
    WHERE is_valid_area_unit
),
township_risk AS (
    SELECT
        snapshot_id,
        addr_city_cd,
        COUNT(*) AS total_household_count,
        COUNT(*) FILTER (WHERE is_valid_active_fault AND is_in_active_fault = '1')
            AS active_fault_exposed_household_count,
        COUNT(*) FILTER (WHERE is_valid_active_fault)
            AS active_fault_valid_household_count,
        COUNT(*) FILTER (WHERE NOT is_valid_active_fault)
            AS active_fault_missing_household_count,
        COUNT(*) FILTER (
            WHERE is_valid_liquefaction AND is_in_lique_faction IN ('1', '2', '3')
        ) AS liquefaction_exposed_household_count,
        COUNT(*) FILTER (WHERE is_valid_liquefaction AND is_in_lique_faction = '1')
            AS liquefaction_low_household_count,
        COUNT(*) FILTER (WHERE is_valid_liquefaction AND is_in_lique_faction = '2')
            AS liquefaction_medium_household_count,
        COUNT(*) FILTER (WHERE is_valid_liquefaction AND is_in_lique_faction = '3')
            AS liquefaction_high_household_count,
        COUNT(*) FILTER (WHERE is_valid_liquefaction)
            AS liquefaction_valid_household_count,
        COUNT(*) FILTER (WHERE NOT is_valid_liquefaction)
            AS liquefaction_missing_household_count,
        COUNT(*) FILTER (WHERE is_valid_dip_slope AND is_in_dip_slope = '1')
            AS dip_slope_exposed_household_count,
        COUNT(*) FILTER (WHERE is_valid_dip_slope)
            AS dip_slope_valid_household_count,
        COUNT(*) FILTER (WHERE NOT is_valid_dip_slope)
            AS dip_slope_missing_household_count
    FROM valid_area_households
    GROUP BY snapshot_id, addr_city_cd
)
SELECT
    a.snapshot_id,
    a.data_version,
    a.reference_date,
    a.coun_cd,
    a.addr_city_cd,
    CAST(COALESCE(r.total_household_count, 0) AS BIGINT) AS total_household_count,
    CAST(COALESCE(r.active_fault_exposed_household_count, 0) AS BIGINT)
        AS active_fault_exposed_household_count,
    CAST(COALESCE(r.active_fault_valid_household_count, 0) AS BIGINT)
        AS active_fault_valid_household_count,
    CAST(COALESCE(r.active_fault_missing_household_count, 0) AS BIGINT)
        AS active_fault_missing_household_count,
    {{ safe_ratio(
        'COALESCE(r.active_fault_exposed_household_count, 0)',
        'COALESCE(r.active_fault_valid_household_count, 0)'
    ) }} AS active_fault_exposure_ratio,
    CAST(COALESCE(r.liquefaction_exposed_household_count, 0) AS BIGINT)
        AS liquefaction_exposed_household_count,
    CAST(COALESCE(r.liquefaction_low_household_count, 0) AS BIGINT)
        AS liquefaction_low_household_count,
    CAST(COALESCE(r.liquefaction_medium_household_count, 0) AS BIGINT)
        AS liquefaction_medium_household_count,
    CAST(COALESCE(r.liquefaction_high_household_count, 0) AS BIGINT)
        AS liquefaction_high_household_count,
    CAST(COALESCE(r.liquefaction_valid_household_count, 0) AS BIGINT)
        AS liquefaction_valid_household_count,
    CAST(COALESCE(r.liquefaction_missing_household_count, 0) AS BIGINT)
        AS liquefaction_missing_household_count,
    {{ safe_ratio(
        'COALESCE(r.liquefaction_exposed_household_count, 0)',
        'COALESCE(r.liquefaction_valid_household_count, 0)'
    ) }} AS liquefaction_exposure_ratio,
    {{ safe_ratio(
        'COALESCE(r.liquefaction_low_household_count, 0)',
        'COALESCE(r.liquefaction_valid_household_count, 0)'
    ) }} AS liquefaction_low_ratio,
    {{ safe_ratio(
        'COALESCE(r.liquefaction_medium_household_count, 0)',
        'COALESCE(r.liquefaction_valid_household_count, 0)'
    ) }} AS liquefaction_medium_ratio,
    {{ safe_ratio(
        'COALESCE(r.liquefaction_high_household_count, 0)',
        'COALESCE(r.liquefaction_valid_household_count, 0)'
    ) }} AS liquefaction_high_ratio,
    CAST(COALESCE(r.dip_slope_exposed_household_count, 0) AS BIGINT)
        AS dip_slope_exposed_household_count,
    CAST(COALESCE(r.dip_slope_valid_household_count, 0) AS BIGINT)
        AS dip_slope_valid_household_count,
    CAST(COALESCE(r.dip_slope_missing_household_count, 0) AS BIGINT)
        AS dip_slope_missing_household_count,
    {{ safe_ratio(
        'COALESCE(r.dip_slope_exposed_household_count, 0)',
        'COALESCE(r.dip_slope_valid_household_count, 0)'
    ) }} AS dip_slope_exposure_ratio
FROM area_units AS a
LEFT JOIN township_risk AS r
    ON a.snapshot_id = r.snapshot_id
   AND a.addr_city_cd = r.addr_city_cd
ORDER BY a.addr_city_cd ASC
