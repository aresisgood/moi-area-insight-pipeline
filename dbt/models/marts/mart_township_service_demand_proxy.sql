{{
    config(
        materialized='table',
        tags=['commercial_mart', 'gold_mart'],
        meta={'mart_domain': 'commercial'}
    )
}}

-- 服務需求代理指標商業 Gold mart：
-- 依有效鄉鎮市區彙整家庭型態、年齡區間與住宅概況（屋齡、面積、用途、建材摘要）。
-- 僅作為區域背景之代理量測，不是消費需求或銷售預測，亦不產生任何綜合選址分數；
-- 受 QUARANTINE 隔離的欄位（birthday_date、b_age、b_area）僅退出對應指標的有效母數，
-- 絕不刪除整列或自動改寫來源值（docs/adr/0004），且排除敏感身分屬性（docs/adr/0005）。
WITH area_units AS (
    SELECT
        snapshot_id,
        data_version,
        reference_date,
        coun_cd,
        addr_city_cd
    FROM {{ ref('stg_silver_area_units') }}
),
quarantined_person_birthdays AS (
    SELECT DISTINCT
        snapshot_id,
        entity_key AS person_sn
    FROM {{ ref('stg_quality_quarantine_records') }}
    WHERE entity = 'simulated_persons'
      AND affected_column = 'birthday_date'
),
quarantined_household_b_age AS (
    SELECT DISTINCT
        snapshot_id,
        entity_key AS household_sn
    FROM {{ ref('stg_quality_quarantine_records') }}
    WHERE entity = 'simulated_households'
      AND affected_column = 'b_age'
),
quarantined_household_b_area AS (
    SELECT DISTINCT
        snapshot_id,
        entity_key AS household_sn
    FROM {{ ref('stg_quality_quarantine_records') }}
    WHERE entity = 'simulated_households'
      AND affected_column = 'b_area'
),
effective_households AS (
    SELECT
        h.snapshot_id,
        h.household_sn,
        h.addr_city_cd,
        h.household_type_cd,
        h.is_valid_household_type,
        h.purpose_group_cd,
        h.is_valid_purpose_group,
        h.materials_group_cd,
        h.is_valid_materials_group,
        CASE
            WHEN h.b_age IS NOT NULL
             AND h.b_age >= 0
             AND qage.household_sn IS NULL
                THEN h.b_age
            ELSE NULL
        END AS effective_b_age,
        CASE
            WHEN h.b_area IS NOT NULL
             AND h.b_area >= 0
             AND qarea.household_sn IS NULL
                THEN h.b_area
            ELSE NULL
        END AS effective_b_area
    FROM {{ ref('stg_silver_households') }} AS h
    LEFT JOIN quarantined_household_b_age AS qage
        ON h.snapshot_id = qage.snapshot_id
       AND h.household_sn = qage.household_sn
    LEFT JOIN quarantined_household_b_area AS qarea
        ON h.snapshot_id = qarea.snapshot_id
       AND h.household_sn = qarea.household_sn
    WHERE h.is_valid_area_unit
),
household_metrics AS (
    SELECT
        snapshot_id,
        addr_city_cd,
        COUNT(*) AS total_household_count,
        COUNT(*) FILTER (WHERE is_valid_household_type) AS valid_household_type_count,
        COUNT(*) FILTER (WHERE NOT is_valid_household_type) AS missing_household_type_count,
        COUNT(*) FILTER (WHERE is_valid_household_type AND household_type_cd = '1')
            AS single_person_household_count,
        COUNT(*) FILTER (WHERE is_valid_household_type AND household_type_cd = '2')
            AS couple_household_count,
        COUNT(*) FILTER (WHERE is_valid_household_type AND household_type_cd IN ('3', '4'))
            AS nuclear_and_parent_household_count,
        COUNT(*) FILTER (WHERE is_valid_household_type AND household_type_cd IN ('5', '6'))
            AS multigenerational_household_count,
        COUNT(*) FILTER (WHERE is_valid_household_type AND household_type_cd = '7')
            AS other_household_type_count,
        COUNT(*) FILTER (WHERE effective_b_age IS NOT NULL) AS valid_building_age_household_count,
        COUNT(*) FILTER (WHERE effective_b_age IS NULL) AS missing_building_age_household_count,
        CAST(AVG(effective_b_age) AS DOUBLE) AS avg_building_age_years,
        CAST(MEDIAN(effective_b_age) AS DOUBLE) AS median_building_age_years,
        COUNT(*) FILTER (WHERE effective_b_age >= 30) AS building_age_30_plus_household_count,
        COUNT(*) FILTER (WHERE effective_b_area IS NOT NULL) AS valid_building_area_household_count,
        COUNT(*) FILTER (WHERE effective_b_area IS NULL) AS missing_building_area_household_count,
        CAST(AVG(effective_b_area) AS DOUBLE) AS avg_building_area,
        CAST(MEDIAN(effective_b_area) AS DOUBLE) AS median_building_area,
        COUNT(*) FILTER (WHERE is_valid_purpose_group) AS valid_purpose_household_count,
        COUNT(*) FILTER (WHERE NOT is_valid_purpose_group) AS missing_purpose_household_count,
        COUNT(*) FILTER (WHERE is_valid_purpose_group AND purpose_group_cd = 'A')
            AS residential_purpose_household_count,
        COUNT(*) FILTER (WHERE is_valid_purpose_group AND purpose_group_cd = 'F')
            AS mixed_commercial_purpose_household_count,
        COUNT(*) FILTER (WHERE is_valid_materials_group) AS valid_materials_household_count,
        COUNT(*) FILTER (WHERE NOT is_valid_materials_group) AS missing_materials_household_count,
        COUNT(*) FILTER (WHERE is_valid_materials_group AND materials_group_cd = 'A')
            AS concrete_steel_materials_household_count,
        COUNT(*) FILTER (WHERE is_valid_materials_group AND materials_group_cd = 'B')
            AS brick_materials_household_count
    FROM effective_households
    GROUP BY snapshot_id, addr_city_cd
),
dominant_purpose AS (
    SELECT
        snapshot_id,
        addr_city_cd,
        purpose_group_cd AS dominant_purpose_group_cd,
        CAST(COUNT(*) AS BIGINT) AS dominant_purpose_household_count
    FROM effective_households
    WHERE is_valid_purpose_group
    GROUP BY snapshot_id, addr_city_cd, purpose_group_cd
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY snapshot_id, addr_city_cd
        ORDER BY COUNT(*) DESC, purpose_group_cd ASC
    ) = 1
),
dominant_materials AS (
    SELECT
        snapshot_id,
        addr_city_cd,
        materials_group_cd AS dominant_materials_group_cd,
        CAST(COUNT(*) AS BIGINT) AS dominant_materials_household_count
    FROM effective_households
    WHERE is_valid_materials_group
    GROUP BY snapshot_id, addr_city_cd, materials_group_cd
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY snapshot_id, addr_city_cd
        ORDER BY COUNT(*) DESC, materials_group_cd ASC
    ) = 1
),
effective_persons AS (
    SELECT
        p.snapshot_id,
        h.addr_city_cd,
        CASE
            WHEN p.birthday_date IS NOT NULL
             AND p.birthday_date <= p.reference_date
             AND qb.person_sn IS NULL
                THEN (
                    EXTRACT(YEAR FROM p.reference_date) - EXTRACT(YEAR FROM p.birthday_date)
                    - CASE
                        WHEN EXTRACT(MONTH FROM p.reference_date) < EXTRACT(MONTH FROM p.birthday_date)
                          OR (
                              EXTRACT(MONTH FROM p.reference_date) = EXTRACT(MONTH FROM p.birthday_date)
                              AND EXTRACT(DAY FROM p.reference_date) < EXTRACT(DAY FROM p.birthday_date)
                          )
                            THEN 1
                        ELSE 0
                      END
                )
            ELSE NULL
        END AS effective_age_years
    FROM {{ ref('stg_silver_persons') }} AS p
    INNER JOIN effective_households AS h
        ON p.snapshot_id = h.snapshot_id
       AND p.household_sn = h.household_sn
    LEFT JOIN quarantined_person_birthdays AS qb
        ON p.snapshot_id = qb.snapshot_id
       AND p.person_sn = qb.person_sn
),
person_age_metrics AS (
    SELECT
        snapshot_id,
        addr_city_cd,
        COUNT(*) AS total_person_count,
        COUNT(*) FILTER (WHERE effective_age_years IS NOT NULL) AS valid_age_person_count,
        COUNT(*) FILTER (WHERE effective_age_years IS NULL) AS missing_age_person_count,
        COUNT(*) FILTER (WHERE effective_age_years BETWEEN 0 AND 14) AS age_0_14_person_count,
        COUNT(*) FILTER (WHERE effective_age_years BETWEEN 15 AND 24) AS age_15_24_person_count,
        COUNT(*) FILTER (WHERE effective_age_years BETWEEN 25 AND 44) AS age_25_44_person_count,
        COUNT(*) FILTER (WHERE effective_age_years BETWEEN 45 AND 64) AS age_45_64_person_count,
        COUNT(*) FILTER (WHERE effective_age_years >= 65) AS age_65_plus_person_count
    FROM effective_persons
    GROUP BY snapshot_id, addr_city_cd
)
SELECT
    a.snapshot_id,
    a.data_version,
    a.reference_date,
    a.coun_cd,
    a.addr_city_cd,
    CAST(COALESCE(hm.total_household_count, 0) AS BIGINT) AS total_household_count,
    CAST(COALESCE(pm.total_person_count, 0) AS BIGINT) AS total_person_count,

    -- 家庭型態代理指標
    CAST(COALESCE(hm.valid_household_type_count, 0) AS BIGINT) AS valid_household_type_count,
    CAST(COALESCE(hm.missing_household_type_count, 0) AS BIGINT) AS missing_household_type_count,
    CAST(COALESCE(hm.single_person_household_count, 0) AS BIGINT) AS single_person_household_count,
    {{ safe_ratio(
        'COALESCE(hm.single_person_household_count, 0)',
        'COALESCE(hm.valid_household_type_count, 0)'
    ) }} AS single_person_household_ratio,
    CAST(COALESCE(hm.couple_household_count, 0) AS BIGINT) AS couple_household_count,
    {{ safe_ratio(
        'COALESCE(hm.couple_household_count, 0)',
        'COALESCE(hm.valid_household_type_count, 0)'
    ) }} AS couple_household_ratio,
    CAST(COALESCE(hm.nuclear_and_parent_household_count, 0) AS BIGINT)
        AS nuclear_and_parent_household_count,
    {{ safe_ratio(
        'COALESCE(hm.nuclear_and_parent_household_count, 0)',
        'COALESCE(hm.valid_household_type_count, 0)'
    ) }} AS nuclear_and_parent_household_ratio,
    CAST(COALESCE(hm.multigenerational_household_count, 0) AS BIGINT)
        AS multigenerational_household_count,
    {{ safe_ratio(
        'COALESCE(hm.multigenerational_household_count, 0)',
        'COALESCE(hm.valid_household_type_count, 0)'
    ) }} AS multigenerational_household_ratio,
    CAST(COALESCE(hm.other_household_type_count, 0) AS BIGINT) AS other_household_type_count,
    {{ safe_ratio(
        'COALESCE(hm.other_household_type_count, 0)',
        'COALESCE(hm.valid_household_type_count, 0)'
    ) }} AS other_household_type_ratio,

    -- 年齡區間代理指標
    CAST(COALESCE(pm.valid_age_person_count, 0) AS BIGINT) AS valid_age_person_count,
    CAST(COALESCE(pm.missing_age_person_count, 0) AS BIGINT) AS missing_age_person_count,
    CAST(COALESCE(pm.age_0_14_person_count, 0) AS BIGINT) AS age_0_14_person_count,
    {{ safe_ratio(
        'COALESCE(pm.age_0_14_person_count, 0)',
        'COALESCE(pm.valid_age_person_count, 0)'
    ) }} AS age_0_14_person_ratio,
    CAST(COALESCE(pm.age_15_24_person_count, 0) AS BIGINT) AS age_15_24_person_count,
    {{ safe_ratio(
        'COALESCE(pm.age_15_24_person_count, 0)',
        'COALESCE(pm.valid_age_person_count, 0)'
    ) }} AS age_15_24_person_ratio,
    CAST(COALESCE(pm.age_25_44_person_count, 0) AS BIGINT) AS age_25_44_person_count,
    {{ safe_ratio(
        'COALESCE(pm.age_25_44_person_count, 0)',
        'COALESCE(pm.valid_age_person_count, 0)'
    ) }} AS age_25_44_person_ratio,
    CAST(COALESCE(pm.age_45_64_person_count, 0) AS BIGINT) AS age_45_64_person_count,
    {{ safe_ratio(
        'COALESCE(pm.age_45_64_person_count, 0)',
        'COALESCE(pm.valid_age_person_count, 0)'
    ) }} AS age_45_64_person_ratio,
    CAST(COALESCE(pm.age_65_plus_person_count, 0) AS BIGINT) AS age_65_plus_person_count,
    {{ safe_ratio(
        'COALESCE(pm.age_65_plus_person_count, 0)',
        'COALESCE(pm.valid_age_person_count, 0)'
    ) }} AS age_65_plus_person_ratio,

    -- 住宅概況：屋齡摘要
    CAST(COALESCE(hm.valid_building_age_household_count, 0) AS BIGINT)
        AS valid_building_age_household_count,
    CAST(COALESCE(hm.missing_building_age_household_count, 0) AS BIGINT)
        AS missing_building_age_household_count,
    hm.avg_building_age_years,
    hm.median_building_age_years,
    CAST(COALESCE(hm.building_age_30_plus_household_count, 0) AS BIGINT)
        AS building_age_30_plus_household_count,
    {{ safe_ratio(
        'COALESCE(hm.building_age_30_plus_household_count, 0)',
        'COALESCE(hm.valid_building_age_household_count, 0)'
    ) }} AS building_age_30_plus_ratio,

    -- 住宅概況：面積摘要
    CAST(COALESCE(hm.valid_building_area_household_count, 0) AS BIGINT)
        AS valid_building_area_household_count,
    CAST(COALESCE(hm.missing_building_area_household_count, 0) AS BIGINT)
        AS missing_building_area_household_count,
    hm.avg_building_area,
    hm.median_building_area,

    -- 住宅概況：用途摘要
    CAST(COALESCE(hm.valid_purpose_household_count, 0) AS BIGINT)
        AS valid_purpose_household_count,
    CAST(COALESCE(hm.missing_purpose_household_count, 0) AS BIGINT)
        AS missing_purpose_household_count,
    CAST(COALESCE(hm.residential_purpose_household_count, 0) AS BIGINT)
        AS residential_purpose_household_count,
    {{ safe_ratio(
        'COALESCE(hm.residential_purpose_household_count, 0)',
        'COALESCE(hm.valid_purpose_household_count, 0)'
    ) }} AS residential_purpose_ratio,
    CAST(COALESCE(hm.mixed_commercial_purpose_household_count, 0) AS BIGINT)
        AS mixed_commercial_purpose_household_count,
    {{ safe_ratio(
        'COALESCE(hm.mixed_commercial_purpose_household_count, 0)',
        'COALESCE(hm.valid_purpose_household_count, 0)'
    ) }} AS mixed_commercial_purpose_ratio,
    dp.dominant_purpose_group_cd,
    CAST(COALESCE(dp.dominant_purpose_household_count, 0) AS BIGINT)
        AS dominant_purpose_household_count,
    {{ safe_ratio(
        'COALESCE(dp.dominant_purpose_household_count, 0)',
        'COALESCE(hm.valid_purpose_household_count, 0)'
    ) }} AS dominant_purpose_ratio,

    -- 住宅概況：建材摘要
    CAST(COALESCE(hm.valid_materials_household_count, 0) AS BIGINT)
        AS valid_materials_household_count,
    CAST(COALESCE(hm.missing_materials_household_count, 0) AS BIGINT)
        AS missing_materials_household_count,
    CAST(COALESCE(hm.concrete_steel_materials_household_count, 0) AS BIGINT)
        AS concrete_steel_materials_household_count,
    {{ safe_ratio(
        'COALESCE(hm.concrete_steel_materials_household_count, 0)',
        'COALESCE(hm.valid_materials_household_count, 0)'
    ) }} AS concrete_steel_materials_ratio,
    CAST(COALESCE(hm.brick_materials_household_count, 0) AS BIGINT)
        AS brick_materials_household_count,
    {{ safe_ratio(
        'COALESCE(hm.brick_materials_household_count, 0)',
        'COALESCE(hm.valid_materials_household_count, 0)'
    ) }} AS brick_materials_ratio,
    dm.dominant_materials_group_cd,
    CAST(COALESCE(dm.dominant_materials_household_count, 0) AS BIGINT)
        AS dominant_materials_household_count,
    {{ safe_ratio(
        'COALESCE(dm.dominant_materials_household_count, 0)',
        'COALESCE(hm.valid_materials_household_count, 0)'
    ) }} AS dominant_materials_ratio
FROM area_units AS a
LEFT JOIN household_metrics AS hm
    ON a.snapshot_id = hm.snapshot_id
   AND a.addr_city_cd = hm.addr_city_cd
LEFT JOIN dominant_purpose AS dp
    ON a.snapshot_id = dp.snapshot_id
   AND a.addr_city_cd = dp.addr_city_cd
LEFT JOIN dominant_materials AS dm
    ON a.snapshot_id = dm.snapshot_id
   AND a.addr_city_cd = dm.addr_city_cd
LEFT JOIN person_age_metrics AS pm
    ON a.snapshot_id = pm.snapshot_id
   AND a.addr_city_cd = pm.addr_city_cd
ORDER BY a.addr_city_cd ASC
