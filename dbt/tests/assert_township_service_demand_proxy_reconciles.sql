-- 驗證鄉鎮市區服務需求代理指標 mart 的粒度、各面向母數／缺值／比率不變量與來源對帳：
-- 1. 總列數等於 stg_silver_area_units（一鄉鎮一列）；
-- 2. 六個面向皆滿足 valid + missing = 對應總數，且互斥分類分子加總等於有效母數；
-- 3. 所有 17 個比率於有效母數為 0 時必為 NULL，否則精確等於 分子 / 有效母數 且介於 [0, 1]；
-- 4. 屋齡／面積平均與中位數於有效母數為 0 時為 NULL，大於 0 時為非負值；
-- 5. 全快照家戶與人口總數加上無效區域筆數分別對帳回 stg_silver_households 與 stg_silver_persons，
--    且家戶型態母數／缺值數與 mart_township_household_profile 一致。

WITH granularity_violations AS (
    SELECT
        'service_proxy_granularity_mismatch' AS violation,
        'snapshot' AS scope_key
    WHERE (SELECT COUNT(*) FROM {{ ref('mart_township_service_demand_proxy') }})
       <> (SELECT COUNT(*) FROM {{ ref('stg_silver_area_units') }})
),
row_violations AS (
    SELECT
        'service_proxy_row_invariant_violation' AS violation,
        addr_city_cd AS scope_key
    FROM {{ ref('mart_township_service_demand_proxy') }}
    WHERE total_household_count < 0
       OR total_person_count < 0
       -- 家庭型態
       OR valid_household_type_count < 0
       OR missing_household_type_count < 0
       OR valid_household_type_count + missing_household_type_count <> total_household_count
       OR (
           single_person_household_count
           + couple_household_count
           + nuclear_and_parent_household_count
           + multigenerational_household_count
           + other_household_type_count
       ) <> valid_household_type_count
       OR {{ ratio_mismatch('single_person_household_ratio', 'single_person_household_count', 'valid_household_type_count') }}
       OR {{ ratio_mismatch('couple_household_ratio', 'couple_household_count', 'valid_household_type_count') }}
       OR {{ ratio_mismatch('nuclear_and_parent_household_ratio', 'nuclear_and_parent_household_count', 'valid_household_type_count') }}
       OR {{ ratio_mismatch('multigenerational_household_ratio', 'multigenerational_household_count', 'valid_household_type_count') }}
       OR {{ ratio_mismatch('other_household_type_ratio', 'other_household_type_count', 'valid_household_type_count') }}
       -- 年齡區間
       OR valid_age_person_count < 0
       OR missing_age_person_count < 0
       OR valid_age_person_count + missing_age_person_count <> total_person_count
       OR (
           age_0_14_person_count
           + age_15_24_person_count
           + age_25_44_person_count
           + age_45_64_person_count
           + age_65_plus_person_count
       ) <> valid_age_person_count
       OR {{ ratio_mismatch('age_0_14_person_ratio', 'age_0_14_person_count', 'valid_age_person_count') }}
       OR {{ ratio_mismatch('age_15_24_person_ratio', 'age_15_24_person_count', 'valid_age_person_count') }}
       OR {{ ratio_mismatch('age_25_44_person_ratio', 'age_25_44_person_count', 'valid_age_person_count') }}
       OR {{ ratio_mismatch('age_45_64_person_ratio', 'age_45_64_person_count', 'valid_age_person_count') }}
       OR {{ ratio_mismatch('age_65_plus_person_ratio', 'age_65_plus_person_count', 'valid_age_person_count') }}
       -- 屋齡摘要
       OR valid_building_age_household_count < 0
       OR missing_building_age_household_count < 0
       OR valid_building_age_household_count + missing_building_age_household_count <> total_household_count
       OR building_age_30_plus_household_count < 0
       OR building_age_30_plus_household_count > valid_building_age_household_count
       OR (valid_building_age_household_count = 0 AND (avg_building_age_years IS NOT NULL OR median_building_age_years IS NOT NULL))
       OR (valid_building_age_household_count > 0 AND (avg_building_age_years IS NULL OR avg_building_age_years < 0.0 OR median_building_age_years IS NULL OR median_building_age_years < 0.0))
       OR {{ ratio_mismatch('building_age_30_plus_ratio', 'building_age_30_plus_household_count', 'valid_building_age_household_count') }}
       -- 面積摘要
       OR valid_building_area_household_count < 0
       OR missing_building_area_household_count < 0
       OR valid_building_area_household_count + missing_building_area_household_count <> total_household_count
       OR (valid_building_area_household_count = 0 AND (avg_building_area IS NOT NULL OR median_building_area IS NOT NULL))
       OR (valid_building_area_household_count > 0 AND (avg_building_area IS NULL OR avg_building_area < 0.0 OR median_building_area IS NULL OR median_building_area < 0.0))
       -- 用途摘要
       OR valid_purpose_household_count < 0
       OR missing_purpose_household_count < 0
       OR valid_purpose_household_count + missing_purpose_household_count <> total_household_count
       OR residential_purpose_household_count < 0
       OR mixed_commercial_purpose_household_count < 0
       OR residential_purpose_household_count + mixed_commercial_purpose_household_count > valid_purpose_household_count
       OR (valid_purpose_household_count = 0 AND (dominant_purpose_group_cd IS NOT NULL OR dominant_purpose_household_count <> 0))
       OR (valid_purpose_household_count > 0 AND (dominant_purpose_group_cd IS NULL OR dominant_purpose_household_count <= 0 OR dominant_purpose_household_count > valid_purpose_household_count))
       OR {{ ratio_mismatch('residential_purpose_ratio', 'residential_purpose_household_count', 'valid_purpose_household_count') }}
       OR {{ ratio_mismatch('mixed_commercial_purpose_ratio', 'mixed_commercial_purpose_household_count', 'valid_purpose_household_count') }}
       OR {{ ratio_mismatch('dominant_purpose_ratio', 'dominant_purpose_household_count', 'valid_purpose_household_count') }}
       -- 建材摘要
       OR valid_materials_household_count < 0
       OR missing_materials_household_count < 0
       OR valid_materials_household_count + missing_materials_household_count <> total_household_count
       OR concrete_steel_materials_household_count < 0
       OR brick_materials_household_count < 0
       OR concrete_steel_materials_household_count + brick_materials_household_count > valid_materials_household_count
       OR (valid_materials_household_count = 0 AND (dominant_materials_group_cd IS NOT NULL OR dominant_materials_household_count <> 0))
       OR (valid_materials_household_count > 0 AND (dominant_materials_group_cd IS NULL OR dominant_materials_household_count <= 0 OR dominant_materials_household_count > valid_materials_household_count))
       OR {{ ratio_mismatch('concrete_steel_materials_ratio', 'concrete_steel_materials_household_count', 'valid_materials_household_count') }}
       OR {{ ratio_mismatch('brick_materials_ratio', 'brick_materials_household_count', 'valid_materials_household_count') }}
       OR {{ ratio_mismatch('dominant_materials_ratio', 'dominant_materials_household_count', 'valid_materials_household_count') }}
),
household_source_violations AS (
    SELECT
        'service_proxy_household_source_mismatch' AS violation,
        'snapshot' AS scope_key
    WHERE COALESCE(
              (SELECT SUM(total_household_count) FROM {{ ref('mart_township_service_demand_proxy') }}),
              0
          )
          + (SELECT COUNT(*) FROM {{ ref('stg_silver_households') }} WHERE NOT is_valid_area_unit)
       <> (SELECT COUNT(*) FROM {{ ref('stg_silver_households') }})
),
person_source_violations AS (
    SELECT
        'service_proxy_person_source_mismatch' AS violation,
        'snapshot' AS scope_key
    WHERE COALESCE(
              (SELECT SUM(total_person_count) FROM {{ ref('mart_township_service_demand_proxy') }}),
              0
          )
          + (
              SELECT COUNT(*)
              FROM {{ ref('stg_silver_persons') }} AS p
              INNER JOIN {{ ref('stg_silver_households') }} AS h
                  ON p.snapshot_id = h.snapshot_id
                 AND p.household_sn = h.household_sn
              WHERE NOT h.is_valid_area_unit
          )
       <> (SELECT COUNT(*) FROM {{ ref('stg_silver_persons') }})
),
household_profile_totals AS (
    SELECT
        snapshot_id,
        addr_city_cd,
        MAX(valid_household_count) AS hp_valid,
        MAX(missing_household_count) AS hp_missing,
        MAX(total_household_count) AS hp_total
    FROM {{ ref('mart_township_household_profile') }}
    GROUP BY snapshot_id, addr_city_cd
),
cross_mart_violations AS (
    SELECT
        'service_proxy_vs_household_profile_mismatch' AS violation,
        COALESCE(s.addr_city_cd, h.addr_city_cd) AS scope_key
    FROM {{ ref('mart_township_service_demand_proxy') }} AS s
    FULL OUTER JOIN household_profile_totals AS h
        ON s.snapshot_id = h.snapshot_id
       AND s.addr_city_cd = h.addr_city_cd
    WHERE s.addr_city_cd IS NULL
       OR h.addr_city_cd IS NULL
       OR s.valid_household_type_count <> h.hp_valid
       OR s.missing_household_type_count <> h.hp_missing
       OR s.total_household_count <> h.hp_total
)
SELECT violation, scope_key FROM granularity_violations
UNION ALL
SELECT violation, scope_key FROM row_violations
UNION ALL
SELECT violation, scope_key FROM household_source_violations
UNION ALL
SELECT violation, scope_key FROM person_source_violations
UNION ALL
SELECT violation, scope_key FROM cross_mart_violations
