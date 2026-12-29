-- 驗證鄉鎮市區營運風險暴露 mart 的粒度、分子／有效母數／缺值／比率不變量與來源總數對帳：
-- 1. 總列數等於 stg_silver_area_units（一鄉鎮一列）；
-- 2. 三項暴露標記皆滿足 valid + missing = total_household_count 且 0 <= exposed <= valid；
-- 3. 土壤液化低＋中＋高潛勢分子總和等於 liquefaction_exposed_household_count；
-- 4. 有效母數為 0 時比率必為 NULL，否則精確等於 分子 / 有效母數 且介於 [0, 1]；
-- 5. 全快照各鄉鎮總家戶數加無效區域家戶數等於 stg_silver_households 總家戶數。

WITH granularity_violations AS (
    SELECT
        'risk_granularity_mismatch' AS violation,
        'snapshot' AS scope_key
    WHERE (SELECT COUNT(*) FROM {{ ref('mart_township_operational_risk_exposure') }})
       <> (SELECT COUNT(*) FROM {{ ref('stg_silver_area_units') }})
),
row_violations AS (
    SELECT
        'risk_row_invariant_violation' AS violation,
        addr_city_cd AS scope_key
    FROM {{ ref('mart_township_operational_risk_exposure') }}
    WHERE total_household_count < 0
       OR active_fault_exposed_household_count < 0
       OR active_fault_valid_household_count < 0
       OR active_fault_missing_household_count < 0
       OR active_fault_exposed_household_count > active_fault_valid_household_count
       OR active_fault_valid_household_count + active_fault_missing_household_count <> total_household_count
       OR {{ ratio_mismatch(
           'active_fault_exposure_ratio',
           'active_fault_exposed_household_count',
           'active_fault_valid_household_count'
       ) }}
       OR liquefaction_exposed_household_count < 0
       OR liquefaction_low_household_count < 0
       OR liquefaction_medium_household_count < 0
       OR liquefaction_high_household_count < 0
       OR liquefaction_valid_household_count < 0
       OR liquefaction_missing_household_count < 0
       OR (
           liquefaction_low_household_count
           + liquefaction_medium_household_count
           + liquefaction_high_household_count
       ) <> liquefaction_exposed_household_count
       OR liquefaction_exposed_household_count > liquefaction_valid_household_count
       OR liquefaction_valid_household_count + liquefaction_missing_household_count <> total_household_count
       OR {{ ratio_mismatch(
           'liquefaction_exposure_ratio',
           'liquefaction_exposed_household_count',
           'liquefaction_valid_household_count'
       ) }}
       OR {{ ratio_mismatch(
           'liquefaction_low_ratio',
           'liquefaction_low_household_count',
           'liquefaction_valid_household_count'
       ) }}
       OR {{ ratio_mismatch(
           'liquefaction_medium_ratio',
           'liquefaction_medium_household_count',
           'liquefaction_valid_household_count'
       ) }}
       OR {{ ratio_mismatch(
           'liquefaction_high_ratio',
           'liquefaction_high_household_count',
           'liquefaction_valid_household_count'
       ) }}
       OR dip_slope_exposed_household_count < 0
       OR dip_slope_valid_household_count < 0
       OR dip_slope_missing_household_count < 0
       OR dip_slope_exposed_household_count > dip_slope_valid_household_count
       OR dip_slope_valid_household_count + dip_slope_missing_household_count <> total_household_count
       OR {{ ratio_mismatch(
           'dip_slope_exposure_ratio',
           'dip_slope_exposed_household_count',
           'dip_slope_valid_household_count'
       ) }}
),
source_violations AS (
    SELECT
        'risk_source_total_mismatch' AS violation,
        'snapshot' AS scope_key
    WHERE COALESCE(
              (SELECT SUM(total_household_count) FROM {{ ref('mart_township_operational_risk_exposure') }}),
              0
          )
          + (SELECT COUNT(*) FROM {{ ref('stg_silver_households') }} WHERE NOT is_valid_area_unit)
       <> (SELECT COUNT(*) FROM {{ ref('stg_silver_households') }})
)
SELECT violation, scope_key FROM granularity_violations
UNION ALL
SELECT violation, scope_key FROM row_violations
UNION ALL
SELECT violation, scope_key FROM source_violations
