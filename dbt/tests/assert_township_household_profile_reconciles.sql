-- 驗證鄉鎮市區家戶輪廓 mart 的分子、有效母數、缺值數、比率與來源總數完全對帳：
-- 1. 每列計數非負，且 valid_household_count + missing_household_count = total_household_count；
-- 2. 有效母數為 0 時比率必為 NULL，有效母數大於 0 時比率精確等於 分子 / 有效母數 且介於 [0, 1]；
-- 3. 各鄉鎮市區跨家戶型態之分子總和等於有效母數，且同區母數／缺值數／總數一致；
-- 4. 全快照各鄉鎮市區家戶總和加上無效／缺值區域家戶數等於 Silver 模擬家戶來源總數。

WITH row_violations AS (
    SELECT
        'row_invariant_violation' AS violation,
        addr_city_cd AS scope_key
    FROM {{ ref('mart_township_household_profile') }}
    WHERE household_count < 0
       OR valid_household_count < 0
       OR missing_household_count < 0
       OR total_household_count < 0
       OR valid_household_count + missing_household_count <> total_household_count
       OR (valid_household_count = 0 AND household_type_ratio IS NOT NULL)
       OR (
           valid_household_count > 0
           AND (
               household_type_ratio IS NULL
               OR household_type_ratio < 0.0
               OR household_type_ratio > 1.0
               OR ABS(
                   household_type_ratio
                   - CAST(household_count AS DOUBLE) / CAST(valid_household_count AS DOUBLE)
               ) > 1e-12
           )
       )
),
township_rollup_violations AS (
    SELECT
        'township_sum_mismatch' AS violation,
        addr_city_cd AS scope_key
    FROM {{ ref('mart_township_household_profile') }}
    GROUP BY snapshot_id, addr_city_cd
    HAVING SUM(household_count) <> MIN(valid_household_count)
        OR MIN(valid_household_count) <> MAX(valid_household_count)
        OR MIN(missing_household_count) <> MAX(missing_household_count)
        OR MIN(total_household_count) <> MAX(total_household_count)
),
township_totals AS (
    SELECT
        snapshot_id,
        addr_city_cd,
        MAX(total_household_count) AS township_total
    FROM {{ ref('mart_township_household_profile') }}
    GROUP BY snapshot_id, addr_city_cd
),
source_reconciliation AS (
    SELECT
        COALESCE((SELECT SUM(township_total) FROM township_totals), 0) AS mart_valid_area_total,
        (
            SELECT COUNT(*)
            FROM {{ ref('stg_silver_households') }}
            WHERE NOT is_valid_area_unit
        ) AS missing_area_total,
        (SELECT COUNT(*) FROM {{ ref('stg_silver_households') }}) AS source_total
),
source_violations AS (
    SELECT
        'source_total_reconciliation_mismatch' AS violation,
        'snapshot' AS scope_key
    FROM source_reconciliation
    WHERE mart_valid_area_total + missing_area_total <> source_total
)
SELECT violation, scope_key FROM row_violations
UNION ALL
SELECT violation, scope_key FROM township_rollup_violations
UNION ALL
SELECT violation, scope_key FROM source_violations
