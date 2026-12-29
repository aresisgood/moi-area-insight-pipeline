-- 驗證縣市總覽家戶輪廓 mart 之內部對帳與下轄鄉鎮市區彙總一致性。

WITH row_violations AS (
    SELECT
        'county_row_invariant_violation' AS violation,
        coun_cd AS scope_key
    FROM {{ ref('mart_county_household_profile') }}
    WHERE township_count <= 0
       OR household_count < 0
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
county_sum_violations AS (
    SELECT
        'county_numerator_sum_mismatch' AS violation,
        coun_cd AS scope_key
    FROM {{ ref('mart_county_household_profile') }}
    GROUP BY snapshot_id, coun_cd
    HAVING SUM(household_count) <> MIN(valid_household_count)
        OR MIN(valid_household_count) <> MAX(valid_household_count)
        OR MIN(missing_household_count) <> MAX(missing_household_count)
        OR MIN(total_household_count) <> MAX(total_household_count)
),
expected_from_township AS (
    SELECT
        snapshot_id,
        coun_cd,
        household_type_cd,
        COUNT(DISTINCT addr_city_cd) AS exp_township_count,
        SUM(household_count) AS exp_household_count,
        SUM(valid_household_count) AS exp_valid_household_count,
        SUM(missing_household_count) AS exp_missing_household_count,
        SUM(total_household_count) AS exp_total_household_count
    FROM {{ ref('mart_township_household_profile') }}
    GROUP BY snapshot_id, coun_cd, household_type_cd
),
cross_model_violations AS (
    SELECT
        'county_vs_township_mismatch' AS violation,
        COALESCE(c.coun_cd, e.coun_cd) AS scope_key
    FROM {{ ref('mart_county_household_profile') }} AS c
    FULL OUTER JOIN expected_from_township AS e
        ON c.snapshot_id = e.snapshot_id
       AND c.coun_cd = e.coun_cd
       AND c.household_type_cd = e.household_type_cd
    WHERE c.coun_cd IS NULL
       OR e.coun_cd IS NULL
       OR c.township_count <> e.exp_township_count
       OR c.household_count <> e.exp_household_count
       OR c.valid_household_count <> e.exp_valid_household_count
       OR c.missing_household_count <> e.exp_missing_household_count
       OR c.total_household_count <> e.exp_total_household_count
)
SELECT violation, scope_key FROM row_violations
UNION ALL
SELECT violation, scope_key FROM county_sum_violations
UNION ALL
SELECT violation, scope_key FROM cross_model_violations
