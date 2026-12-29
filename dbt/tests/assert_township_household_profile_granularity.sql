-- 驗證鄉鎮市區與縣市家戶輪廓 mart 的粒度契約：
-- 1. 每個有效鄉鎮市區皆對應全部有效家戶型態代碼（7 筆），總列數 = 有效鄉鎮市區數 × 7；
-- 2. 每個有效縣市皆對應全部有效家戶型態代碼（7 筆），總列數 = 有效縣市數 × 7。

WITH expected_type_count AS (
    SELECT {{ var('valid_household_type_codes') | length }} AS n_types
),
township_check AS (
    SELECT
        'township_row_count_mismatch' AS violation,
        (SELECT COUNT(*) FROM {{ ref('mart_township_household_profile') }}) AS actual_rows,
        (SELECT COUNT(*) FROM {{ ref('stg_silver_area_units') }}) * (SELECT n_types FROM expected_type_count) AS expected_rows
),
county_check AS (
    SELECT
        'county_row_count_mismatch' AS violation,
        (SELECT COUNT(*) FROM {{ ref('mart_county_household_profile') }}) AS actual_rows,
        (SELECT COUNT(DISTINCT coun_cd) FROM {{ ref('stg_silver_area_units') }}) * (SELECT n_types FROM expected_type_count) AS expected_rows
)
SELECT violation, actual_rows, expected_rows
FROM township_check
WHERE actual_rows <> expected_rows
UNION ALL
SELECT violation, actual_rows, expected_rows
FROM county_check
WHERE actual_rows <> expected_rows
