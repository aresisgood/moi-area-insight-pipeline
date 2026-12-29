{{
    config(
        materialized='table',
        tags=['commercial_mart', 'gold_mart'],
        meta={'mart_domain': 'commercial'}
    )
}}

SELECT
    snapshot_id,
    data_version,
    reference_date,
    coun_cd,
    CAST(COUNT(DISTINCT addr_city_cd) AS BIGINT) AS township_count,
    household_type_cd,
    CAST(SUM(household_count) AS BIGINT) AS household_count,
    CAST(SUM(valid_household_count) AS BIGINT) AS valid_household_count,
    CAST(SUM(missing_household_count) AS BIGINT) AS missing_household_count,
    CAST(SUM(total_household_count) AS BIGINT) AS total_household_count,
    {{ safe_ratio('SUM(household_count)', 'SUM(valid_household_count)') }}
        AS household_type_ratio
FROM {{ ref('mart_township_household_profile') }}
GROUP BY
    snapshot_id,
    data_version,
    reference_date,
    coun_cd,
    household_type_cd
ORDER BY coun_cd ASC, household_type_cd ASC
