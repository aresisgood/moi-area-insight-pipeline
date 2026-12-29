{{
    config(
        materialized='table',
        tags=['commercial_mart', 'gold_mart'],
        meta={'mart_domain': 'commercial'}
    )
}}

WITH household_types AS (
    {% for code in var('valid_household_type_codes') %}
    SELECT '{{ code }}' AS household_type_cd
    {% if not loop.last %}UNION ALL{% endif %}
    {% endfor %}
),
area_units AS (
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
        household_type_cd,
        is_valid_household_type
    FROM {{ ref('stg_silver_households') }}
    WHERE is_valid_area_unit
),
township_totals AS (
    SELECT
        snapshot_id,
        addr_city_cd,
        COUNT(*) AS total_household_count,
        COUNT(*) FILTER (WHERE is_valid_household_type) AS valid_household_count,
        COUNT(*) FILTER (WHERE NOT is_valid_household_type) AS missing_household_count
    FROM valid_area_households
    GROUP BY snapshot_id, addr_city_cd
),
type_counts AS (
    SELECT
        snapshot_id,
        addr_city_cd,
        household_type_cd,
        COUNT(*) AS household_count
    FROM valid_area_households
    WHERE is_valid_household_type
    GROUP BY snapshot_id, addr_city_cd, household_type_cd
)
SELECT
    a.snapshot_id,
    a.data_version,
    a.reference_date,
    a.coun_cd,
    a.addr_city_cd,
    t.household_type_cd,
    CAST(COALESCE(c.household_count, 0) AS BIGINT) AS household_count,
    CAST(COALESCE(tot.valid_household_count, 0) AS BIGINT) AS valid_household_count,
    CAST(COALESCE(tot.missing_household_count, 0) AS BIGINT) AS missing_household_count,
    CAST(COALESCE(tot.total_household_count, 0) AS BIGINT) AS total_household_count,
    {{ safe_ratio('COALESCE(c.household_count, 0)', 'COALESCE(tot.valid_household_count, 0)') }}
        AS household_type_ratio
FROM area_units AS a
CROSS JOIN household_types AS t
LEFT JOIN township_totals AS tot
    ON a.snapshot_id = tot.snapshot_id
   AND a.addr_city_cd = tot.addr_city_cd
LEFT JOIN type_counts AS c
    ON a.snapshot_id = c.snapshot_id
   AND a.addr_city_cd = c.addr_city_cd
   AND t.household_type_cd = c.household_type_cd
ORDER BY a.addr_city_cd ASC, t.household_type_cd ASC
