{{
    config(
        materialized='table',
        tags=['gold_mart', 'quality_mart'],
        meta={'mart_domain': 'quality'}
    )
}}

WITH rule_results AS (
    SELECT
        run_id,
        snapshot_id,
        data_version,
        reference_date,
        evaluated_at,
        rule_id,
        severity,
        entity,
        affected_column,
        checked_count,
        failed_count,
        passed,
        description
    FROM {{ ref('stg_quality_rule_results') }}
),
quarantine_counts AS (
    SELECT
        snapshot_id,
        run_id,
        rule_id,
        CAST(COUNT(*) AS BIGINT) AS quarantine_record_count
    FROM {{ ref('stg_quality_quarantine_records') }}
    GROUP BY snapshot_id, run_id, rule_id
),
entity_totals AS (
    SELECT
        CAST((SELECT COUNT(*) FROM {{ ref('stg_silver_persons') }}) AS BIGINT)
            AS total_person_count,
        CAST((SELECT COUNT(*) FROM {{ ref('stg_silver_households') }}) AS BIGINT)
            AS total_household_count,
        CAST((SELECT COUNT(*) FROM {{ ref('stg_silver_area_units') }}) AS BIGINT)
            AS total_area_unit_count
),
enriched AS (
    SELECT
        r.snapshot_id,
        r.run_id,
        r.data_version,
        r.reference_date,
        r.evaluated_at,
        r.rule_id,
        r.severity,
        r.entity,
        r.affected_column,
        CAST(r.failed_count AS BIGINT) AS failed_count,
        CAST(r.checked_count AS BIGINT) AS checked_count,
        GREATEST(
            CAST(r.checked_count AS BIGINT),
            CASE
                WHEN r.rule_id = 'household_sn_not_null' OR r.entity = 'simulated_persons'
                    THEN t.total_person_count
                WHEN r.entity = 'simulated_households'
                    THEN t.total_household_count
                WHEN r.entity = 'area_units'
                    THEN t.total_area_unit_count
                ELSE CAST(r.checked_count AS BIGINT)
            END
        ) AS scope_total_count,
        r.passed,
        CAST(COALESCE(q.quarantine_record_count, 0) AS BIGINT) AS quarantine_record_count,
        (r.severity IN ('WARNING', 'QUARANTINE') AND r.failed_count > 0) AS is_known_limitation,
        r.description
    FROM rule_results AS r
    CROSS JOIN entity_totals AS t
    LEFT JOIN quarantine_counts AS q
        ON r.snapshot_id = q.snapshot_id
       AND r.run_id = q.run_id
       AND r.rule_id = q.rule_id
)
SELECT
    snapshot_id,
    run_id,
    data_version,
    reference_date,
    evaluated_at,
    rule_id,
    severity,
    entity,
    affected_column,
    failed_count,
    checked_count,
    CAST(scope_total_count - checked_count AS BIGINT) AS missing_count,
    scope_total_count,
    {{ safe_ratio('failed_count', 'checked_count') }} AS failure_ratio,
    passed,
    quarantine_record_count,
    is_known_limitation,
    description
FROM enriched
ORDER BY
    CASE severity
        WHEN 'ERROR' THEN 1
        WHEN 'QUARANTINE' THEN 2
        WHEN 'WARNING' THEN 3
        ELSE 4
    END ASC,
    rule_id ASC
