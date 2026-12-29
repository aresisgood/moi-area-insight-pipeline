-- 顯式投影品質閘門規則結果摘要欄位，供資料品質摘要 mart 消費。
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
    failure_rate,
    passed,
    description
FROM {{ source('quality', 'quality_rule_results') }}
