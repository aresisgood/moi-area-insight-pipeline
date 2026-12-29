-- 顯式投影品質閘門欄位級 QUARANTINE 隔離紀錄（docs/adr/0004），
-- 供商業 mart 依受影響欄位排除有效母數及資料品質摘要 mart 對帳使用。
SELECT
    run_id,
    snapshot_id,
    data_version,
    reference_date,
    rule_id,
    severity,
    entity,
    entity_key_column,
    entity_key,
    affected_column,
    raw_value,
    reason
FROM {{ source('quality', 'quality_quarantine_records') }}
