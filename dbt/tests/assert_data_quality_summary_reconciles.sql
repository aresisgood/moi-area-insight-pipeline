-- 驗證資料品質摘要 mart 與上游規則結果、隔離紀錄及嚴重度規則完全對帳：
-- 1. 總列數等於 stg_quality_rule_results 總列數；
-- 2. 每列計數非負、failed_count <= checked_count、checked_count + missing_count = scope_total_count；
-- 3. checked_count = 0 時 failure_ratio 必為 NULL，否則等於 failed_count / checked_count 且介於 [0, 1]；
-- 4. 已通過品質閘門之快照所有 ERROR 規則 failed_count 必為 0；
-- 5. QUARANTINE 規則之 quarantine_record_count 等於 failed_count，非 QUARANTINE 規則為 0，
--    且隔離總筆數等於 stg_quality_quarantine_records 總列數；
-- 6. passed 與 is_known_limitation 布林語意一致。

WITH row_violations AS (
    SELECT
        'dq_row_invariant_violation' AS violation,
        rule_id AS scope_key
    FROM {{ ref('mart_data_quality_summary') }}
    WHERE failed_count < 0
       OR checked_count < 0
       OR missing_count < 0
       OR scope_total_count < 0
       OR failed_count > checked_count
       OR checked_count + missing_count <> scope_total_count
       OR {{ ratio_mismatch('failure_ratio', 'failed_count', 'checked_count') }}
       OR passed <> (failed_count = 0)
       OR (severity = 'ERROR' AND failed_count <> 0)
       OR (severity = 'QUARANTINE' AND quarantine_record_count <> failed_count)
       OR (severity <> 'QUARANTINE' AND quarantine_record_count <> 0)
       OR is_known_limitation <> (severity IN ('WARNING', 'QUARANTINE') AND failed_count > 0)
),
count_violations AS (
    SELECT
        'dq_rule_row_count_mismatch' AS violation,
        'snapshot' AS scope_key
    WHERE (SELECT COUNT(*) FROM {{ ref('mart_data_quality_summary') }})
       <> (SELECT COUNT(*) FROM {{ ref('stg_quality_rule_results') }})
),
quarantine_total_violations AS (
    SELECT
        'dq_quarantine_total_mismatch' AS violation,
        'snapshot' AS scope_key
    WHERE COALESCE((SELECT SUM(quarantine_record_count) FROM {{ ref('mart_data_quality_summary') }}), 0)
       <> (SELECT COUNT(*) FROM {{ ref('stg_quality_quarantine_records') }})
)
SELECT violation, scope_key FROM row_violations
UNION ALL
SELECT violation, scope_key FROM count_violations
UNION ALL
SELECT violation, scope_key FROM quarantine_total_violations
