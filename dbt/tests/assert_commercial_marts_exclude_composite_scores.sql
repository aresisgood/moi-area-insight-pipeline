-- 依 docs/spec.md 與 issue #7，商業 Gold mart 不得產生任何單一綜合選址分數、
-- 加權合成指標、排名或推薦等級欄位；每個透明指標皆須可獨立解釋與獨立排序。
-- 顯式宣告 depends_on 確保此測試於全部商業 mart 建置完成後才執行。
-- depends_on: {{ ref('mart_township_household_profile') }}
-- depends_on: {{ ref('mart_county_household_profile') }}
-- depends_on: {{ ref('mart_township_service_demand_proxy') }}
-- depends_on: {{ ref('mart_township_operational_risk_exposure') }}
-- depends_on: {{ ref('mart_data_quality_summary') }}

SELECT
    table_schema,
    table_name,
    column_name
FROM information_schema.columns
WHERE table_schema = '{{ target.schema }}'
  AND table_name LIKE 'mart_%'
  AND (
      LOWER(column_name) LIKE '%score%'
      OR LOWER(column_name) LIKE '%index%'
      OR LOWER(column_name) LIKE '%rank%'
      OR LOWER(column_name) LIKE '%weight%'
      OR LOWER(column_name) LIKE '%composite%'
      OR LOWER(column_name) LIKE '%recommend%'
      OR LOWER(column_name) LIKE '%grade%'
      OR LOWER(column_name) LIKE '%tier%'
  )
