-- 依 docs/adr/0005，於 dbt build 階段驗證目標商業 schema（含所有商業 staging 檢視與
-- 商業 Gold mart，排除內部 metadata 表 builds）皆不含原住民身分、身心障礙或低收入相關欄位。
-- 顯式宣告 depends_on 確保此測試於相關模型建置完成後才執行。
-- depends_on: {{ ref('stg_silver_households') }}
-- depends_on: {{ ref('stg_silver_persons') }}
-- depends_on: {{ ref('stg_silver_area_units') }}
-- depends_on: {{ ref('stg_quality_rule_results') }}
-- depends_on: {{ ref('stg_quality_quarantine_records') }}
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
  AND table_name <> 'builds'
  AND (
      LOWER(column_name) LIKE '%disability%'
      OR LOWER(column_name) LIKE '%low_type%'
      OR LOWER(column_name) LIKE '%low_income%'
      OR LOWER(column_name) LIKE '%indigenous%'
      OR LOWER(column_name) LIKE '%aboriginal%'
  )
