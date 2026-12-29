# 完整快照執行證據（資料版本：`2023H1`）

> **資料來源與使用聲明**：資料來源：內政部社會經濟資料服務平台（已加工聚合；模擬資料不代表真實母體或實際商業結果）
> 本文件僅包含彙整後的執行指標、對帳數字、品質規則摘要與血緣結構，
> 不包含任何原始 CSV、來源 PDF、完整 Parquet、DuckDB 檔或個別來源資料列。

## 使用限制

- 資料來源與加工標示：本產品源自內政部社會經濟資料服務平台「112 年人＋建物＋地理資訊模擬資料」，經批次管線加工彙整為區域洞察資料產品。
- 模擬資料限制：僅供展示資料工程方法與區域背景比較，不代表真實臺灣人口、即時市場資料、實際消費或銷售預測；服務需求代理指標為替代量測，營運風險暴露不表示災害發生機率或預期損失。
- 粒度與模型界線：區域單元以鄉鎮市區代碼為主（縣市供總覽），不等同門市商圈或實際服務半徑；屋齡、面積、用途、建材與環境標記為附著於模擬家戶之戶籍所在建物屬性，來源無建物唯一識別碼，不得推論為唯一建物數。
- 治理與缺值原則：商業資料市集排除敏感身分屬性（原住民身分、身心障礙、低收入身分）；排序僅針對單一透明指標，不提供綜合分數；NULL、未知代碼與 QUARANTINE 隔離值退出對應有效母數，絕不自動猜測改值。

## 1. 執行環境

| 項目 | 實測規格 / 版本 |
| --- | --- |
| 產生時間（UTC） | `2026-12-29T11:10:06.484926+00:00` |
| 資料版本 / 基準日 | `2023H1` / `2023-06-30` |
| 作業系統 | `Windows 11 (AMD64)` |
| CPU / 邏輯核心 | `AMD64 Family 25 Model 97 Stepping 2, AuthenticAMD` / `12` |
| 記憶體 | `31.66 GB` |
| Python / 管線版本 | `3.12.14` / `0.1.0` |
| DuckDB / PyArrow | `1.5.5` / `17.0.0` |
| dbt-core / dbt-duckdb | `1.10.23` / `1.11.0` |
| Prefect / Streamlit | `2.20.25` / `1.62.0` |

## 2. 三種執行證據總覽

| 情境 | Run ID | 狀態 / 結果 | 總耗時（秒） | 發布版本狀態 |
| --- | --- | --- | ---: | --- |
| 1. 完整快照成功發布 | `118a2a9fc16a496f9fb86757ec9780ea` | `succeeded` / `published` | 25.703 | 發布 `rel_2023H1_6c10405a449c_31e6b1f4` |
| 2. 相同來源冪等重跑 | `11ddfd2146154358b07455359b39af43` | `succeeded` / `idempotent_reused` | 1.250 | 維持 `rel_2023H1_6c10405a449c_31e6b1f4`（快照數 1→1、版本數 1→1） |
| 3. 品質失敗保護（獨立合成 ERROR） | `ebd6984a4f30476bb36be148bb45d86b` | `failed` / `quality_failed` | 0.625 | 保護既有 `rel_2023H1_6c10405a449c_31e6b1f4` 未被覆蓋 |

### 2.1 成功執行各 Prefect 任務耗時

| 步驟（Prefect Task） | 狀態 | 嘗試次數 | 耗時（秒） | 佔總耗時比例 |
| --- | --- | ---: | ---: | ---: |
| `bronze_ingest` | `completed` | 1 | 1.156 | 4.5% |
| `silver_build` | `completed` | 1 | 7.688 | 29.9% |
| `quality_gate` | `completed` | 1 | 8.547 | 33.3% |
| `gold_build` | `completed` | 1 | 7.797 | 30.3% |
| `commercial_lineage_audit` | `completed` | 1 | 0.140 | 0.5% |
| `register_candidate` | `completed` | 1 | 0.156 | 0.6% |
| `promote_release` | `completed` | 1 | 0.188 | 0.7% |
| **總耗時** | `succeeded` | — | **25.703** | **100.0%** |

### 2.2 冪等重跑驗證結果

- 來源檔名：`moi_people_house_dtl_simulation.csv`（SHA-256：`6c10405a449c10b12c536a114d78d42063014529c231156b05d0a25445d027a7`）
- Bronze 快照數維持不變：`True`（`1` → `1`）
- Release 數維持不變：`True`（`1` → `1`）
- 目前合格版本維持不變：`True`（`rel_2023H1_6c10405a449c_31e6b1f4`）
- 已發布 Gold Parquet 檔案雜湊完全一致：`True`
- 仍留存可稽核執行紀錄（累計 run 數：`2`）

### 2.3 品質失敗與舊版本保護驗證結果

- 測試方式：以獨立生成之合成 fixture 注入重複 person_sn（結構性 ERROR），完全不讀取或抽樣官方資料列
- 執行結果：`status=failed`、`outcome=quality_failed`
- 觸發之結構性 ERROR 規則：`person_sn_unique`（共 1 項）
- 既有目前合格版本未被覆蓋：`True`（保護版本 `rel_2023H1_6c10405a449c_31e6b1f4` → 執行後 `rel_2023H1_6c10405a449c_31e6b1f4`）
- 已發布 Gold Parquet 檔案雜湊完全未更動：`True`
- 失敗執行亦留存稽核紀錄（累計 run 數：`3`）

## 3. 輸入與輸出大小與壓縮比

| 層級 / 檔案 | 大小 | 備註 |
| --- | ---: | --- |
| 原始來源 CSV（`moi_people_house_dtl_simulation.csv`） | 347.71 MiB (364,604,418 bytes) | 單一官方快照（僅留本機） |
| Bronze 不可變複本 | 347.71 MiB (364,604,418 bytes) | 保留原始位元組，不做修改 |
| Silver：`area_units.parquet` | 1.82 KiB (1,868 bytes) | Parquet 欄式儲存 |
| Silver：`simulated_households.parquet` | 11.09 MiB (11,624,619 bytes) | Parquet 欄式儲存 |
| Silver：`simulated_persons.parquet` | 27.74 MiB (29,084,643 bytes) | Parquet 欄式儲存 |
| **Silver Parquet 合計** | **38.83 MiB (40,711,130 bytes)** | 約為來源 CSV 大小的 **11.17%** |
| Quality：`quality_quarantine_records.parquet` | 131.84 KiB (135,006 bytes) | 品質規則與欄位級隔離紀錄 |
| Quality：`quality_rule_results.parquet` | 7.91 KiB (8,096 bytes) | 品質規則與欄位級隔離紀錄 |
| **Quality Parquet 合計** | **139.75 KiB (143,102 bytes)** | — |
| Gold：`mart_county_household_profile.parquet` | 4.54 KiB (4,650 bytes) | 鄉鎮市區／縣市／品質彙整 mart |
| Gold：`mart_data_quality_summary.parquet` | 5.69 KiB (5,829 bytes) | 鄉鎮市區／縣市／品質彙整 mart |
| Gold：`mart_township_household_profile.parquet` | 30.39 KiB (31,121 bytes) | 鄉鎮市區／縣市／品質彙整 mart |
| Gold：`mart_township_operational_risk_exposure.parquet` | 19.96 KiB (20,437 bytes) | 鄉鎮市區／縣市／品質彙整 mart |
| Gold：`mart_township_service_demand_proxy.parquet` | 88.19 KiB (90,305 bytes) | 鄉鎮市區／縣市／品質彙整 mart |
| **Gold Parquet 合計** | **148.77 KiB (152,342 bytes)** | 約為來源 CSV 大小的 **0.0418%** |
| 本機 DuckDB（含 metadata 與 published Gold） | 9.51 MiB (9,973,760 bytes) | 僅留本機 |

## 4. 快照對帳結果

> 本對帳數字為此快照版本實測結果，僅作該版本證據留存，未硬編碼為所有未來版本之通用規則。

| 對帳項目 | 實測列數 / 數量 | 驗證狀態 |
| --- | ---: | --- |
| 來源 CSV 資料列數（Bronze） | 2,337,328 | 快照 SHA-256：`6c10405a449c10b12c536a114d78d42063014529c231156b05d0a25445d027a7` |
| 唯一模擬人口數（`simulated_persons`） | 2,337,328 | 與來源列數一致：`True` |
| 唯一模擬家戶數（`simulated_households`） | 1,204,202 | 每戶唯一 `household_sn`，同戶屬性一致 |
| 有效區域單元數（鄉鎮市區 `area_units`） | 368 | 排除 NULL 與代碼 `99` |
| 有效縣市數（`coun_cd`） | 22 | 供縣市總覽彙整 |
| Gold：`mart_county_household_profile` | 154 | 已發布至 `gold_published` |
| Gold：`mart_data_quality_summary` | 21 | 已發布至 `gold_published` |
| Gold：`mart_township_household_profile` | 2,576 | 已發布至 `gold_published` |
| Gold：`mart_township_operational_risk_exposure` | 368 | 已發布至 `gold_published` |
| Gold：`mart_township_service_demand_proxy` | 368 | 已發布至 `gold_published` |

## 5. 自動品質規則與三級品質閘門結果

- 品質閘門總判定：**`PASSED`**（品質評估 Run ID：`827ef3477632411baff85bcd1067a8a5`）
- 自動品質規則總數：**21** 條
  - `ERROR`：7 條（失敗 **0** 條）
  - `QUARANTINE`：8 條（觸發 **4** 條，累計欄位級隔離紀錄 **25,089** 筆）
  - `WARNING`：6 條（觸發 **4** 條）

| 嚴重度 | 規則代碼 | 檢核實體 | 受影響欄位 | 有效檢查數 | 觸發 / 失敗數 | 比率 | 狀態 |
| --- | --- | --- | --- | ---: | ---: | ---: | --- |
| `ERROR` | `person_sn_not_null` | `simulated_persons` | `person_sn` | 2,337,328 | 0 | 0.0000% | 通過 |
| `ERROR` | `household_sn_not_null` | `simulated_households` | `household_sn` | 2,337,328 | 0 | 0.0000% | 通過 |
| `ERROR` | `person_sn_unique` | `simulated_persons` | `person_sn` | 2,337,328 | 0 | 0.0000% | 通過 |
| `ERROR` | `household_address_consistent` | `simulated_households` | `coun_cd,addr_city_cd,addr_village_cd` | 1,204,202 | 0 | 0.0000% | 通過 |
| `ERROR` | `household_profile_consistent` | `simulated_households` | `household_type_cd,low_type_cd` | 1,204,202 | 0 | 0.0000% | 通過 |
| `ERROR` | `household_building_consistent` | `simulated_households` | `floor_group_cd,purpose_group_cd,materials_group_cd,b_area,b_age,is_in_active_fault,is_in_lique_faction,is_in_dip_slope` | 1,204,202 | 0 | 0.0000% | 通過 |
| `ERROR` | `area_unit_county_consistent` | `area_units` | `addr_city_cd` | 368 | 0 | 0.0000% | 通過 |
| `QUARANTINE` | `birthday_after_reference_date` | `simulated_persons` | `birthday_date` | 2,337,328 | 5,175 | 0.2214% | 已記錄 |
| `QUARANTINE` | `movein_before_birthday` | `simulated_persons` | `movein_date` | 2,337,328 | 447 | 0.0191% | 已記錄 |
| `QUARANTINE` | `first_child_birthday_before_birthday` | `simulated_persons` | `first_child_birthday` | 1,418,362 | 17,807 | 1.2555% | 已記錄 |
| `QUARANTINE` | `first_own_house_year_before_birth_year` | `simulated_persons` | `first_own_house_year` | 808,508 | 1,660 | 0.2053% | 已記錄 |
| `QUARANTINE` | `negative_move_cnt` | `simulated_persons` | `move_cnt` | 2,337,328 | 0 | 0.0000% | 通過 |
| `QUARANTINE` | `negative_child_cnt` | `simulated_persons` | `child_cnt` | 2,302,249 | 0 | 0.0000% | 通過 |
| `QUARANTINE` | `negative_b_age` | `simulated_households` | `b_age` | 1,041,608 | 0 | 0.0000% | 通過 |
| `QUARANTINE` | `negative_b_area` | `simulated_households` | `b_area` | 1,084,842 | 0 | 0.0000% | 通過 |
| `WARNING` | `known_source_doc_discrepancy` | `source_schema` | `disability_lv` | 29 | 1 | 3.4483% | 已記錄 |
| `WARNING` | `missing_area_unit_code` | `simulated_households` | `coun_cd,addr_city_cd` | 1,204,202 | 0 | 0.0000% | 通過 |
| `WARNING` | `missing_village_code` | `simulated_households` | `addr_village_cd` | 1,204,202 | 0 | 0.0000% | 通過 |
| `WARNING` | `missing_building_attributes` | `simulated_households` | `floor_group_cd,purpose_group_cd,materials_group_cd,b_area,b_age` | 1,204,202 | 163,690 | 13.5932% | 已記錄 |
| `WARNING` | `missing_hazard_flags` | `simulated_households` | `is_in_active_fault,is_in_lique_faction,is_in_dip_slope` | 1,204,202 | 9,104 | 0.7560% | 已記錄 |
| `WARNING` | `missing_person_attributes` | `simulated_persons` | `gender_cd,birthday_date,birth_place_cd,education_cd,marriage_cd,living_type_cd,disability_lv,move_cnt,movein_date,first_child_birthday,first_own_house_year,child_cnt,is_living_same_county,having_house_type_cd` | 2,337,328 | 1,739,298 | 74.4139% | 已記錄 |

## 6. dbt Lineage 與商業治理稽核

- 商業資料市集敏感欄位排除稽核（ADR-0005）：**`PASS`**
- dbt 自動化資料測試數（`dbt build`）：**170** 項
- 商業 Gold mart：`mart_county_household_profile`, `mart_township_household_profile`, `mart_township_operational_risk_exposure`, `mart_township_service_demand_proxy`
- 稽核覆蓋之上游血緣節點數：12 個

```mermaid
flowchart LR
    mart_township_household_profile["mart_township_household_profile"] --> mart_county_household_profile["mart_county_household_profile"]
    quality_quality_quarantine_records["quality.quality_quarantine_records"] --> stg_quality_quarantine_records["stg_quality_quarantine_records"]
    quality_quality_rule_results["quality.quality_rule_results"] --> stg_quality_rule_results["stg_quality_rule_results"]
    silver_area_units["silver.area_units"] --> stg_silver_area_units["stg_silver_area_units"]
    silver_simulated_households["silver.simulated_households"] --> stg_silver_households["stg_silver_households"]
    silver_simulated_persons["silver.simulated_persons"] --> stg_silver_persons["stg_silver_persons"]
    stg_quality_quarantine_records["stg_quality_quarantine_records"] --> mart_data_quality_summary["mart_data_quality_summary"]
    stg_quality_quarantine_records["stg_quality_quarantine_records"] --> mart_township_service_demand_proxy["mart_township_service_demand_proxy"]
    stg_quality_rule_results["stg_quality_rule_results"] --> mart_data_quality_summary["mart_data_quality_summary"]
    stg_silver_area_units["stg_silver_area_units"] --> mart_data_quality_summary["mart_data_quality_summary"]
    stg_silver_area_units["stg_silver_area_units"] --> mart_township_household_profile["mart_township_household_profile"]
    stg_silver_area_units["stg_silver_area_units"] --> mart_township_operational_risk_exposure["mart_township_operational_risk_exposure"]
    stg_silver_area_units["stg_silver_area_units"] --> mart_township_service_demand_proxy["mart_township_service_demand_proxy"]
    stg_silver_households["stg_silver_households"] --> mart_data_quality_summary["mart_data_quality_summary"]
    stg_silver_households["stg_silver_households"] --> mart_township_household_profile["mart_township_household_profile"]
    stg_silver_households["stg_silver_households"] --> mart_township_operational_risk_exposure["mart_township_operational_risk_exposure"]
    stg_silver_households["stg_silver_households"] --> mart_township_service_demand_proxy["mart_township_service_demand_proxy"]
    stg_silver_persons["stg_silver_persons"] --> mart_data_quality_summary["mart_data_quality_summary"]
    stg_silver_persons["stg_silver_persons"] --> mart_township_service_demand_proxy["mart_township_service_demand_proxy"]
```
