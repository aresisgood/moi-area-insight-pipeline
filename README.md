# MOI Area Insight Pipeline — 商業據點營運與區域洞察資料產品

> **資料來源與使用聲明**：本專案以內政部社會經濟資料服務平台「112 年人＋建物＋地理資訊模擬資料」為來源，經批次資料管線**加工彙整**為區域洞察資料產品。所有公開證據與聚合成果僅用於展示資料工程方法與區域背景比較，**模擬資料不代表真實臺灣人口、即時市場或實際商業結果**。

## 1. 專案定位與為何這是資料工程作品

本專案將一份約 347.71 MiB（364,604,418 bytes）、2,337,328 列、29 欄的官方模擬資料快照，建成**可重跑、可驗證、可追溯**的商業據點營運與區域洞察批次資料產品。

這是初階資料工程師的面試作品——**商業營運經驗是使用情境，可靠資料管線才是主體**。作品重點不在一次性 EDA、圖表或任意權重的選址分數，而是完整落地以下資料工程能力：

- **顯式來源契約與不可變 Bronze**：以全字串顯式映射與型別驗證阻擋異常檔案，以 SHA-256 辨識相同、新年度與同年度修正版快照。
- **粒度分離的 Silver 欄式建模**：將模擬人口（`person_sn`）、模擬家戶（`household_sn`）與區域單元（`addr_city_cd`）分離為 Parquet 模型，避免同戶屬性在人口層級重複計算。
- **三級品質閘門（ERROR／QUARANTINE／WARNING）**：結構性問題阻擋發布；跨欄位邏輯異常保留原值並以欄位級隔離退出相應母數；合法缺值與官方文件差異顯式揭露。
- **dbt Gold 轉換、自動化測試與商業治理稽核**：每個比率並列分子、有效母數與缺值數，並於 dbt lineage 與 schema 層自動驗證商業市集排除敏感身分屬性。
- **Prefect 批次編排與發布保護**：候選版本（`gold_candidate`）通過品質閘門與血緣稽核後才原子切換為目前合格版本（`gold_published`）；失敗版本絕不覆蓋既有的合格資料。
- **唯讀 Streamlit 展示層與容器化可重現環境**：展示層只能讀取已發布 Gold 與發布 metadata；完整流程以 `uv` 鎖定依賴、Docker 驗證並於 GitHub Actions CI 自動把關。

---

## 2. 商業使用情境與不得過度宣稱的界線

### 使用情境

面向商場或連鎖據點的營運與展店分析人員，提供品質受控、可追溯至來源快照的**區域洞察資料產品**，協助比較不同鄉鎮市區與縣市的：

1. **家戶輪廓**：7 類家戶型態（單人戶、夫婦戶、單親戶、核心戶、祖孫戶、三代戶、其他）分布。
2. **服務需求代理指標**：家庭型態、年齡區間，以及戶籍所在建物之屋齡、面積、用途與建材摘要。
3. **營運風險暴露**：戶籍所在建物落入活動斷層帶、土壤液化潛勢區（低／中／高）與順逆向坡標記的聚合比率。
4. **資料品質摘要與限制**：各品質規則檢查筆數、觸發／隔離筆數與已知來源限制。

### 明確界線（對應 [CONTEXT.md](CONTEXT.md)）

- **不是展店推薦系統或選址模型**：不提供單一綜合選址分數或任意權重模型；排序僅能針對使用者明確選擇的單一透明指標。
- **不是真實市場或消費預測**：**服務需求代理指標**是以家庭型態、年齡與住宅特徵推估的替代量測，不代表真實消費需求或銷售預測。
- **不是災害機率評估**：**營運風險暴露**僅彙整環境暴露標記比率，不代表災害發生機率或預期損失。
- **區域單元不等同商圈**：主要統計範圍為鄉鎮市區代碼（縣市僅供總覽），不等同於門市商圈或實際服務半徑。
- **敏感身分不進商業市集**：原住民身分、身心障礙（`disability_lv`）與低收入身分（`low_type_cd`）不得用於商業區域比較、排序或價值判斷（見 [ADR-0005](docs/adr/0005-exclude-sensitive-identity-from-commercial-marts.md)）。

---

## 3. 架構圖與 Bronze／Silver／Gold 流程

本專案採**單機優先批次 OLAP** 架構：Python（資料契約與管線邏輯）+ DuckDB（嵌入式分析引擎）+ Parquet（欄式儲存）+ dbt（SQL 轉換、測試與血緣）+ Prefect（流程編排與重試）+ Docker（一致環境）+ Streamlit（唯讀展示層）。

```mermaid
flowchart LR
    RAW["官方來源 CSV<br/>(僅留本機 data/raw/)"] --> CONTRACT["顯式資料契約驗證<br/>29 欄 / 型別 / 檔名"]
    CONTRACT --> BRONZE["Bronze 不可變快照<br/>SHA-256 / Manifest / 取代關係"]
    BRONZE --> SILVER["Silver Parquet 模型<br/>simulated_persons / simulated_households / area_units"]
    SILVER --> QGATE["三級品質閘門<br/>ERROR / QUARANTINE / WARNING"]
    QGATE -- "ERROR > 0<br/>阻擋發布" --> PROTECT["保留既有 gold_published<br/>留存失敗 run_manifest"]
    QGATE -- "ERROR = 0" --> CANDIDATE["dbt build -> gold_candidate<br/>5 張 Gold Mart + 170 項測試"]
    CANDIDATE --> AUDIT["商業 Lineage 敏感欄位稽核<br/>(ADR-0005)"]
    AUDIT -- "PASS" --> PROMOTE["原子切換發布<br/>gold_published + current_release.json"]
    PROMOTE --> DASH["唯讀 Streamlit Dashboard<br/>縣市總覽 / 鄉鎮明細 / 品質 / 聚合匯出"]
```

---

## 4. 官方資料取得方式、同意書提醒與不轉傳政策

### 資料取得方式

1. 前往內政部[社會經濟資料服務平台](https://segis.moi.gov.tw/STATCloud/BigData)，閱讀並同意官方資料使用同意書。
2. 下載「112 年人＋建物＋地理資訊模擬資料」CSV 檔（`moi_people_house_dtl_simulation.csv`）與成果報告 PDF。
3. 將檔案放至本機 `data/raw/` 目錄（此目錄已列入 `.gitignore` 與 `.dockerignore`）。

### 不轉傳政策與公開聲明（見 [ADR-0003](docs/adr/0003-official-source-remains-local.md) 與 [data/README.md](data/README.md)）

- 本儲存庫、Docker image 與公開 release **絕不包含**任何原始 CSV、來源 PDF、完整 Parquet、DuckDB 資料庫檔，或自官方來源抽樣的個別資料列。
- 公開 CI 與測試完全使用獨立生成、沿用相同 29 欄 schema 與邊界案例的合成 fixture（`src/moi_pipeline/fixtures.py`），不讀取官方檔案。
- 本儲存庫內的 CI 工作流（`sensitive-file-scan`）自動掃描受限副檔名與超過 5 MB 的追蹤檔案，從工程端防止誤提交。
- 所有公開聚合成果與證據文件皆標示來源為**內政部社會經濟資料服務平台**、**資料已加工**，並聲明**模擬資料不代表真實母體或實際商業結果**。

---

## 5. 快速開始與完整資料執行方式

### 5.1 無需官方資料：本機測試與縮小端到端驗證

本專案使用 [uv](https://docs.astral.sh/uv/) 鎖定相依套件（`pyproject.toml` + `uv.lock`），Python 版本為 `>=3.11,<3.13`。

```bash
# 1. 依鎖定檔建立乾淨環境
uv sync --frozen --extra dev

# 2. 靜態檢查與完整測試套件（單元、管線、品質、Gold、編排、Dashboard、證據）
uv run ruff check .
uv run pytest -q

# 3. 以獨立合成 fixture 驗證成功發布、冪等重跑與品質失敗保護三種端到端情境
uv run python -m moi_pipeline.pipeline verify-ci-e2e --work-dir .tmp-e2e --households 20
```

### 5.2 Docker 一致環境與 Smoke Test

```bash
# 建置乾淨映像檔（不含 data/raw 或受限檔案）
docker build -t moi-area-insight-pipeline:smoke .

# 執行乾淨映像檔檢查 + 縮小端到端管線 + Streamlit /_stcore/health 與唯讀驗證
docker run --rm -e PREFECT_HOME=/tmp/moi-prefect-home moi-area-insight-pipeline:smoke \
  python -m moi_pipeline.docker_smoke --households 15 --port 8501
```

### 5.3 本機執行完整官方快照與啟動 Dashboard

取得官方資料並放入 `data/raw/moi_people_house_dtl_simulation.csv` 後：

```bash
# 1. 建立本機設定檔（config/config.yaml 已列入 .gitignore）
cp config/config.example.yaml config/config.yaml
# 編輯 config/config.yaml，將 data_version 設為 "2023H1"（reference_date 預設為 "2023-06-30"）

# 2. 單一入口執行完整快照批次管線並自動發布目前合格版本
uv run moi-run-pipeline run \
  --source data/raw/moi_people_house_dtl_simulation.csv \
  --data-version 2023H1 \
  --config config/config.yaml

# 3. （選配）一次重現成功、冪等重跑與品質失敗保護三種證據並產出公開報告
uv run python -m moi_pipeline.evidence collect \
  --source data/raw/moi_people_house_dtl_simulation.csv \
  --data-version 2023H1 \
  --config config/config.yaml \
  --out-json docs/evidence/2023H1_full_snapshot_evidence.json \
  --out-md docs/evidence/2023H1_full_snapshot_evidence.md

# 4. 啟動唯讀 Streamlit Dashboard（僅讀取 gold_published）
uv run streamlit run src/moi_pipeline/dashboard/app.py
```

或使用 Docker Compose 唯讀掛載 `./data` 啟動 Dashboard：

```bash
docker compose up dashboard
```

---

## 6. 資料模型、粒度與不建立建物實體的理由

### 分層模型與粒度

| 層級 | 模型 / 資料表 | 主鍵 / 粒度 | 說明 |
| --- | --- | --- | --- |
| Bronze | `bronze.snapshots` + 不可變 CSV | `snapshot_id` (`<version>_<sha256[:12]>`) | 保存原始位元組、SHA-256、檔名、基準日、列數、取代關係與已知文件差異 |
| Silver | `simulated_persons.parquet` | 唯一 `person_sn` | 模擬人口屬性（14 欄）+ 外鍵 `household_sn` + 快照血緣欄位 |
| Silver | `simulated_households.parquet` | 唯一 `household_sn` | 模擬家戶屬性（5 欄）+ **戶籍所在建物屬性**（8 欄），驗證同戶一致 |
| Silver | `area_units.parquet` | 唯一有效 `addr_city_cd` | 主要區域單元（鄉鎮市區代碼，保留前導零），附 `coun_cd`，排除 NULL 與 `99` |
| Silver (選配) | `area_villages.parquet` | 唯一有效 `addr_village_cd` | 僅於本機明確啟用 `include_village: true` 時產出，非預設公開粒度 |
| Gold (商業) | `mart_township_household_profile` | `(snapshot_id, addr_city_cd, household_type_cd)` | 鄉鎮市區 7 類家戶型態分子、有效母數、缺值數與比率 |
| Gold (商業) | `mart_county_household_profile` | `(snapshot_id, coun_cd, household_type_cd)` | 由鄉鎮市區明細上捲重算的縣市總覽，確保完全對帳 |
| Gold (商業) | `mart_township_service_demand_proxy` | `(snapshot_id, addr_city_cd)` | 家庭型態、年齡區間與住宅概況代理指標（排除隔離欄位進入母數） |
| Gold (商業) | `mart_township_operational_risk_exposure` | `(snapshot_id, addr_city_cd)` | 活動斷層、土壤液化（低／中／高）與順逆向坡暴露標記比率 |
| Gold (品質) | `mart_data_quality_summary` | `(snapshot_id, run_id, rule_id)` | 最新一次品質閘門各規則檢查數、失敗／隔離數、失敗比率與已知限制 |

### 關鍵建模決策

1. **為何不建立建物實體（`dim_building`）？**
   原始資料完全沒有建物唯一識別碼（`building_id`）。面積（`b_area`）、屋齡（`b_age`）、用途（`purpose_group_cd`）、建材（`materials_group_cd`）與環境標記只保證同一個 `household_sn` 內一致，無法判斷不同家戶是否位於同一棟大樓或同一門牌。若硬建建物實體，會錯誤假設「一戶等於一棟建物」並扭曲建物計數。因此本專案將其建模為附著於模擬家戶的**戶籍所在建物屬性**。
2. **為何以鄉鎮市區為主要區域單元，不預設公開村里？**
   鄉鎮市區（368 區）兼顧商業營運比較與聚合保護；縣市（22 縣市）供高層總覽；村里粒度在本機以 `include_village` 選配保留，但因官方未隨附村里代碼對照檔且細粒度聚合易增加再識別疑慮，故不納入預設公開輸出。
3. **文件與實檔欄名差異（[ADR-0006](docs/adr/0006-canonical-column-name-disability-lv.md)）**
   官方成果報告 V1.0 表 11 將身心障礙欄位記為 `new_disability_category`，實際釋出 CSV 標頭為 `disability_lv`。管線採 `disability_lv` 為唯一正式欄名，不同時維護兩套別名；此差異以結構化 metadata 與 `WARNING` 規則留存，若未來來源改名將由契約直接擋下並提示 ADR 決策。
4. **敏感身分屬性治理（[ADR-0005](docs/adr/0005-exclude-sensitive-identity-from-commercial-marts.md)）**
   `disability_lv` 與 `low_type_cd`（以及任何含 `indigenous`／`aboriginal`／`disability`／`low_income` 模式之欄名）僅存在於 Bronze／Silver 與品質檢核，**嚴格排除於所有商業 Gold mart 的 schema、SQL 參照與 dbt 上游血緣之外**，並由自動化 `audit_commercial_lineage` 任務與 dbt 測試雙重強制執行。

---

## 7. 品質規則、已知來源問題與失敗發布保護

### 三級品質閘門（見 [ADR-0004](docs/adr/0004-preserve-and-flag-source-anomalies.md)）

管線共實作 **21 條自動品質規則**（不含選配村里規則時；啟用 `include_village` 為 22 條），並遵守「**保留原值、欄位級隔離、絕不自動猜測改值**」原則：

- **`ERROR`（7 條，阻擋發布）**：`person_sn`／`household_sn` 非空、`person_sn` 唯一、同戶地址／家戶屬性／建物屬性一致、有效鄉鎮市區僅對應單一縣市。任一筆失敗即判定品質閘門失敗並中止發布。
- **`QUARANTINE`（8 條，欄位級隔離）**：出生日期晚於資料基準日、遷入早於出生、第一胎生日早於本人出生、初次持屋年份早於出生年份，以及遷徙次數／子女數／屋齡／面積負值。異常值保留於 Bronze／Silver，同時寫入欄位級隔離表 `quality_quarantine_records.parquet`，使受影響欄位退出對應 Gold 指標的有效母數而不刪除整列。
- **`WARNING`（6 條，揭露限制）**：官方文件欄名差異（ADR-0006）以及區域代碼、村里代碼、建物屬性、環境暴露標記、人口屬性的合法缺值／官方未知代碼（`99`、`6`、`2`、`4` 等）。允許發布，但於 Gold 與 Dashboard 明確揭露有效母數與缺值數。

### 候選版本與失敗發布保護

- `dbt build` 一律寫入獨立候選 schema（`gold_candidate`），並先通過商業 lineage 稽核後才登錄為 `candidate` release。
- 唯有完全合格的候選版本才會以交易方式原子更新 `gold_published` schema、`pipeline.current_release` 資料表與 `current_release.json`。
- 當後續送入含結構性 `ERROR` 的來源時，管線快速失敗（確定性錯誤不無效重試），留存失敗的 `run_manifest.json` 供稽核，**既有的目前合格版本與已發布 Gold 內容完全不受影響**。

---

## 8. dbt Lineage、Prefect 執行、CI 與 Dashboard 證據

### dbt Lineage 與自動化測試

於完整官方快照 `2023H1` 上，`dbt build` 執行 **170 項自動化資料測試**全數通過，商業 lineage 稽核（`audit_commercial_lineage`）針對 4 張商業 Gold mart 與 12 個上游血緣節點驗證為 **`PASS`**（零敏感欄位、零 `SELECT *`）：

```mermaid
flowchart LR
    silver_area_units["silver.area_units"] --> stg_silver_area_units["stg_silver_area_units"]
    silver_simulated_households["silver.simulated_households"] --> stg_silver_households["stg_silver_households"]
    silver_simulated_persons["silver.simulated_persons"] --> stg_silver_persons["stg_silver_persons"]
    quality_rule["quality.quality_rule_results"] --> stg_quality_rule["stg_quality_rule_results"]
    quality_quar["quality.quality_quarantine_records"] --> stg_quality_quar["stg_quality_quarantine_records"]

    stg_silver_area_units --> mart_thp["mart_township_household_profile"]
    stg_silver_households --> mart_thp
    mart_thp --> mart_chp["mart_county_household_profile"]

    stg_silver_area_units --> mart_sdp["mart_township_service_demand_proxy"]
    stg_silver_households --> mart_sdp
    stg_silver_persons --> mart_sdp
    stg_quality_quar --> mart_sdp

    stg_silver_area_units --> mart_ore["mart_township_operational_risk_exposure"]
    stg_silver_households --> mart_ore

    stg_silver_area_units --> mart_dqs["mart_data_quality_summary"]
    stg_silver_households --> mart_dqs
    stg_silver_persons --> mart_dqs
    stg_quality_rule --> mart_dqs
    stg_quality_quar --> mart_dqs
```

### Prefect 三種執行證據

完整實測報告已留存於 [docs/evidence/2023H1_full_snapshot_evidence.md](docs/evidence/2023H1_full_snapshot_evidence.md) 與結構化 JSON [docs/evidence/2023H1_full_snapshot_evidence.json](docs/evidence/2023H1_full_snapshot_evidence.json)：

| 情境 | Run ID | 結果 | 總耗時（秒） | 驗證結論 |
| --- | --- | --- | ---: | --- |
| 1. 完整官方快照成功發布 | `118a2a9fc16a496f9fb86757ec9780ea` | `succeeded` / `published` | 25.703 | 發布 `rel_2023H1_6c10405a449c_31e6b1f4` |
| 2. 相同來源冪等重跑 | `11ddfd2146154358b07455359b39af43` | `succeeded` / `idempotent_reused` | 1.250 | 快照數 `1→1`、版本數 `1→1`、Gold SHA-256 一致、留存稽核紀錄 |
| 3. 品質失敗保護（獨立合成 ERROR） | `ebd6984a4f30476bb36be148bb45d86b` | `failed` / `quality_failed` | 0.625 | 攔截 `person_sn_unique`，既有 `rel_2023H1_6c10405a449c_31e6b1f4` 與 Gold 100% 未被覆蓋 |

### GitHub Actions CI 與唯讀 Dashboard 驗證

- **CI 管線（[.github/workflows/ci.yml](.github/workflows/ci.yml)）**：每次 push／PR 自動執行三項工作——`static-checks-and-tests`（`ruff`、108 項 `pytest`、`dbt build`、`dbt docs generate`、`verify-ci-e2e`）、`docker-smoke-test`（乾淨映像檔建置 + `docker_smoke` 健康檢查）、`sensitive-file-scan`（禁止受限副檔名與 >5 MB 檔案）。
- **唯讀 Dashboard 實測**：以完整已發布的 `2023H1` `data/warehouse.duckdb` 載入並無錯渲染全部 5 個分頁（22 縣市、368 鄉鎮市區、21 條品質規則），並驗證啟動與渲染前後 DuckDB 檔案 SHA-256 完全未更動。

> 以下截圖皆擷取自本機唯讀 Streamlit Dashboard 查詢 `gold_published`（`2023H1`）之**已加工聚合畫面**，不包含任何個別模擬人口或模擬家戶明細列；資料來源為內政部社會經濟資料服務平台，模擬資料不代表真實母體或實際商業結果。

#### Dashboard 總覽與縣市家戶輪廓（版本、品質狀態、使用限制與 22 縣市分布）

![唯讀 Dashboard 總覽與縣市家戶輪廓](docs/assets/dashboard_overview.png)

#### 營運風險暴露明細（單一透明指標排序、並列分子／有效母數／缺值數與聚合匯出）

![鄉鎮市區營運風險暴露明細](docs/assets/dashboard_operational_risk.png)

#### 資料品質摘要與限制（21 條自動品質規則與有效母數／隔離紀錄）

![資料品質摘要與限制](docs/assets/dashboard_quality_summary.png)

---

## 9. 完整快照效能與對帳結果（資料版本：`2023H1`）

> **重要說明**：以下數字為本機在官方 112 年快照（`data_version=2023H1`，`reference_date=2023-06-30`）上**實際量測所得之該版本證據**，未硬編碼為所有未來版本的通用規則。

### 執行環境

- **OS / 硬體**：Windows 11 (AMD64) / AMD Ryzen 5 7500F (6C/12T) / 31.66 GB RAM
- **執行棧**：Python `3.12.14` / DuckDB `1.5.5` / PyArrow `17.0.0` / dbt-core `1.10.23` (`dbt-duckdb 1.11.0`) / Prefect `2.20.25` / Streamlit `1.62.0`

### 各 Prefect 任務耗時（成功完整執行）

| Prefect Task | 狀態 | 耗時（秒） | 佔比 |
| --- | --- | ---: | ---: |
| `bronze_ingest`（SHA-256 + 29 欄契約驗證 + 不可變複本） | `completed` | 1.156 | 4.5% |
| `silver_build`（粒度驗證 + 3 張 Silver Parquet） | `completed` | 7.688 | 29.9% |
| `quality_gate`（21 條規則 + 欄位級隔離輸出） | `completed` | 8.547 | 33.3% |
| `gold_build`（`dbt build` 5 張 Mart + 170 項測試 + Parquet） | `completed` | 7.797 | 30.3% |
| `commercial_lineage_audit`（敏感欄位與 `SELECT *` 稽核） | `completed` | 0.140 | 0.5% |
| `register_candidate`（登錄候選版本 metadata） | `completed` | 0.156 | 0.6% |
| `promote_release`（原子切換 `gold_published`） | `completed` | 0.188 | 0.7% |
| **總耗時** | **`succeeded`** | **25.703** | **100.0%** |

### 輸入／輸出檔案大小與壓縮比

| 層級 | 檔案大小 | 佔原始 CSV 比例 |
| --- | ---: | ---: |
| 原始來源 CSV（`moi_people_house_dtl_simulation.csv`） | 347.71 MiB (364,604,418 bytes) | 100.00% |
| Bronze 不可變複本 | 347.71 MiB (364,604,418 bytes) | 100.00% |
| Silver Parquet 合計（人口 27.74 MiB + 家戶 11.09 MiB + 區域 1.82 KiB） | 38.83 MiB (40,711,130 bytes) | **11.17%**（約 8.96x 壓縮） |
| Quality Parquet 合計（隔離紀錄 131.84 KiB + 規則摘要 7.91 KiB） | 139.75 KiB (143,102 bytes) | 0.04% |
| Gold Parquet 合計（5 張 Mart） | 148.77 KiB (152,342 bytes) | **0.0418%** |
| 本機 DuckDB（metadata + `gold_published`） | 9.51 MiB (9,973,760 bytes) | 2.74% |

### 對帳與自動品質基線（`2023H1` 快照實測）

| 對帳項目 | 實測數量 | 說明 |
| --- | ---: | --- |
| 來源 CSV 資料列數（Bronze） | **2,337,328** | SHA-256：`6c10405a449c...027a7` |
| 唯一模擬人口數（`simulated_persons`） | **2,337,328** | 與來源 1:1 對帳，重複數 0 |
| 唯一模擬家戶數（`simulated_households`） | **1,204,202** | 同戶地址、家戶與建物屬性 0 衝突 |
| 有效區域單元（鄉鎮市區）／有效縣市 | **368** / **22** | 對應臺灣 22 縣市、368 鄉鎮市區 |
| Gold Mart 列數 | 縣市家戶 **154**／鄉鎮家戶 **2,576**／服務代理 **368**／風險暴露 **368**／品質摘要 **21** | 與上層有效區域與家戶型態完全對帳 |

- **自動品質規則（共 21 條）**：
  - `ERROR`：7 條，**0 條失敗**。
  - `QUARANTINE`：8 條，**4 條觸發**，共記錄 **25,089 筆**欄位級隔離（出生晚於基準日 5,175 筆、遷入早於出生 447 筆、第一胎生日早於本人 17,807 筆、初次持屋早於出生年 1,660 筆；4 條負值規則皆為 0 筆）。
  - `WARNING`：6 條，**4 條觸發**（文件欄名差異 1 欄、建物屬性缺值／未知 163,690 戶、環境暴露標記缺值／未知 9,104 戶、人口屬性缺值／未知 1,739,298 人）。

完整 21 條規則明細與逐項耗時請參閱 [docs/evidence/2023H1_full_snapshot_evidence.md](docs/evidence/2023H1_full_snapshot_evidence.md)。

---

## 10. 技術取捨、雲端映射與 Out of Scope

### 為何沒有 Spark、Kafka、CDC 與建物實體？

| 未採用項目 | 決策理由 | 對應紀錄 |
| --- | --- | --- |
| **Spark / 分散式叢集** | 單一快照 347.71 MiB、233 萬列在單機 DuckDB + Parquet 僅需 25.7 秒跑完全條管線；引入叢集只會徒增維運與重現門檻，不符工作負載規模。 | [ADR-0001](docs/adr/0001-local-first-duckdb-parquet.md) |
| **Kafka / 即時串流** | 官方來源是年度靜態快照，沒有持續到達的事件流或低延遲消費需求；硬套串流只會製造虛構架構。 | [ADR-0002](docs/adr/0002-versioned-snapshot-not-streaming.md) |
| **CDC / 每日假異動** | 來源沒有事件時間、異動日誌（WAL／binlog）或增量標記，使用版本化快照與 SHA-256 取代關係才是誠實的資料語意。 | [ADR-0002](docs/adr/0002-versioned-snapshot-not-streaming.md) |
| **建物實體（`dim_building`）** | 來源缺乏建物唯一識別碼，無法辨認不同家戶是否位於同棟建物；硬建實體會把模擬家戶誤當唯一建物。 | [CONTEXT.md](CONTEXT.md) |
| **Airflow / Kubernetes / ClickHouse / PostgreSQL** | 單人本機可重現與批次 OLAP 場景不需重型調度叢集或常駐 DB 伺服器；PostgreSQL 保留為未來多人 API serving 的擴充選項。 | [ADR-0001](docs/adr/0001-local-first-duckdb-parquet.md) |

### 雲端架構概念映射（非 MVP 驗收項目）

本專案優先確保本機與 Docker 零成本可重現；若未來升級為雲端正式環境，各層可直接平滑映射：

| 本機 MVP 元件 | 雲端概念對應 |
| --- | --- |
| `data/bronze/`, `data/silver/`, `data/gold/`（不可變檔案與 Parquet） | 物件儲存（Amazon S3 / Google Cloud Storage / Azure Blob） |
| Prefect 本機流程執行 | Prefect Worker + 容器工作（Cloud Run Jobs / AWS ECS / Fargate） |
| DuckDB + dbt-duckdb | 雲端分析倉儲（BigQuery / Snowflake / Amazon Athena）+ dbt |
| 本機唯讀 Streamlit + `gold_published` | 容器化 BI／Dashboard 服務或唯讀資料市集（多人 API 視需求再補 PostgreSQL） |
| GitHub Actions CI | 維持既有 CI，另加部署與排程觸發 |

### 明確 Out of Scope

- 真實展店推薦、營收預測、來客數預測、消費者分群或單一綜合選址分數。
- 個人或模擬家戶層級明細查詢、搜尋、匯出或公開。
- 將原住民、身心障礙或低收入身分納入商業區域比較或價值模型。
- 預設公開村里層級衍生資料、GIS 邊界圖台或實際商圈半徑計算。
- FastAPI、登入權限管理、多人寫入、ML／AI 推論與實際付費雲端部署。
- 在 MVP 外混入額外外部資料源（交通、POI、租金、競品或真實門市資料）。

---

## 相關文件

- 領域詞彙與命名規範：[CONTEXT.md](CONTEXT.md)
- 完整產品與技術規格：[docs/spec.md](docs/spec.md)
- 架構決策紀錄（ADR-0001 至 ADR-0006）：[docs/adr/](docs/adr/)
- 完整快照實測證據報告：[docs/evidence/2023H1_full_snapshot_evidence.md](docs/evidence/2023H1_full_snapshot_evidence.md) / [JSON](docs/evidence/2023H1_full_snapshot_evidence.json)
- 官方資料目錄政策：[data/README.md](data/README.md)
