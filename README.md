# MOI Area Insight Pipeline

以內政部「人＋建物＋地理資訊模擬資料」為來源，建立可重跑、可驗證、可追溯的商業據點營運與區域洞察批次資料產品。

> 專案狀態：專案骨架與資料治理（issue #2）已完成，管線尚無業務邏輯。實作範圍與驗收條件以 [完整 Spec](docs/spec.md) 為準。

## 專案定位

這是初階資料工程師面試作品。核心不是選址模型或視覺化，而是：

- 版本化快照與冪等重跑。
- Bronze、Silver、Gold 分層。
- 模擬人口、模擬家戶與區域單元建模。
- ERROR、QUARANTINE、WARNING 品質閘門。
- DuckDB、Parquet、dbt 與 Prefect 批次管線。
- pytest、dbt tests、Docker 與 GitHub Actions 驗證。
- 唯讀 Streamlit 展示層。

## 快速開始

本專案使用 [uv](https://docs.astral.sh/uv/) 管理鎖定的相依套件（`pyproject.toml` + `uv.lock`）。

```bash
uv sync --extra dev      # 於乾淨環境依鎖定檔重現安裝
uv run ruff check .      # 靜態檢查
uv run pytest -q         # 單元測試
```

或以 Docker 取得一致環境（不需本機安裝 Python）：

```bash
docker compose run --rm pipeline
```

尚未下載官方資料也能開發與測試：獨立的 fixture 產生器只沿用官方來源 schema 與
刻意設計過的邊界案例，不讀取任何官方資料。

```bash
uv run python -m moi_pipeline.fixtures --out tests/fixtures/sample.csv --households 20
```

實際設定請複製 `config/config.example.yaml` 為 `config/config.yaml`（已列入
`.gitignore`，不會進版控）再依本機路徑調整。

## 資料取得與使用限制

資料須由使用者自行前往[內政部社會經濟資料服務平台](https://segis.moi.gov.tw/STATCloud/BigData)閱讀並接受資料使用同意書後下載。

依官方使用同意書，本 repository 不提供或轉傳：

- 原始 CSV 與成果報告。
- 完整 Parquet 或 DuckDB。
- 從官方來源抽出的個別資料列。

未來公開測試只使用獨立生成、沿用相同 schema 的合成 fixture。所有公開聚合成果都必須標示來源、資料已加工，並說明模擬資料不代表真實母體或實際商業結果。

## 已確認文件

- [領域詞彙](CONTEXT.md)
- [產品與技術 Spec](docs/spec.md)
- [架構決策紀錄](docs/adr/)
- [Agent 技能設定](docs/agents/)

## 尚未包含

目前不包含可執行管線、Dashboard、測試結果、效能數字或完成度宣稱。這些內容必須依 Spec 實作並取得驗證證據後才能加入。
