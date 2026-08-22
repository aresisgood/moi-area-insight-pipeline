# 採用本機優先的 DuckDB 與 Parquet 分析棧

本專案採 Python、DuckDB、Parquet、dbt、Prefect 與 Docker 建立本機可重現的批次 OLAP 管線，而不以 PostgreSQL、ClickHouse 或分散式工具作為 MVP。來源是單一 364 MB 快照，核心工作是掃描、聚合與資料品質控制；嵌入式分析引擎能降低維運與重現成本，同時保留日後映射到雲端物件儲存與倉儲的路徑。
