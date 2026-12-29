"""Silver 與品質閘門共用的 DuckDB SQL 建構與原子 Parquet 寫入輔助函式。"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from moi_pipeline.bronze import BronzeSnapshot
from moi_pipeline.contract import query_typed_csv
from moi_pipeline.source_schema import UNKNOWN_AREA_CODE


def sql_literal(value: str) -> str:
    """將 Python 字串轉為 DuckDB 單引號字面量。"""
    return "'" + value.replace("'", "''") + "'"


def valid_area_codes_predicate(*columns: str) -> str:
    """組出檢查區域代碼欄位非 NULL 且非官方未知代碼（99）的 SQL 條件。"""
    unknown_literal = sql_literal(UNKNOWN_AREA_CODE)
    return " AND ".join(
        f'"{col}" IS NOT NULL AND "{col}" <> {unknown_literal}' for col in columns
    )


def column_conflict_expr(column: str) -> str:
    """組出檢查同組內單一欄位是否存在值對值或值對 NULL 衝突的聚合布林表達式。"""
    return (
        f'(COUNT(DISTINCT "{column}") '
        f'+ CASE WHEN COUNT(*) FILTER (WHERE "{column}" IS NULL) > 0 THEN 1 ELSE 0 END) > 1'
    )


def materialize_typed_source(
    con: duckdb.DuckDBPyConnection, snapshot: BronzeSnapshot, temp_table_name: str
) -> None:
    """將已登錄 Bronze 快照依顯式契約轉型後暫存為 DuckDB TEMP TABLE。"""
    view_name = f"_{temp_table_name}_view"
    typed_rel = query_typed_csv(con, snapshot.bronze_path)
    con.register(view_name, typed_rel)
    try:
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE {temp_table_name} AS SELECT * FROM {view_name}"
        )
    finally:
        con.unregister(view_name)


def write_query_to_parquet(
    con: duckdb.DuckDBPyConnection, query_sql: str, dest_path: Path
) -> int:
    """以暫存檔與原子替換將 DuckDB 查詢結果輸出為 ZSTD Parquet，並回傳寫入列數。"""
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_name(f".{dest_path.stem}.{uuid.uuid4().hex}.tmp.parquet")
    try:
        con.execute(
            f"COPY ({query_sql}) TO {sql_literal(tmp_path.as_posix())} "
            f"(FORMAT PARQUET, COMPRESSION ZSTD)"
        )
        row_count = pq.read_metadata(tmp_path).num_rows
        os.replace(tmp_path, dest_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise
    return int(row_count)
