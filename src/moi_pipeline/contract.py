"""官方來源 CSV 的顯式資料契約定義與讀取 SQL 建構。

所有欄位型別與解析規則皆顯式宣告，不依賴全檔自動型別推斷：
- 代碼與文字欄位維持 VARCHAR，保留前導零；
- 日期欄位採嚴格 ISO 格式（YYYY-MM-DD）；
- 顯式契約轉型時，``NA`` 與空字串 ``""`` 均正規化為 NULL；
- Bronze 原始讀取則完整保留來源字串，不做任何修正或正規化。
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from pathlib import Path

import duckdb

from moi_pipeline.source_schema import (
    KNOWN_SOURCE_DOC_DISCREPANCIES,
    SOURCE_COLUMN_NAMES,
    SOURCE_COLUMNS,
    SOURCE_FILENAME_PREFIX,
    SourceColumn,
    SourceDType,
)

NULL_TOKENS: tuple[str, ...] = ("NA", "")
RAW_NO_NULL_SENTINEL = "__MOI_BRONZE_RAW_NO_NULL__"


@dataclass(frozen=True)
class ContractViolation:
    code: str
    message: str
    column: str | None = None
    bad_row_count: int | None = None


@dataclass(frozen=True)
class ContractValidationResult:
    violations: tuple[ContractViolation, ...]
    source_row_count: int | None = None

    @property
    def is_valid(self) -> bool:
        return len(self.violations) == 0


@dataclass(frozen=True)
class ColumnContract:
    name: str
    dtype: SourceDType
    duckdb_type: str
    null_tokens: tuple[str, ...] = NULL_TOKENS


_DTYPE_TO_DUCKDB: dict[SourceDType, str] = {
    "int": "BIGINT",
    "str": "VARCHAR",
    "date": "DATE",
    "numeric": "DOUBLE",
}


def _to_column_contract(col: SourceColumn) -> ColumnContract:
    return ColumnContract(
        name=col.name,
        dtype=col.dtype,
        duckdb_type=_DTYPE_TO_DUCKDB[col.dtype],
    )


SOURCE_CONTRACT: tuple[ColumnContract, ...] = tuple(_to_column_contract(c) for c in SOURCE_COLUMNS)


def _duckdb_columns_literal() -> str:
    entries = ", ".join(f"'{name}': 'VARCHAR'" for name in SOURCE_COLUMN_NAMES)
    return "{" + entries + "}"


def _read_raw_csv_from_clause() -> str:
    columns_map = _duckdb_columns_literal()
    return (
        f"read_csv(?, columns = {columns_map}, auto_detect = false, "
        f"header = true, delim = ',', quote = '\"', escape = '\"', "
        f"strict_mode = true, nullstr = [?])"
    )


def _null_tokens_sql(col: ColumnContract) -> str:
    return ", ".join(f"'{tok}'" for tok in col.null_tokens)


def _typed_select_expr(col: ColumnContract) -> str:
    quoted = f'"{col.name}"'
    is_null_expr = f"{quoted} IS NULL OR {quoted} IN ({_null_tokens_sql(col)})"
    if col.dtype == "date":
        cast_expr = f"CAST(strptime({quoted}, '%Y-%m-%d') AS {col.duckdb_type})"
    else:
        cast_expr = f"CAST({quoted} AS {col.duckdb_type})"
    return f"CASE WHEN {is_null_expr} THEN NULL ELSE {cast_expr} END AS {quoted}"


def query_raw_csv(con: duckdb.DuckDBPyConnection, csv_path: Path) -> duckdb.DuckDBPyRelation:
    """以全 VARCHAR 顯式欄位映射讀取 CSV，不改寫任何來源值。"""
    select_cols = ", ".join(f'"{name}"' for name in SOURCE_COLUMN_NAMES)
    sql = f"SELECT {select_cols} FROM {_read_raw_csv_from_clause()}"
    return con.sql(sql, params=[str(csv_path), RAW_NO_NULL_SENTINEL])


def query_typed_csv(con: duckdb.DuckDBPyConnection, csv_path: Path) -> duckdb.DuckDBPyRelation:
    """依顯式資料契約轉型讀取 CSV（保留代碼前導零、嚴格 ISO 日期、NA/空字串轉 NULL）。"""
    select_cols = ", ".join(_typed_select_expr(col) for col in SOURCE_CONTRACT)
    sql = f"SELECT {select_cols} FROM {_read_raw_csv_from_clause()}"
    return con.sql(sql, params=[str(csv_path), RAW_NO_NULL_SENTINEL])


def _validate_filename(
    source_path: Path, filename_prefix: str
) -> ContractViolation | None:
    pattern = re.compile(
        rf"\A{re.escape(filename_prefix)}(?:_.+)?\.csv\Z",
        re.IGNORECASE,
    )
    if pattern.match(source_path.name) is None:
        return ContractViolation(
            code="filename_invalid",
            message=(
                f"檔名 '{source_path.name}' 不符合官方命名規則 "
                f"'{filename_prefix}[_<suffix>].csv'（不分大小寫）。"
            ),
        )
    return None


_KNOWN_DOC_COLUMN_MAP = {d.doc_column: d for d in KNOWN_SOURCE_DOC_DISCREPANCIES}


def _validate_header(source_path: Path) -> list[ContractViolation]:
    if source_path.stat().st_size == 0:
        return [
            ContractViolation(
                code="empty_file",
                message=f"來源檔 '{source_path.name}' 為空檔，缺少標頭列。",
            )
        ]

    try:
        with source_path.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.reader(f)
            header = next(reader, None)
    except (UnicodeDecodeError, csv.Error) as exc:
        return [
            ContractViolation(
                code="csv_parse_error",
                message=f"無法解析來源檔標頭：{exc}",
            )
        ]

    if not header:
        return [
            ContractViolation(
                code="empty_file",
                message=f"來源檔 '{source_path.name}' 缺少標頭列。",
            )
        ]

    violations: list[ContractViolation] = []
    expected_set = set(SOURCE_COLUMN_NAMES)
    actual_set = set(header)

    seen: set[str] = set()
    for col in header:
        if col in seen:
            violations.append(
                ContractViolation(
                    code="duplicate_columns",
                    column=col,
                    message=f"標頭包含重複欄名 '{col}'。",
                )
            )
        seen.add(col)

    for col in SOURCE_COLUMN_NAMES:
        if col not in actual_set:
            violations.append(
                ContractViolation(
                    code="missing_columns",
                    column=col,
                    message=f"缺少契約規定欄位 '{col}'。",
                )
            )

    for col in header:
        if col not in expected_set:
            discrepancy = _KNOWN_DOC_COLUMN_MAP.get(col)
            if discrepancy is not None:
                msg = (
                    f"未知欄名 '{col}'：屬已知文件與實檔差異，"
                    f"管線僅採用正式欄名 '{discrepancy.csv_column}'"
                    f"（決策紀錄：{discrepancy.reference}）。"
                )
            else:
                msg = f"包含契約未定義之未知欄名 '{col}'。"
            violations.append(
                ContractViolation(
                    code="unknown_columns",
                    column=col,
                    message=msg,
                )
            )

    if not violations and tuple(header) != SOURCE_COLUMN_NAMES:
        violations.append(
            ContractViolation(
                code="column_order_mismatch",
                message=(
                    f"欄位順序與顯式資料契約不符（預期 {len(SOURCE_COLUMN_NAMES)} 欄固定欄序）。"
                ),
            )
        )

    return violations


def _sanitize_duckdb_csv_error(exc: Exception) -> str:
    """萃取 DuckDB CSV 解析錯誤摘要，避免在稽核紀錄中輸出原始資料列內容。"""
    first_line = str(exc).splitlines()[0] if str(exc) else "CSV parse error"
    return f"CSV 結構解析失敗：{first_line}"


_TYPED_VIOLATION_CODE: dict[str, str] = {
    "int": "invalid_int",
    "numeric": "invalid_numeric",
    "date": "invalid_date",
}


def _invalid_value_predicate(col: ColumnContract) -> str | None:
    if col.dtype == "str":
        return None
    quoted = f'"{col.name}"'
    non_null = f"{quoted} IS NOT NULL AND {quoted} NOT IN ({_null_tokens_sql(col)})"
    if col.dtype == "int":
        return (
            f"{non_null} AND "
            f"(NOT regexp_matches({quoted}, '^-?[0-9]+([eE]\\+?[0-9]+)?$') "
            f"OR try_cast({quoted} AS {col.duckdb_type}) IS NULL)"
        )
    if col.dtype == "numeric":
        return (
            f"{non_null} AND "
            f"(NOT regexp_matches({quoted}, '^-?[0-9]+(\\.[0-9]+)?([eE][+-]?[0-9]+)?$') "
            f"OR try_cast({quoted} AS {col.duckdb_type}) IS NULL "
            f"OR NOT isfinite(try_cast({quoted} AS {col.duckdb_type})))"
        )
    if col.dtype == "date":
        return (
            f"{non_null} AND "
            f"(NOT regexp_matches({quoted}, '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$') "
            f"OR try_strptime({quoted}, '%Y-%m-%d') IS NULL)"
        )
    raise ValueError(f"Unsupported contract dtype: {col.dtype}")


def validate_source_contract(
    con: duckdb.DuckDBPyConnection,
    source_path: Path,
    filename_prefix: str = SOURCE_FILENAME_PREFIX,
) -> ContractValidationResult:
    """在 Bronze 登錄前依顯式資料契約驗證來源 CSV。"""
    filename_violation = _validate_filename(source_path, filename_prefix)
    if filename_violation is not None:
        return ContractValidationResult(violations=(filename_violation,))

    header_violations = _validate_header(source_path)
    if header_violations:
        return ContractValidationResult(violations=tuple(header_violations))

    typed_checks: list[tuple[ColumnContract, str]] = []
    for col in SOURCE_CONTRACT:
        pred = _invalid_value_predicate(col)
        if pred is not None:
            typed_checks.append((col, pred))

    select_items = ["COUNT(*) AS total_rows"]
    for idx, (_, pred) in enumerate(typed_checks):
        select_items.append(f"COUNT(*) FILTER (WHERE {pred}) AS bad_{idx}")

    sql = f"SELECT {', '.join(select_items)} FROM {_read_raw_csv_from_clause()}"
    try:
        row = con.execute(sql, [str(source_path), RAW_NO_NULL_SENTINEL]).fetchone()
    except duckdb.Error as exc:
        return ContractValidationResult(
            violations=(
                ContractViolation(
                    code="csv_parse_error",
                    message=_sanitize_duckdb_csv_error(exc),
                ),
            )
        )

    assert row is not None
    total_rows = int(row[0])
    violations: list[ContractViolation] = []
    for idx, (col, _) in enumerate(typed_checks):
        bad_count = int(row[idx + 1])
        if bad_count > 0:
            violations.append(
                ContractViolation(
                    code=_TYPED_VIOLATION_CODE[col.dtype],
                    column=col.name,
                    bad_row_count=bad_count,
                    message=(
                        f"欄位 '{col.name}'（契約型別 {col.dtype}）"
                        f"有 {bad_count} 筆無法解析的值。"
                    ),
                )
            )

    if violations:
        return ContractValidationResult(violations=tuple(violations))
    return ContractValidationResult(violations=(), source_row_count=total_rows)
