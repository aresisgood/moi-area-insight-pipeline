"""唯讀 Gold 與發布 metadata 查詢邊界。

設計原則：
- 永遠以 `duckdb.connect(..., read_only=True)` 開啟資料庫，不建立檔案、不執行任何 DDL／DML；
- 僅查詢 `pipeline.current_release`、`pipeline.releases` 與已發布 Gold schema
  （預設 `gold_published`）中的白名單 mart 資料表；
- 絕不匯入或存取 Bronze、Silver、Quality 原始層或 `gold_candidate` 候選層。
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import yaml

from moi_pipeline.source_schema import (
    SENSITIVE_IDENTITY_COLUMNS,
    SENSITIVE_IDENTITY_DOC_ALIASES,
    SENSITIVE_IDENTITY_NAME_PATTERNS,
)

COUNTY_HOUSEHOLD_PROFILE_MART = "mart_county_household_profile"
TOWNSHIP_HOUSEHOLD_PROFILE_MART = "mart_township_household_profile"
TOWNSHIP_SERVICE_DEMAND_PROXY_MART = "mart_township_service_demand_proxy"
TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART = "mart_township_operational_risk_exposure"
DATA_QUALITY_SUMMARY_MART = "mart_data_quality_summary"

COMMERCIAL_GOLD_MARTS: tuple[str, ...] = (
    COUNTY_HOUSEHOLD_PROFILE_MART,
    TOWNSHIP_HOUSEHOLD_PROFILE_MART,
    TOWNSHIP_SERVICE_DEMAND_PROXY_MART,
    TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
)

ALLOWED_GOLD_MARTS: tuple[str, ...] = (
    *COMMERCIAL_GOLD_MARTS,
    DATA_QUALITY_SUMMARY_MART,
)

DEFAULT_PUBLISHED_GOLD_SCHEMA = "gold_published"
DEFAULT_DUCKDB_PATH = Path("data/warehouse.duckdb")
DEFAULT_CONFIG_PATH = Path("config/config.yaml")

_VALID_SCHEMA_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_FORBIDDEN_SCHEMA_EXACT: frozenset[str] = frozenset({"main", "pipeline", "information_schema"})
_FORBIDDEN_SCHEMA_TOKENS: tuple[str, ...] = (
    "bronze",
    "silver",
    "quality",
    "candidate",
    "staging",
    "raw",
)

FORBIDDEN_INDIVIDUAL_KEY_COLUMNS: frozenset[str] = frozenset(
    {"person_sn", "household_sn", "addr_village_cd", "entity_key"}
)

_EXACT_SENSITIVE_COLUMNS: frozenset[str] = frozenset(
    name.lower() for name in (*SENSITIVE_IDENTITY_COLUMNS, *SENSITIVE_IDENTITY_DOC_ALIASES)
)

_FORBIDDEN_COMPOSITE_SCORE_TOKENS: tuple[str, ...] = (
    "score",
    "composite",
    "weight",
    "suitability",
    "attractiveness",
    "priority",
    "rating",
    "rank",
    "index",
    "recommend",
    "grade",
    "tier",
)


class DashboardDataIntegrityError(RuntimeError):
    """已發布 Gold 或發布 metadata 違反展示層治理契約時拋出。"""


def validate_published_gold_schema(schema: str) -> str:
    """驗證展示層查詢 schema 必須為合法且非 Bronze／Silver／候選層之已發布 Gold schema。"""
    if not isinstance(schema, str) or not _VALID_SCHEMA_RE.fullmatch(schema):
        raise ValueError(f"無效的已發布 Gold schema 名稱：{schema!r}")
    lowered = schema.lower()
    if lowered in _FORBIDDEN_SCHEMA_EXACT or any(
        token in lowered for token in _FORBIDDEN_SCHEMA_TOKENS
    ):
        raise ValueError(
            f"展示層僅允許查詢已發布 Gold schema，禁止存取 '{schema}'。"
        )
    return schema


def is_sensitive_column(name: str) -> bool:
    lowered = name.lower()
    if lowered in _EXACT_SENSITIVE_COLUMNS:
        return True
    return any(pattern in lowered for pattern in SENSITIVE_IDENTITY_NAME_PATTERNS)


def is_composite_score_column(name: str) -> bool:
    lowered = name.lower()
    return any(token in lowered for token in _FORBIDDEN_COMPOSITE_SCORE_TOKENS)


@dataclass(frozen=True)
class DashboardConfig:
    duckdb_path: Path
    published_gold_schema: str = DEFAULT_PUBLISHED_GOLD_SCHEMA

    def __post_init__(self) -> None:
        object.__setattr__(self, "duckdb_path", Path(self.duckdb_path))
        validated_schema = validate_published_gold_schema(self.published_gold_schema)
        object.__setattr__(self, "published_gold_schema", validated_schema)

    @classmethod
    def from_yaml(cls, path: Path) -> DashboardConfig:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"設定檔必須為 YAML 映射物件：{path}")
        return cls(
            duckdb_path=Path(raw["duckdb_path"]),
            published_gold_schema=str(
                raw.get("published_gold_schema", DEFAULT_PUBLISHED_GOLD_SCHEMA)
            ),
        )

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> DashboardConfig:
        env = os.environ if environ is None else environ
        schema_override = env.get("MOI_PUBLISHED_GOLD_SCHEMA")
        explicit_db = env.get("MOI_DUCKDB_PATH")
        if explicit_db:
            return cls(
                duckdb_path=Path(explicit_db),
                published_gold_schema=(
                    schema_override if schema_override else DEFAULT_PUBLISHED_GOLD_SCHEMA
                ),
            )

        config_env = env.get("MOI_CONFIG")
        if config_env:
            cfg_path = Path(config_env)
            if cfg_path.is_file():
                cfg = cls.from_yaml(cfg_path)
                if schema_override:
                    return cls(
                        duckdb_path=cfg.duckdb_path,
                        published_gold_schema=schema_override,
                    )
                return cfg

        if DEFAULT_CONFIG_PATH.is_file():
            cfg = cls.from_yaml(DEFAULT_CONFIG_PATH)
            if schema_override:
                return cls(
                    duckdb_path=cfg.duckdb_path,
                    published_gold_schema=schema_override,
                )
            return cfg

        return cls(
            duckdb_path=DEFAULT_DUCKDB_PATH,
            published_gold_schema=(
                schema_override if schema_override else DEFAULT_PUBLISHED_GOLD_SCHEMA
            ),
        )


@dataclass(frozen=True)
class ReleaseMetadata:
    """展示層可見的已發布版本摘要（刻意不包含 Bronze／Silver／候選檔案路徑）。"""

    release_id: str
    snapshot_id: str
    data_version: str
    reference_date: date
    pipeline_version: str
    run_id: str
    quality_run_id: str
    quality_status: str
    status: str
    published_at: datetime | None
    supersedes_release_id: str | None
    quality_total_rules: int
    quality_error_rule_failures: int
    quality_quarantine_rule_failures: int
    quality_warning_rule_failures: int
    quality_quarantine_record_count: int

    @classmethod
    def from_release_payload(cls, payload: Mapping[str, Any]) -> ReleaseMetadata:
        quality = payload.get("quality") or {}
        raw_published = payload.get("published_at")
        published_at = (
            None
            if raw_published is None
            else datetime.fromisoformat(str(raw_published)).astimezone(UTC)
        )
        return cls(
            release_id=str(payload["release_id"]),
            snapshot_id=str(payload["snapshot_id"]),
            data_version=str(payload["data_version"]),
            reference_date=date.fromisoformat(str(payload["reference_date"])),
            pipeline_version=str(payload["pipeline_version"]),
            run_id=str(payload["run_id"]),
            quality_run_id=str(payload["quality_run_id"]),
            quality_status=str(payload["quality_status"]),
            status=str(payload["status"]),
            published_at=published_at,
            supersedes_release_id=(
                None
                if payload.get("supersedes_release_id") is None
                else str(payload["supersedes_release_id"])
            ),
            quality_total_rules=int(quality.get("total_rules", 0)),
            quality_error_rule_failures=int(quality.get("error_rule_failures", 0)),
            quality_quarantine_rule_failures=int(quality.get("quarantine_rule_failures", 0)),
            quality_warning_rule_failures=int(quality.get("warning_rule_failures", 0)),
            quality_quarantine_record_count=int(quality.get("quarantine_record_count", 0)),
        )


@dataclass(frozen=True)
class PublishedDashboardData:
    metadata: ReleaseMetadata
    county_household_profile: pd.DataFrame
    township_household_profile: pd.DataFrame
    township_service_demand_proxy: pd.DataFrame
    township_operational_risk_exposure: pd.DataFrame
    data_quality_summary: pd.DataFrame

    def mart_table(self, mart_name: str) -> pd.DataFrame:
        mapping = {
            COUNTY_HOUSEHOLD_PROFILE_MART: self.county_household_profile,
            TOWNSHIP_HOUSEHOLD_PROFILE_MART: self.township_household_profile,
            TOWNSHIP_SERVICE_DEMAND_PROXY_MART: self.township_service_demand_proxy,
            TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART: self.township_operational_risk_exposure,
            DATA_QUALITY_SUMMARY_MART: self.data_quality_summary,
        }
        if mart_name not in mapping:
            raise KeyError(f"不允許存取非白名單 Gold mart：{mart_name!r}")
        return mapping[mart_name]


def _table_exists(
    con: duckdb.DuckDBPyConnection, schema_name: str, table_name: str
) -> bool:
    row = con.execute(
        """
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = ? AND table_name = ?
        LIMIT 1
        """,
        [schema_name, table_name],
    ).fetchone()
    return row is not None


def validate_mart_dataframe_columns(mart_name: str, df: pd.DataFrame) -> None:
    """驗證 Gold mart DataFrame 不含個別列識別鍵、敏感身分欄位或綜合分數欄位。"""
    if mart_name not in ALLOWED_GOLD_MARTS:
        raise ValueError(f"展示層僅允許白名單已聚合 Gold mart，拒絕 '{mart_name}'。")
    cols = [str(c) for c in df.columns]
    for col in cols:
        if col.lower() in FORBIDDEN_INDIVIDUAL_KEY_COLUMNS:
            raise DashboardDataIntegrityError(
                f"已發布 Gold mart '{mart_name}' 不得包含個別識別欄位 '{col}'。"
            )
    if mart_name in COMMERCIAL_GOLD_MARTS:
        for col in cols:
            if is_sensitive_column(col):
                raise DashboardDataIntegrityError(
                    f"商業 Gold mart '{mart_name}' 不得包含敏感身分欄位 '{col}'。"
                )
            if is_composite_score_column(col):
                raise DashboardDataIntegrityError(
                    f"商業 Gold mart '{mart_name}' 不得包含綜合分數欄位 '{col}'。"
                )


def _fetch_mart_dataframe(
    con: duckdb.DuckDBPyConnection,
    *,
    schema_name: str,
    mart_name: str,
    snapshot_id: str,
    quality_run_id: str | None = None,
) -> pd.DataFrame:
    if mart_name not in ALLOWED_GOLD_MARTS:
        raise ValueError(f"展示層僅允許查詢白名單 Gold mart，拒絕 '{mart_name}'。")
    if not _table_exists(con, schema_name, mart_name):
        raise DashboardDataIntegrityError(
            f"已發布 Gold schema '{schema_name}' 缺少資料表 '{mart_name}'。"
        )
    if mart_name == DATA_QUALITY_SUMMARY_MART and quality_run_id is not None:
        df = con.execute(
            f'SELECT * FROM "{schema_name}"."{mart_name}" '
            "WHERE snapshot_id = ? AND run_id = ?",
            [snapshot_id, quality_run_id],
        ).df()
    else:
        df = con.execute(
            f'SELECT * FROM "{schema_name}"."{mart_name}" WHERE snapshot_id = ?',
            [snapshot_id],
        ).df()
    validate_mart_dataframe_columns(mart_name, df)
    return df


def load_published_dashboard_data(
    config: DashboardConfig,
) -> PublishedDashboardData | None:
    """以嚴格唯讀模式載入目前合格版本的發布 metadata 與 5 張 Gold mart。

    若資料庫檔尚未建立或尚未發布任何合格版本，回傳 None 且不建立或修改任何檔案。
    """
    if not config.duckdb_path.is_file():
        return None

    with duckdb.connect(str(config.duckdb_path), read_only=True) as con:
        if not (
            _table_exists(con, "pipeline", "current_release")
            and _table_exists(con, "pipeline", "releases")
        ):
            return None

        row = con.execute(
            """
            SELECT r.release_json
            FROM pipeline.current_release AS c
            JOIN pipeline.releases AS r ON c.release_id = r.release_id
            WHERE c.singleton_id = 1
            """
        ).fetchone()
        if row is None:
            return None

        payload = json.loads(str(row[0]))
        metadata = ReleaseMetadata.from_release_payload(payload)
        if metadata.status != "published" or metadata.quality_status != "passed":
            raise DashboardDataIntegrityError(
                f"目前發布紀錄 '{metadata.release_id}' 狀態不合格"
                f"（status={metadata.status}, quality_status={metadata.quality_status}），"
                "展示層拒絕呈現。"
            )

        schema = config.published_gold_schema
        county_df = _fetch_mart_dataframe(
            con,
            schema_name=schema,
            mart_name=COUNTY_HOUSEHOLD_PROFILE_MART,
            snapshot_id=metadata.snapshot_id,
        )
        township_df = _fetch_mart_dataframe(
            con,
            schema_name=schema,
            mart_name=TOWNSHIP_HOUSEHOLD_PROFILE_MART,
            snapshot_id=metadata.snapshot_id,
        )
        demand_df = _fetch_mart_dataframe(
            con,
            schema_name=schema,
            mart_name=TOWNSHIP_SERVICE_DEMAND_PROXY_MART,
            snapshot_id=metadata.snapshot_id,
        )
        risk_df = _fetch_mart_dataframe(
            con,
            schema_name=schema,
            mart_name=TOWNSHIP_OPERATIONAL_RISK_EXPOSURE_MART,
            snapshot_id=metadata.snapshot_id,
        )
        quality_df = _fetch_mart_dataframe(
            con,
            schema_name=schema,
            mart_name=DATA_QUALITY_SUMMARY_MART,
            snapshot_id=metadata.snapshot_id,
            quality_run_id=metadata.quality_run_id,
        )

    return PublishedDashboardData(
        metadata=metadata,
        county_household_profile=county_df,
        township_household_profile=township_df,
        township_service_demand_proxy=demand_df,
        township_operational_risk_exposure=risk_df,
        data_quality_summary=quality_df,
    )
