"""不可變 Bronze 版本化快照登錄與查詢介面。"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

import duckdb
import pyarrow as pa
import yaml

from moi_pipeline import __version__ as PIPELINE_VERSION
from moi_pipeline.contract import (
    ContractViolation,
    query_raw_csv,
    query_typed_csv,
    validate_source_contract,
)
from moi_pipeline.source_schema import (
    KNOWN_SOURCE_DOC_DISCREPANCIES,
    SOURCE_FILENAME_PREFIX,
    SourceDocDiscrepancy,
)

IngestionOutcome = Literal[
    "registered",
    "duplicate_skipped",
    "revision_registered",
    "contract_failed",
]
SnapshotStatus = Literal["candidate"]

_HASH_CHUNK_BYTES = 1024 * 1024


@dataclass(frozen=True)
class BronzeConfig:
    bronze_dir: Path
    duckdb_path: Path
    data_version: str
    reference_date: date
    source_filename_prefix: str = SOURCE_FILENAME_PREFIX
    pipeline_version: str = PIPELINE_VERSION

    @classmethod
    def from_yaml(cls, path: Path) -> BronzeConfig:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"Config YAML must be a mapping: {path}")
        ref_raw = raw["reference_date"]
        if isinstance(ref_raw, date) and not isinstance(ref_raw, datetime):
            ref_date = ref_raw
        elif isinstance(ref_raw, str):
            ref_date = date.fromisoformat(ref_raw)
        else:
            raise ValueError(f"Invalid reference_date in {path}: {ref_raw!r}")
        return cls(
            bronze_dir=Path(raw["bronze_dir"]),
            duckdb_path=Path(raw["duckdb_path"]),
            data_version=str(raw["data_version"]),
            reference_date=ref_date,
            source_filename_prefix=str(
                raw.get("source_filename_prefix", SOURCE_FILENAME_PREFIX)
            ),
        )


@dataclass(frozen=True)
class BronzeSnapshot:
    snapshot_id: str
    source_sha256: str
    source_filename: str
    data_version: str
    reference_date: date
    file_size_bytes: int
    source_row_count: int
    ingested_at: datetime
    pipeline_version: str
    run_id: str
    status: SnapshotStatus
    supersedes_snapshot_id: str | None
    bronze_path: Path
    known_doc_discrepancies: tuple[SourceDocDiscrepancy, ...]


@dataclass(frozen=True)
class IngestionRun:
    run_id: str
    snapshot_id: str | None
    source_sha256: str | None
    source_filename: str
    data_version: str
    reference_date: date
    outcome: IngestionOutcome
    started_at: datetime
    finished_at: datetime
    pipeline_version: str
    violations: tuple[ContractViolation, ...]


@dataclass(frozen=True)
class BronzeIngestionResult:
    run_id: str
    outcome: IngestionOutcome
    snapshot: BronzeSnapshot | None
    violations: tuple[ContractViolation, ...]

    @property
    def is_success(self) -> bool:
        return self.outcome != "contract_failed"


def _connect(duckdb_path: Path) -> duckdb.DuckDBPyConnection:
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(duckdb_path))
    con.execute("SET TimeZone = 'UTC'")
    _ensure_metadata_tables(con)
    return con


def _ensure_metadata_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    con.execute("CREATE SEQUENCE IF NOT EXISTS bronze.snapshot_seq START 1")
    con.execute("CREATE SEQUENCE IF NOT EXISTS bronze.run_seq START 1")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS bronze.snapshots (
            seq BIGINT DEFAULT nextval('bronze.snapshot_seq'),
            snapshot_id VARCHAR PRIMARY KEY,
            source_sha256 VARCHAR NOT NULL UNIQUE,
            source_filename VARCHAR NOT NULL,
            data_version VARCHAR NOT NULL,
            reference_date DATE NOT NULL,
            file_size_bytes BIGINT NOT NULL,
            source_row_count BIGINT NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL,
            pipeline_version VARCHAR NOT NULL,
            run_id VARCHAR NOT NULL,
            status VARCHAR NOT NULL,
            supersedes_snapshot_id VARCHAR,
            bronze_path VARCHAR NOT NULL,
            known_doc_discrepancies_json VARCHAR NOT NULL
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS bronze.ingestion_runs (
            seq BIGINT DEFAULT nextval('bronze.run_seq'),
            run_id VARCHAR PRIMARY KEY,
            snapshot_id VARCHAR,
            source_sha256 VARCHAR,
            source_filename VARCHAR NOT NULL,
            data_version VARCHAR NOT NULL,
            reference_date DATE NOT NULL,
            outcome VARCHAR NOT NULL,
            started_at TIMESTAMPTZ NOT NULL,
            finished_at TIMESTAMPTZ NOT NULL,
            pipeline_version VARCHAR NOT NULL,
            violations_json VARCHAR NOT NULL
        )
        """
    )


def _compute_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(_HASH_CHUNK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def _make_snapshot_id(data_version: str, source_sha256: str) -> str:
    safe_version = re.sub(r"[^A-Za-z0-9._-]+", "_", data_version).strip("_") or "snapshot"
    return f"{safe_version}_{source_sha256[:12]}"


def _row_to_snapshot(row: tuple[Any, ...]) -> BronzeSnapshot:
    discrepancies_raw = json.loads(str(row[13]))
    discrepancies = tuple(SourceDocDiscrepancy(**item) for item in discrepancies_raw)
    ingested_at = row[7]
    ref_date = row[4]
    assert isinstance(ingested_at, datetime)
    assert isinstance(ref_date, date)
    return BronzeSnapshot(
        snapshot_id=str(row[0]),
        source_sha256=str(row[1]),
        source_filename=str(row[2]),
        data_version=str(row[3]),
        reference_date=ref_date,
        file_size_bytes=int(row[5]),
        source_row_count=int(row[6]),
        ingested_at=ingested_at.astimezone(UTC),
        pipeline_version=str(row[8]),
        run_id=str(row[9]),
        status=row[10],
        supersedes_snapshot_id=None if row[11] is None else str(row[11]),
        bronze_path=Path(str(row[12])),
        known_doc_discrepancies=discrepancies,
    )


def _row_to_run(row: tuple[Any, ...]) -> IngestionRun:
    violations_raw = json.loads(str(row[10]))
    violations = tuple(ContractViolation(**item) for item in violations_raw)
    ref_date = row[5]
    started_at = row[7]
    finished_at = row[8]
    assert isinstance(ref_date, date)
    assert isinstance(started_at, datetime)
    assert isinstance(finished_at, datetime)
    return IngestionRun(
        run_id=str(row[0]),
        snapshot_id=None if row[1] is None else str(row[1]),
        source_sha256=None if row[2] is None else str(row[2]),
        source_filename=str(row[3]),
        data_version=str(row[4]),
        reference_date=ref_date,
        outcome=row[6],
        started_at=started_at.astimezone(UTC),
        finished_at=finished_at.astimezone(UTC),
        pipeline_version=str(row[9]),
        violations=violations,
    )


_SNAPSHOT_SELECT_COLS = """
    snapshot_id,
    source_sha256,
    source_filename,
    data_version,
    reference_date,
    file_size_bytes,
    source_row_count,
    ingested_at,
    pipeline_version,
    run_id,
    status,
    supersedes_snapshot_id,
    bronze_path,
    known_doc_discrepancies_json
"""

_RUN_SELECT_COLS = """
    run_id,
    snapshot_id,
    source_sha256,
    source_filename,
    data_version,
    reference_date,
    outcome,
    started_at,
    finished_at,
    pipeline_version,
    violations_json
"""


def _record_ingestion_run(
    con: duckdb.DuckDBPyConnection,
    *,
    run_id: str,
    snapshot_id: str | None,
    source_sha256: str | None,
    source_filename: str,
    config: BronzeConfig,
    outcome: IngestionOutcome,
    started_at: datetime,
    finished_at: datetime,
    violations: tuple[ContractViolation, ...],
) -> None:
    violations_json = json.dumps([asdict(v) for v in violations], ensure_ascii=False)
    con.execute(
        """
        INSERT INTO bronze.ingestion_runs (
            run_id, snapshot_id, source_sha256, source_filename,
            data_version, reference_date, outcome, started_at,
            finished_at, pipeline_version, violations_json
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            run_id,
            snapshot_id,
            source_sha256,
            source_filename,
            config.data_version,
            config.reference_date,
            outcome,
            started_at,
            finished_at,
            config.pipeline_version,
            violations_json,
        ],
    )


def _find_snapshot_by_sha256(
    con: duckdb.DuckDBPyConnection, source_sha256: str
) -> BronzeSnapshot | None:
    row = con.execute(
        f"SELECT {_SNAPSHOT_SELECT_COLS} FROM bronze.snapshots WHERE source_sha256 = ?",
        [source_sha256],
    ).fetchone()
    return None if row is None else _row_to_snapshot(row)


def _find_latest_snapshot_id_for_version(
    con: duckdb.DuckDBPyConnection, data_version: str
) -> str | None:
    row = con.execute(
        """
        SELECT snapshot_id
        FROM bronze.snapshots
        WHERE data_version = ?
        ORDER BY seq DESC
        LIMIT 1
        """,
        [data_version],
    ).fetchone()
    return None if row is None else str(row[0])


def _copy_immutable_source(source_path: Path, dest_path: Path) -> None:
    """以暫存檔與原子替換複製來源 CSV，避免中斷時留下半寫入快照。"""
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_name(f".{dest_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        shutil.copy2(source_path, tmp_path)
        os.replace(tmp_path, dest_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def _register_new_snapshot(
    con: duckdb.DuckDBPyConnection,
    *,
    source_path: Path,
    config: BronzeConfig,
    run_id: str,
    started_at: datetime,
    source_sha256: str,
    file_size_bytes: int,
    source_row_count: int,
) -> BronzeIngestionResult:
    supersedes_snapshot_id = _find_latest_snapshot_id_for_version(con, config.data_version)
    outcome: IngestionOutcome = (
        "revision_registered" if supersedes_snapshot_id is not None else "registered"
    )

    snapshot_id = _make_snapshot_id(config.data_version, source_sha256)
    snapshot_dir = config.bronze_dir / "snapshots" / snapshot_id
    bronze_path = snapshot_dir / source_path.name
    _copy_immutable_source(source_path, bronze_path)

    ingested_at = datetime.now(UTC)
    discrepancies_json = json.dumps(
        [asdict(d) for d in KNOWN_SOURCE_DOC_DISCREPANCIES],
        ensure_ascii=False,
    )

    snapshot = BronzeSnapshot(
        snapshot_id=snapshot_id,
        source_sha256=source_sha256,
        source_filename=source_path.name,
        data_version=config.data_version,
        reference_date=config.reference_date,
        file_size_bytes=file_size_bytes,
        source_row_count=source_row_count,
        ingested_at=ingested_at,
        pipeline_version=config.pipeline_version,
        run_id=run_id,
        status="candidate",
        supersedes_snapshot_id=supersedes_snapshot_id,
        bronze_path=bronze_path,
        known_doc_discrepancies=KNOWN_SOURCE_DOC_DISCREPANCIES,
    )

    con.begin()
    try:
        con.execute(
            """
            INSERT INTO bronze.snapshots (
                snapshot_id, source_sha256, source_filename, data_version,
                reference_date, file_size_bytes, source_row_count, ingested_at,
                pipeline_version, run_id, status, supersedes_snapshot_id,
                bronze_path, known_doc_discrepancies_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                snapshot.snapshot_id,
                snapshot.source_sha256,
                snapshot.source_filename,
                snapshot.data_version,
                snapshot.reference_date,
                snapshot.file_size_bytes,
                snapshot.source_row_count,
                snapshot.ingested_at,
                snapshot.pipeline_version,
                snapshot.run_id,
                snapshot.status,
                snapshot.supersedes_snapshot_id,
                str(snapshot.bronze_path),
                discrepancies_json,
            ],
        )
        _record_ingestion_run(
            con,
            run_id=run_id,
            snapshot_id=snapshot.snapshot_id,
            source_sha256=source_sha256,
            source_filename=source_path.name,
            config=config,
            outcome=outcome,
            started_at=started_at,
            finished_at=datetime.now(UTC),
            violations=(),
        )
        con.commit()
    except Exception:
        con.rollback()
        if bronze_path.exists():
            bronze_path.unlink()
        if snapshot_dir.exists() and not any(snapshot_dir.iterdir()):
            snapshot_dir.rmdir()
        raise

    return BronzeIngestionResult(
        run_id=run_id,
        outcome=outcome,
        snapshot=snapshot,
        violations=(),
    )


def ingest_bronze_snapshot(source_path: Path, config: BronzeConfig) -> BronzeIngestionResult:
    """驗證並登錄一份官方來源 CSV 為不可變 Bronze 快照。"""
    source_path = Path(source_path)
    if not source_path.is_file():
        raise FileNotFoundError(f"Source file not found: {source_path}")

    started_at = datetime.now(UTC)
    run_id = uuid.uuid4().hex
    source_sha256 = _compute_sha256(source_path)
    file_size_bytes = source_path.stat().st_size

    with _connect(config.duckdb_path) as con:
        validation = validate_source_contract(
            con,
            source_path,
            filename_prefix=config.source_filename_prefix,
        )
        if not validation.is_valid:
            _record_ingestion_run(
                con,
                run_id=run_id,
                snapshot_id=None,
                source_sha256=source_sha256,
                source_filename=source_path.name,
                config=config,
                outcome="contract_failed",
                started_at=started_at,
                finished_at=datetime.now(UTC),
                violations=validation.violations,
            )
            return BronzeIngestionResult(
                run_id=run_id,
                outcome="contract_failed",
                snapshot=None,
                violations=validation.violations,
            )

        existing = _find_snapshot_by_sha256(con, source_sha256)
        if existing is not None:
            _record_ingestion_run(
                con,
                run_id=run_id,
                snapshot_id=existing.snapshot_id,
                source_sha256=source_sha256,
                source_filename=source_path.name,
                config=config,
                outcome="duplicate_skipped",
                started_at=started_at,
                finished_at=datetime.now(UTC),
                violations=(),
            )
            return BronzeIngestionResult(
                run_id=run_id,
                outcome="duplicate_skipped",
                snapshot=existing,
                violations=(),
            )

        assert validation.source_row_count is not None
        return _register_new_snapshot(
            con,
            source_path=source_path,
            config=config,
            run_id=run_id,
            started_at=started_at,
            source_sha256=source_sha256,
            file_size_bytes=file_size_bytes,
            source_row_count=validation.source_row_count,
        )


def list_snapshots(config: BronzeConfig) -> list[BronzeSnapshot]:
    """依登錄順序列出所有已登錄的 Bronze 快照。"""
    with _connect(config.duckdb_path) as con:
        rows = con.execute(
            f"SELECT {_SNAPSHOT_SELECT_COLS} FROM bronze.snapshots ORDER BY seq ASC"
        ).fetchall()
    return [_row_to_snapshot(row) for row in rows]


def fetch_snapshot(
    con: duckdb.DuckDBPyConnection, snapshot_id: str
) -> BronzeSnapshot | None:
    """在既有 DuckDB 連線上依 snapshot_id 查詢單一 Bronze 快照。"""
    _ensure_metadata_tables(con)
    row = con.execute(
        f"SELECT {_SNAPSHOT_SELECT_COLS} FROM bronze.snapshots WHERE snapshot_id = ?",
        [snapshot_id],
    ).fetchone()
    return None if row is None else _row_to_snapshot(row)


def get_snapshot(snapshot_id: str, config: BronzeConfig) -> BronzeSnapshot | None:
    """依 snapshot_id 查詢單一 Bronze 快照。"""
    with _connect(config.duckdb_path) as con:
        return fetch_snapshot(con, snapshot_id)


def list_ingestion_runs(config: BronzeConfig) -> list[IngestionRun]:
    """依執行順序列出所有匯入稽核紀錄。"""
    with _connect(config.duckdb_path) as con:
        rows = con.execute(
            f"SELECT {_RUN_SELECT_COLS} FROM bronze.ingestion_runs ORDER BY seq ASC"
        ).fetchall()
    return [_row_to_run(row) for row in rows]


def _require_snapshot(snapshot_id: str, config: BronzeConfig) -> BronzeSnapshot:
    snapshot = get_snapshot(snapshot_id, config)
    if snapshot is None:
        raise KeyError(f"Unknown bronze snapshot_id: {snapshot_id}")
    return snapshot


def read_bronze_raw(snapshot_id: str, config: BronzeConfig) -> pa.Table:
    """讀取已登錄 Bronze 快照的原始來源值（全字串，不做任何修正或正規化）。"""
    snapshot = _require_snapshot(snapshot_id, config)
    with _connect(config.duckdb_path) as con:
        return query_raw_csv(con, snapshot.bronze_path).to_arrow_table()


def read_bronze_typed(snapshot_id: str, config: BronzeConfig) -> pa.Table:
    """依顯式資料契約轉型讀取已登錄 Bronze 快照（保留代碼前導零、NA/空字串正規化為 NULL）。"""
    snapshot = _require_snapshot(snapshot_id, config)
    with _connect(config.duckdb_path) as con:
        return query_typed_csv(con, snapshot.bronze_path).to_arrow_table()
