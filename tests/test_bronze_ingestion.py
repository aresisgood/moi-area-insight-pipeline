import csv
import hashlib
from datetime import date
from pathlib import Path

import pyarrow as pa
import pytest

from moi_pipeline.bronze import (
    BronzeConfig,
    get_snapshot,
    ingest_bronze_snapshot,
    list_ingestion_runs,
    list_snapshots,
    read_bronze_raw,
    read_bronze_typed,
)
from moi_pipeline.fixtures import generate_fixture_rows, write_fixture_csv
from moi_pipeline.source_schema import SOURCE_COLUMN_NAMES, SOURCE_COLUMNS


def _make_config(tmp_path: Path, data_version: str = "2023H1") -> BronzeConfig:
    return BronzeConfig(
        bronze_dir=tmp_path / "bronze",
        duckdb_path=tmp_path / "warehouse.duckdb",
        data_version=data_version,
        reference_date=date(2023, 6, 30),
    )


def test_ingest_valid_source_registers_snapshot_metadata_and_run_audit(tmp_path: Path):
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv"
    write_fixture_csv(source_csv, n_households=5, seed=11)

    expected_sha256 = hashlib.sha256(source_csv.read_bytes()).hexdigest()
    expected_size = source_csv.stat().st_size
    with source_csv.open(encoding="utf-8", newline="") as f:
        expected_row_count = sum(1 for _ in csv.reader(f)) - 1

    config = _make_config(tmp_path, data_version="2023H1")
    result = ingest_bronze_snapshot(source_csv, config)

    assert result.is_success is True
    assert result.outcome == "registered"
    assert result.violations == ()
    assert result.snapshot is not None

    snapshots = list_snapshots(config)
    assert len(snapshots) == 1
    snap = get_snapshot(result.snapshot.snapshot_id, config)
    assert snap is not None
    assert snap == snapshots[0]

    assert snap.source_sha256 == expected_sha256
    assert snap.source_filename == "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv"
    assert snap.data_version == "2023H1"
    assert snap.reference_date == date(2023, 6, 30)
    assert snap.file_size_bytes == expected_size
    assert snap.source_row_count == expected_row_count
    assert snap.ingested_at.tzinfo is not None
    assert snap.pipeline_version == "0.1.0"
    assert snap.run_id == result.run_id
    assert snap.supersedes_snapshot_id is None
    assert snap.status == "candidate"
    assert snap.bronze_path.exists()
    assert hashlib.sha256(snap.bronze_path.read_bytes()).hexdigest() == expected_sha256

    discrepancy_pairs = {(d.doc_column, d.csv_column) for d in snap.known_doc_discrepancies}
    assert ("new_disability_category", "disability_lv") in discrepancy_pairs

    runs = list_ingestion_runs(config)
    assert len(runs) == 1
    assert runs[0].run_id == result.run_id
    assert runs[0].snapshot_id == snap.snapshot_id
    assert runs[0].outcome == "registered"
    assert runs[0].source_sha256 == expected_sha256
    assert runs[0].source_filename == "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv"
    assert runs[0].data_version == "2023H1"
    assert runs[0].reference_date == date(2023, 6, 30)


def _write_rows_csv(path: Path, fieldnames: tuple[str, ...], rows: list[dict[str, str]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(fieldnames))
        writer.writeheader()
        writer.writerows(rows)
    return path


def _sample_base_row(person_sn: int = 1, household_sn: int = 1) -> dict[str, str]:
    # 取獨立生成的邊界列結構，避免依賴任何真實來源列
    base = generate_fixture_rows(n_households=1, seed=42)[-1]
    return {
        **base,
        "person_sn": str(person_sn),
        "household_sn": str(household_sn),
    }


def test_bronze_preserves_raw_values_and_typed_read_applies_explicit_contract(tmp_path: Path):
    row_na = {
        **_sample_base_row(person_sn=1, household_sn=10),
        "coun_cd": "09007",
        "addr_city_cd": "09007010",
        "addr_village_cd": "NA",
        "birthday_date": "2000-02-29",
        "movein_date": "2023-06-30",
        "first_child_birthday": "NA",
        "b_area": "45.75",
        "b_age": "12",
    }
    row_empty_and_anomalies = {
        **_sample_base_row(person_sn=2, household_sn=11),
        "coun_cd": "09020",
        "addr_city_cd": "09020010",
        "addr_village_cd": "",
        "birthday_date": "2099-01-01",  # 未來生日：Bronze 必須保留原值，不得自動修正
        "movein_date": "1990-01-01",  # 遷入早於生日：保留原值
        "first_child_birthday": "",
        "first_own_house_year": "",
        "b_area": "-12.50",  # 負面積：保留原值
        "b_age": "-5",  # 負屋齡：保留原值
    }
    row_empty_numeric = {
        **_sample_base_row(person_sn=3, household_sn=12),
        "coun_cd": "00123",  # 全數字帶前導零：不得被自動推斷成整數
        "addr_city_cd": "00123456",
        "addr_village_cd": "001",
        "b_area": "",
        "b_age": "",
    }

    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv"
    _write_rows_csv(
        source_csv,
        SOURCE_COLUMN_NAMES,
        [row_na, row_empty_and_anomalies, row_empty_numeric],
    )

    config = _make_config(tmp_path)
    result = ingest_bronze_snapshot(source_csv, config)
    assert result.is_success is True
    assert result.snapshot is not None
    snapshot_id = result.snapshot.snapshot_id

    raw_table = read_bronze_raw(snapshot_id, config)
    assert tuple(raw_table.column_names) == SOURCE_COLUMN_NAMES
    assert all(pa.types.is_string(field.type) for field in raw_table.schema)
    raw_rows = raw_table.to_pylist()
    assert len(raw_rows) == 3
    # Bronze 保存原始值，不做任何修正或正規化
    assert raw_rows[0]["coun_cd"] == "09007"
    assert raw_rows[0]["addr_village_cd"] == "NA"
    assert raw_rows[0]["first_child_birthday"] == "NA"
    assert raw_rows[1]["addr_village_cd"] == ""
    assert raw_rows[1]["first_child_birthday"] == ""
    assert raw_rows[1]["birthday_date"] == "2099-01-01"
    assert raw_rows[1]["b_area"] == "-12.50"
    assert raw_rows[1]["b_age"] == "-5"
    assert raw_rows[2]["coun_cd"] == "00123"
    assert raw_rows[2]["b_area"] == ""

    typed_table = read_bronze_typed(snapshot_id, config)
    assert tuple(typed_table.column_names) == SOURCE_COLUMN_NAMES
    for col_spec in SOURCE_COLUMNS:
        arrow_type = typed_table.schema.field(col_spec.name).type
        if col_spec.dtype == "int":
            assert pa.types.is_int64(arrow_type), f"{col_spec.name}: {arrow_type}"
        elif col_spec.dtype == "str":
            assert pa.types.is_string(arrow_type), f"{col_spec.name}: {arrow_type}"
        elif col_spec.dtype == "date":
            assert pa.types.is_date32(arrow_type), f"{col_spec.name}: {arrow_type}"
        elif col_spec.dtype == "numeric":
            assert pa.types.is_floating(arrow_type), f"{col_spec.name}: {arrow_type}"

    typed_rows = typed_table.to_pylist()
    assert typed_rows[0]["person_sn"] == 1
    assert typed_rows[0]["coun_cd"] == "09007"
    assert typed_rows[0]["addr_city_cd"] == "09007010"
    assert typed_rows[0]["addr_village_cd"] is None
    assert typed_rows[0]["birthday_date"] == date(2000, 2, 29)
    assert typed_rows[0]["first_child_birthday"] is None
    assert typed_rows[0]["b_area"] == 45.75
    assert typed_rows[0]["b_age"] == 12

    assert typed_rows[1]["coun_cd"] == "09020"
    assert typed_rows[1]["addr_village_cd"] is None
    assert typed_rows[1]["birthday_date"] == date(2099, 1, 1)
    assert typed_rows[1]["first_child_birthday"] is None
    assert typed_rows[1]["first_own_house_year"] is None
    assert typed_rows[1]["b_area"] == -12.5
    assert typed_rows[1]["b_age"] == -5

    assert typed_rows[2]["coun_cd"] == "00123"
    assert typed_rows[2]["addr_city_cd"] == "00123456"
    assert typed_rows[2]["addr_village_cd"] == "001"
    assert typed_rows[2]["b_area"] is None
    assert typed_rows[2]["b_age"] is None

    with pytest.raises(KeyError):
        read_bronze_raw("nonexistent_snapshot", config)
    with pytest.raises(KeyError):
        read_bronze_typed("nonexistent_snapshot", config)


def test_ingest_accepts_lowercase_official_filename(tmp_path: Path):
    source_csv = tmp_path / "moi_people_house_dtl_simulation.csv"
    write_fixture_csv(source_csv, n_households=2, seed=1)

    config = _make_config(tmp_path)
    result = ingest_bronze_snapshot(source_csv, config)

    assert result.is_success is True
    assert result.snapshot is not None
    assert result.snapshot.source_filename == "moi_people_house_dtl_simulation.csv"


@pytest.mark.parametrize(
    "bad_filename",
    [
        "unrelated_dataset.csv",
        "MOI_PEOPLE_HOUSE_DTL_SIMULATION.txt",
        "MOI_PEOPLE_HOUSE_DTL_SIMULATION2023.csv",
        "MOI_PEOPLE_HOUSE_DTL_SIMULATION_.csv",
    ],
)
def test_ingest_rejects_invalid_filename_without_polluting_snapshots(
    tmp_path: Path, bad_filename: str
):
    source_csv = tmp_path / bad_filename
    write_fixture_csv(source_csv, n_households=2, seed=2)

    config = _make_config(tmp_path)
    result = ingest_bronze_snapshot(source_csv, config)

    assert result.is_success is False
    assert result.outcome == "contract_failed"
    assert result.snapshot is None
    assert any(v.code == "filename_invalid" for v in result.violations)
    assert list_snapshots(config) == []
    assert not (config.bronze_dir / "snapshots").exists()

    runs = list_ingestion_runs(config)
    assert len(runs) == 1
    assert runs[0].outcome == "contract_failed"
    assert runs[0].snapshot_id is None
    assert any(v.code == "filename_invalid" for v in runs[0].violations)


def test_ingest_rejects_missing_column(tmp_path: Path):
    base_row = _sample_base_row()
    fieldnames = tuple(c for c in SOURCE_COLUMN_NAMES if c != "b_area")
    row = {k: v for k, v in base_row.items() if k != "b_area"}
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_missing.csv"
    _write_rows_csv(source_csv, fieldnames, [row])

    config = _make_config(tmp_path)
    result = ingest_bronze_snapshot(source_csv, config)

    assert result.is_success is False
    assert result.outcome == "contract_failed"
    assert result.snapshot is None
    assert any(v.code == "missing_columns" and v.column == "b_area" for v in result.violations)
    assert list_snapshots(config) == []


def test_ingest_rejects_extra_column(tmp_path: Path):
    base_row = _sample_base_row()
    fieldnames = (*SOURCE_COLUMN_NAMES, "unexpected_extra_col")
    row = {**base_row, "unexpected_extra_col": "x"}
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_extra.csv"
    _write_rows_csv(source_csv, fieldnames, [row])

    config = _make_config(tmp_path)
    result = ingest_bronze_snapshot(source_csv, config)

    assert result.is_success is False
    assert any(
        v.code == "unknown_columns" and v.column == "unexpected_extra_col"
        for v in result.violations
    )
    assert list_snapshots(config) == []


def test_ingest_rejects_reordered_columns(tmp_path: Path):
    base_row = _sample_base_row()
    swapped = list(SOURCE_COLUMN_NAMES)
    swapped[0], swapped[1] = swapped[1], swapped[0]
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_order.csv"
    _write_rows_csv(source_csv, tuple(swapped), [base_row])

    config = _make_config(tmp_path)
    result = ingest_bronze_snapshot(source_csv, config)

    assert result.is_success is False
    assert any(v.code == "column_order_mismatch" for v in result.violations)
    assert list_snapshots(config) == []


def test_ingest_rejects_doc_column_new_disability_category_with_decision_reference(tmp_path: Path):
    base_row = _sample_base_row()
    renamed = tuple(
        "new_disability_category" if c == "disability_lv" else c for c in SOURCE_COLUMN_NAMES
    )
    row = {
        ("new_disability_category" if k == "disability_lv" else k): v for k, v in base_row.items()
    }
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_doccol.csv"
    _write_rows_csv(source_csv, renamed, [row])

    config = _make_config(tmp_path)
    result = ingest_bronze_snapshot(source_csv, config)

    assert result.is_success is False
    assert any(
        v.code == "unknown_columns" and v.column == "new_disability_category"
        for v in result.violations
    )
    assert any("disability_lv" in v.message for v in result.violations)
    assert list_snapshots(config) == []


def test_ingest_rejects_malformed_row_column_count_and_empty_file(tmp_path: Path):
    config = _make_config(tmp_path)

    empty_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_empty.csv"
    empty_csv.write_text("", encoding="utf-8")
    empty_res = ingest_bronze_snapshot(empty_csv, config)
    assert empty_res.is_success is False
    assert any(v.code == "empty_file" for v in empty_res.violations)

    malformed_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_malformed.csv"
    header = ",".join(SOURCE_COLUMN_NAMES)
    malformed_csv.write_text(f"{header}\n1,2,3\n", encoding="utf-8")
    malformed_res = ingest_bronze_snapshot(malformed_csv, config)
    assert malformed_res.is_success is False
    assert any(v.code == "csv_parse_error" for v in malformed_res.violations)
    assert list_snapshots(config) == []


@pytest.mark.parametrize(
    "bad_date",
    [
        "2023/06/30",
        "2023-6-3",
        "20230630",
        "112-06-30",
        "2023-02-29",
        "not-a-date",
        " 2023-06-30 ",
    ],
)
def test_ingest_rejects_non_strict_iso_or_invalid_dates(tmp_path: Path, bad_date: str):
    row = {**_sample_base_row(), "birthday_date": bad_date}
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_baddate.csv"
    _write_rows_csv(source_csv, SOURCE_COLUMN_NAMES, [row])

    config = _make_config(tmp_path)
    result = ingest_bronze_snapshot(source_csv, config)

    assert result.is_success is False
    assert result.outcome == "contract_failed"
    assert any(
        v.code == "invalid_date" and v.column == "birthday_date" and v.bad_row_count == 1
        for v in result.violations
    )
    assert list_snapshots(config) == []


@pytest.mark.parametrize(
    ("column", "bad_value"),
    [
        ("b_age", "abc"),
        ("move_cnt", "12.5"),
        ("person_sn", "   "),
        ("person_sn", "1.5e+01"),
        ("household_sn", "1e-2"),
    ],
)
def test_ingest_rejects_unparseable_integers(tmp_path: Path, column: str, bad_value: str):
    row = {**_sample_base_row(), column: bad_value}
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_badint.csv"
    _write_rows_csv(source_csv, SOURCE_COLUMN_NAMES, [row])

    config = _make_config(tmp_path)
    result = ingest_bronze_snapshot(source_csv, config)

    assert result.is_success is False
    assert any(
        v.code == "invalid_int" and v.column == column and v.bad_row_count == 1
        for v in result.violations
    )
    assert list_snapshots(config) == []


@pytest.mark.parametrize("bad_numeric", ["not-a-number", "NaN", "Infinity", "-inf", "12.3.4"])
def test_ingest_rejects_unparseable_numeric_values(tmp_path: Path, bad_numeric: str):
    row = {**_sample_base_row(), "b_area": bad_numeric}
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_badnum.csv"
    _write_rows_csv(source_csv, SOURCE_COLUMN_NAMES, [row])

    config = _make_config(tmp_path)
    result = ingest_bronze_snapshot(source_csv, config)

    assert result.is_success is False
    assert any(
        v.code == "invalid_numeric" and v.column == "b_area" and v.bad_row_count == 1
        for v in result.violations
    )
    assert list_snapshots(config) == []


def test_contract_violation_does_not_pollute_existing_registered_snapshot(tmp_path: Path):
    config = _make_config(tmp_path)

    valid_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_valid.csv"
    write_fixture_csv(valid_csv, n_households=3, seed=7)
    first = ingest_bronze_snapshot(valid_csv, config)
    assert first.is_success is True
    assert first.snapshot is not None

    bad_row = {
        **_sample_base_row(person_sn=99, household_sn=99),
        "movein_date": "2023/06/30",
        "b_area": "broken",
    }
    bad_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_bad.csv"
    _write_rows_csv(bad_csv, SOURCE_COLUMN_NAMES, [bad_row])
    second = ingest_bronze_snapshot(bad_csv, config)

    assert second.is_success is False
    assert second.outcome == "contract_failed"
    assert second.snapshot is None
    violation_pairs = {(v.code, v.column) for v in second.violations}
    assert ("invalid_date", "movein_date") in violation_pairs
    assert ("invalid_numeric", "b_area") in violation_pairs

    snapshots = list_snapshots(config)
    assert len(snapshots) == 1
    assert snapshots[0].snapshot_id == first.snapshot.snapshot_id
    assert len(list((config.bronze_dir / "snapshots").iterdir())) == 1

    runs = list_ingestion_runs(config)
    assert len(runs) == 2
    assert runs[0].outcome == "registered"
    assert runs[1].outcome == "contract_failed"
    assert runs[1].snapshot_id is None


def test_ingest_same_source_twice_is_idempotent_with_auditable_rerun(tmp_path: Path):
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv"
    write_fixture_csv(source_csv, n_households=4, seed=21)
    with source_csv.open(encoding="utf-8", newline="") as f:
        expected_rows = sum(1 for _ in csv.reader(f)) - 1

    config = _make_config(tmp_path, data_version="2023H1")
    first = ingest_bronze_snapshot(source_csv, config)
    second = ingest_bronze_snapshot(source_csv, config)

    assert first.is_success is True
    assert first.outcome == "registered"
    assert first.snapshot is not None

    assert second.is_success is True
    assert second.outcome == "duplicate_skipped"
    assert second.run_id != first.run_id
    assert second.snapshot is not None
    assert second.snapshot.snapshot_id == first.snapshot.snapshot_id

    snapshots = list_snapshots(config)
    assert len(snapshots) == 1
    assert len(list((config.bronze_dir / "snapshots").iterdir())) == 1

    total_bronze_rows = sum(read_bronze_raw(s.snapshot_id, config).num_rows for s in snapshots)
    assert total_bronze_rows == expected_rows

    runs = list_ingestion_runs(config)
    assert len(runs) == 2
    assert runs[0].run_id == first.run_id
    assert runs[0].outcome == "registered"
    assert runs[0].snapshot_id == first.snapshot.snapshot_id
    assert runs[1].run_id == second.run_id
    assert runs[1].outcome == "duplicate_skipped"
    assert runs[1].snapshot_id == first.snapshot.snapshot_id
    assert runs[1].source_sha256 == first.snapshot.source_sha256


def test_ingest_revision_with_same_data_version_supersedes_without_overwriting(tmp_path: Path):
    config_2023 = _make_config(tmp_path, data_version="2023H1")

    csv_v1 = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1_v1.csv"
    write_fixture_csv(csv_v1, n_households=3, seed=101)
    v1_sha = hashlib.sha256(csv_v1.read_bytes()).hexdigest()

    csv_v2 = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1_v2.csv"
    write_fixture_csv(csv_v2, n_households=4, seed=102)
    v2_sha = hashlib.sha256(csv_v2.read_bytes()).hexdigest()

    csv_v3 = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1_v3.csv"
    write_fixture_csv(csv_v3, n_households=5, seed=103)

    res_v1 = ingest_bronze_snapshot(csv_v1, config_2023)
    res_v2 = ingest_bronze_snapshot(csv_v2, config_2023)
    res_v3 = ingest_bronze_snapshot(csv_v3, config_2023)

    assert res_v1.outcome == "registered"
    assert res_v1.snapshot is not None
    assert res_v1.snapshot.supersedes_snapshot_id is None

    assert res_v2.is_success is True
    assert res_v2.outcome == "revision_registered"
    assert res_v2.snapshot is not None
    assert res_v2.snapshot.status == "candidate"
    assert res_v2.snapshot.supersedes_snapshot_id == res_v1.snapshot.snapshot_id
    assert res_v2.snapshot.snapshot_id != res_v1.snapshot.snapshot_id

    assert res_v3.outcome == "revision_registered"
    assert res_v3.snapshot is not None
    assert res_v3.snapshot.supersedes_snapshot_id == res_v2.snapshot.snapshot_id

    # 舊版來源檔不可被覆寫，兩版皆能各自讀回原始內容
    assert hashlib.sha256(res_v1.snapshot.bronze_path.read_bytes()).hexdigest() == v1_sha
    assert hashlib.sha256(res_v2.snapshot.bronze_path.read_bytes()).hexdigest() == v2_sha
    v1_rows = read_bronze_raw(res_v1.snapshot.snapshot_id, config_2023)
    v2_rows = read_bronze_raw(res_v2.snapshot.snapshot_id, config_2023)
    assert v1_rows.num_rows == res_v1.snapshot.source_row_count
    assert v2_rows.num_rows == res_v2.snapshot.source_row_count
    assert v1_rows.num_rows != v2_rows.num_rows

    # 重跑舊版 v1 仍應冪等跳過，不新增第 4 個快照
    rerun_v1 = ingest_bronze_snapshot(csv_v1, config_2023)
    assert rerun_v1.outcome == "duplicate_skipped"
    assert rerun_v1.snapshot is not None
    assert rerun_v1.snapshot.snapshot_id == res_v1.snapshot.snapshot_id
    assert len(list_snapshots(config_2023)) == 3


def test_ingest_new_data_version_creates_independent_snapshot(tmp_path: Path):
    config_2023 = _make_config(tmp_path, data_version="2023H1")
    config_2024 = BronzeConfig(
        bronze_dir=tmp_path / "bronze",
        duckdb_path=tmp_path / "warehouse.duckdb",
        data_version="2024H1",
        reference_date=date(2024, 6, 30),
    )

    csv_2023 = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2023H1.csv"
    write_fixture_csv(csv_2023, n_households=2, seed=201)
    csv_2024 = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_2024H1.csv"
    write_fixture_csv(csv_2024, n_households=3, seed=202)

    res_2023 = ingest_bronze_snapshot(csv_2023, config_2023)
    res_2024 = ingest_bronze_snapshot(csv_2024, config_2024)

    assert res_2023.outcome == "registered"
    assert res_2024.outcome == "registered"
    assert res_2024.snapshot is not None
    assert res_2024.snapshot.supersedes_snapshot_id is None
    assert len(list_snapshots(config_2024)) == 2


def test_bronze_config_loads_from_yaml_example():
    example_yaml = Path(__file__).resolve().parents[1] / "config" / "config.example.yaml"
    config = BronzeConfig.from_yaml(example_yaml)

    assert config.bronze_dir == Path("data/bronze")
    assert config.duckdb_path == Path("data/warehouse.duckdb")
    assert config.source_filename_prefix == "MOI_PEOPLE_HOUSE_DTL_SIMULATION"
    assert config.data_version == "CHANGE_ME"
    assert config.reference_date == date(2023, 6, 30)


def test_ingest_accepts_exact_integer_scientific_notation_and_preserves_raw(tmp_path: Path):
    row = {
        **_sample_base_row(),
        "person_sn": "1e+05",
        "household_sn": "2e+06",
        "b_area": "1.25e+02",
    }
    source_csv = tmp_path / "MOI_PEOPLE_HOUSE_DTL_SIMULATION_sci.csv"
    _write_rows_csv(source_csv, SOURCE_COLUMN_NAMES, [row])

    config = _make_config(tmp_path)
    result = ingest_bronze_snapshot(source_csv, config)

    assert result.is_success is True
    assert result.snapshot is not None

    raw_rows = read_bronze_raw(result.snapshot.snapshot_id, config).to_pylist()
    assert raw_rows[0]["person_sn"] == "1e+05"
    assert raw_rows[0]["household_sn"] == "2e+06"
    assert raw_rows[0]["b_area"] == "1.25e+02"

    typed_rows = read_bronze_typed(result.snapshot.snapshot_id, config).to_pylist()
    assert typed_rows[0]["person_sn"] == 100000
    assert typed_rows[0]["household_sn"] == 2000000
    assert typed_rows[0]["b_area"] == 125.0


