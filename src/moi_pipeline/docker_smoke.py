"""Docker 乾淨映像檔端到端 Smoke Test 執行器。

從乾淨環境依序驗證：
1. 映像檔未包含受官方授權限制之資料檔（CSV／PDF／Parquet／DuckDB）；
2. 以獨立合成 fixture 執行完整縮小批次管線（Bronze -> Silver -> 品質閘門 -> dbt Gold -> 發布）；
3. 以唯讀模式啟動 Streamlit Dashboard，並通過 `/_stcore/health` 與首頁 HTTP 200 健康檢查；
4. 驗證展示層腳本可無錯渲染目前合格版本，且 DuckDB 檔案位元組於展示層啟動後完全未更動。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from datetime import date
from pathlib import Path
from typing import Any

from streamlit.testing.v1 import AppTest

from moi_pipeline.dashboard.store import DashboardConfig, load_published_dashboard_data
from moi_pipeline.fixtures import REFERENCE_DATE, write_fixture_csv
from moi_pipeline.source_schema import SOURCE_FILENAME_PREFIX

DASHBOARD_APP_PATH = Path(__file__).resolve().parent / "dashboard" / "app.py"
REPO_ROOT = Path(__file__).resolve().parents[2]
_RESTRICTED_SUFFIXES: frozenset[str] = frozenset({".csv", ".pdf", ".parquet", ".duckdb"})


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify_clean_data_dir(data_dir: Path) -> None:
    """確認容器內的資料目錄不含任何官方受限資料檔（ADR-0003）。"""
    if not data_dir.exists():
        return
    found = [
        str(p.relative_to(data_dir))
        for p in data_dir.rglob("*")
        if p.is_file() and p.suffix.lower() in _RESTRICTED_SUFFIXES
    ]
    if found:
        raise RuntimeError(
            f"乾淨映像檔的資料目錄不得包含受限資料檔：{', '.join(sorted(found))}"
        )


def _wait_for_http_ok(
    url: str,
    *,
    proc: subprocess.Popen[str],
    timeout_seconds: float,
    expected_body: str | None = None,
) -> str:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    deadline = time.monotonic() + timeout_seconds
    last_error: str | None = None
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            stdout, stderr = proc.communicate(timeout=5)
            raise RuntimeError(
                f"Streamlit 進程於通過健康檢查前提前結束（exit={proc.returncode}）。\n"
                f"STDOUT:\n{stdout}\nSTDERR:\n{stderr}"
            )
        try:
            with opener.open(url, timeout=3) as resp:
                body = resp.read().decode("utf-8", errors="replace").strip()
                if resp.status == 200 and (expected_body is None or body == expected_body):
                    return body
                last_error = f"HTTP {resp.status}, body={body!r}"
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_error = str(exc)
        time.sleep(0.5)

    proc.terminate()
    try:
        stdout, stderr = proc.communicate(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        stdout, stderr = proc.communicate()
    raise TimeoutError(
        f"等待 {url} 健康檢查逾時（{timeout_seconds}s），最後錯誤：{last_error}\n"
        f"STDOUT:\n{stdout}\nSTDERR:\n{stderr}"
    )


def run_docker_smoke(
    *,
    work_dir: Path | None = None,
    households: int = 15,
    seed: int = 42,
    port: int = 8501,
    health_timeout: float = 60.0,
    check_clean_image: bool = True,
) -> dict[str, Any]:
    """執行縮小完整管線並驗證 Streamlit Dashboard 健康檢查與嚴格唯讀行為。"""
    if check_clean_image:
        verify_clean_data_dir(REPO_ROOT / "data")

    temp_ctx = (
        tempfile.TemporaryDirectory(prefix="moi-docker-smoke-")
        if work_dir is None
        else None
    )
    resolved_dir = Path(temp_ctx.name) if temp_ctx is not None else Path(work_dir)
    resolved_dir.mkdir(parents=True, exist_ok=True)

    prev_prefect_home = os.environ.get("PREFECT_HOME")
    prev_duckdb_env = os.environ.get("MOI_DUCKDB_PATH")
    prev_config_env = os.environ.get("MOI_CONFIG")
    prev_schema_env = os.environ.get("MOI_PUBLISHED_GOLD_SCHEMA")
    try:
        prefect_home = resolved_dir / "prefect_home"
        prefect_home.mkdir(parents=True, exist_ok=True)
        os.environ["PREFECT_HOME"] = str(prefect_home)

        from moi_pipeline.pipeline import PipelineConfig, run_snapshot_pipeline

        csv_path = resolved_dir / f"{SOURCE_FILENAME_PREFIX}_SMOKE.csv"
        write_fixture_csv(csv_path, n_households=households, seed=seed)

        pipe_cfg = PipelineConfig(
            bronze_dir=resolved_dir / "bronze",
            silver_dir=resolved_dir / "silver",
            quality_dir=resolved_dir / "quality",
            gold_dir=resolved_dir / "gold",
            duckdb_path=resolved_dir / "warehouse.duckdb",
            reference_date=date.fromisoformat(REFERENCE_DATE),
            task_retries=1,
            task_retry_delay_seconds=0.0,
        )
        manifest = run_snapshot_pipeline(
            source_path=csv_path,
            data_version="2023H1_SMOKE",
            config=pipe_cfg,
            auto_publish=True,
        )
        if manifest.status != "succeeded" or manifest.outcome != "published":
            raise RuntimeError(
                f"Smoke test 管線未成功發布：status={manifest.status}, outcome={manifest.outcome}"
            )

        db_hash_before = _sha256(pipe_cfg.duckdb_path)

        server_env = os.environ.copy()
        server_env["MOI_DUCKDB_PATH"] = str(pipe_cfg.duckdb_path.resolve())
        server_env.pop("MOI_CONFIG", None)
        server_env.pop("MOI_PUBLISHED_GOLD_SCHEMA", None)

        cmd = [
            sys.executable,
            "-m",
            "streamlit",
            "run",
            str(DASHBOARD_APP_PATH),
            "--server.headless",
            "true",
            "--server.address",
            "127.0.0.1",
            "--server.port",
            str(port),
            "--browser.gatherUsageStats",
            "false",
        ]
        proc = subprocess.Popen(
            cmd,
            env=server_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        try:
            health_body = _wait_for_http_ok(
                f"http://127.0.0.1:{port}/_stcore/health",
                proc=proc,
                timeout_seconds=health_timeout,
                expected_body="ok",
            )
            _wait_for_http_ok(
                f"http://127.0.0.1:{port}/",
                proc=proc,
                timeout_seconds=15.0,
            )
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)

        # 驗證展示層可直接唯讀載入目前合格版本且 Streamlit 應用腳本無例外渲染
        os.environ["MOI_DUCKDB_PATH"] = str(pipe_cfg.duckdb_path.resolve())
        os.environ.pop("MOI_CONFIG", None)
        os.environ.pop("MOI_PUBLISHED_GOLD_SCHEMA", None)

        dashboard_data = load_published_dashboard_data(
            DashboardConfig(duckdb_path=pipe_cfg.duckdb_path)
        )
        if dashboard_data is None or dashboard_data.metadata.release_id != manifest.release_id:
            raise RuntimeError("Smoke test 展示層未正確載入剛發布的目前合格版本。")

        at = AppTest.from_file(str(DASHBOARD_APP_PATH))
        at.run(timeout=30)
        if at.exception:
            raise RuntimeError(f"Smoke test 展示層渲染發生例外：{at.exception}")

        db_hash_after = _sha256(pipe_cfg.duckdb_path)
        if db_hash_after != db_hash_before:
            raise RuntimeError("Smoke test 展示層啟動或渲染後竟然更動了 DuckDB 檔案！")

        return {
            "status": "ok",
            "health_check": health_body,
            "data_version": dashboard_data.metadata.data_version,
            "release_id": dashboard_data.metadata.release_id,
            "township_count": len(dashboard_data.township_service_demand_proxy),
            "duckdb_unchanged": True,
        }
    finally:
        for key, prev in (
            ("PREFECT_HOME", prev_prefect_home),
            ("MOI_DUCKDB_PATH", prev_duckdb_env),
            ("MOI_CONFIG", prev_config_env),
            ("MOI_PUBLISHED_GOLD_SCHEMA", prev_schema_env),
        ):
            if prev is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = prev
        if temp_ctx is not None:
            temp_ctx.cleanup()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="MOI Docker 端到端縮小流程與 Dashboard 健康檢查")
    parser.add_argument("--work-dir", type=Path, default=None, help="選填暫存工作目錄")
    parser.add_argument("--households", type=int, default=15, help="合成 fixture 家戶數")
    parser.add_argument("--seed", type=int, default=42, help="隨機種子")
    parser.add_argument("--port", type=int, default=8501, help="Streamlit 健康檢查埠號")
    parser.add_argument("--health-timeout", type=float, default=60.0, help="等待健康檢查秒數")
    parser.add_argument(
        "--skip-clean-image-check",
        action="store_true",
        help="本機測試時略過檢查 repo data/ 目錄（Docker CI 一律開啟檢查）",
    )
    args = parser.parse_args(argv)
    summary = run_docker_smoke(
        work_dir=args.work_dir,
        households=args.households,
        seed=args.seed,
        port=args.port,
        health_timeout=args.health_timeout,
        check_clean_image=not bool(args.skip_clean_image_check),
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
