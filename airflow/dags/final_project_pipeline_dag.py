from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task


PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


DEFAULT_ARGS = {
    "owner": "bigdata",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="final_project_data_pipeline",
    description="Ingest, clean, export Parquet, analyze, and benchmark the project datasets.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["bigdata", "final-project", "benchmark"],
)
def final_project_data_pipeline() -> None:
    @task
    def ingest() -> list[str]:
        from scripts.final_project_pipeline import DATA_DIR, discover_input_assets

        assets = discover_input_assets(DATA_DIR)
        if not assets:
            raise FileNotFoundError(f"No CSV, TSV, or parquet assets found under {DATA_DIR}")
        return [str(path) for path in assets]

    @task
    def clean_export_analyze_benchmark(csv_paths: list[str]) -> str:
        from scripts.final_project_pipeline import DATA_DIR, DEFAULT_SAMPLE_ROWS, PROCESSED_DIR, REPORTS_DIR, run_pipeline

        if not csv_paths:
            raise FileNotFoundError("No data assets were provided by ingest task.")
        run_pipeline(DATA_DIR, PROCESSED_DIR, REPORTS_DIR, sample_rows=DEFAULT_SAMPLE_ROWS)
        return str(REPORTS_DIR)

    @task
    def write_summary(reports_dir: str) -> dict[str, str]:
        import json

        import pandas as pd

        report_path = Path(reports_dir)
        benchmark_files = sorted(report_path.glob("*_analysis.json"))
        if not benchmark_files:
            raise FileNotFoundError("No analysis files were generated.")

        rows = []
        for analysis_path in benchmark_files:
            payload = json.loads(analysis_path.read_text(encoding="utf-8"))
            rows.append(
                {
                    "dataset": payload["dataset"],
                    "rows": payload.get("rows", payload.get("sample_rows", 0)),
                    "columns": payload["columns"],
                    "source_format": payload.get("source_format", "unknown"),
                    "source_size_mb": payload.get("source_size_mb", 0),
                }
            )
        pd.DataFrame(rows).to_csv(report_path / "analysis_summary.csv", index=False)
        return {"reports_dir": reports_dir, "status": "ok"}

    write_summary(clean_export_analyze_benchmark(ingest()))


final_project_data_pipeline()
