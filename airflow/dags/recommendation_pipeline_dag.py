from __future__ import annotations

import os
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
    dag_id="recommendation_pipeline",
    description="Prepare data, build recommendation outputs, and export dashboard artifacts.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["bigdata", "recommendations"],
)
def recommendation_pipeline() -> None:
    @task
    def load_and_validate_inputs() -> dict[str, str]:
        from scripts.recommendation_pipeline import find_first_file

        ratings_path = find_first_file(("data/ratings.csv", "ratings.csv", "ml-latest-small/ratings.csv"))
        movies_path = find_first_file(("data/movies.csv", "movies.csv", "ml-latest-small/movies.csv"))
        return {"ratings_path": str(ratings_path), "movies_path": str(movies_path)}

    @task
    def build_model_artifacts(paths: dict[str, str]) -> str:
        from scripts.recommendation_pipeline import DEFAULT_OUTPUT_DIR, run_pipeline

        output_dir = Path(os.environ.get("RECOMMENDATION_OUTPUT_DIR", DEFAULT_OUTPUT_DIR))
        run_pipeline(
            ratings_path=Path(paths["ratings_path"]),
            movies_path=Path(paths["movies_path"]),
            output_dir=output_dir,
            top_n=int(os.environ.get("RECOMMENDATION_TOP_N", "10")),
        )
        return str(output_dir)

    @task
    def verify_exports(output_dir: str) -> dict[str, str]:
        expected_files = [
            "recommendations.csv",
            "recommendation_user_profiles.csv",
            "recommendation_pipeline_metadata.json",
        ]
        missing = [name for name in expected_files if not (Path(output_dir) / name).exists()]
        if missing:
            raise FileNotFoundError(f"Missing recommendation pipeline exports: {missing}")
        return {"output_dir": output_dir, "status": "ok"}

    verify_exports(build_model_artifacts(load_and_validate_inputs()))


recommendation_pipeline()
