# Local Airflow

This project uses Airflow to orchestrate the recommendation data pipeline for the Streamlit dashboard.

## Setup

Airflow is easiest to run from WSL/Linux or Docker. Native Windows installs are not officially supported by Apache Airflow, and may fail with POSIX-only modules such as `fcntl`.

## Run With Docker On Windows

From the project root:

```bat
docker compose -f docker-compose.airflow.yml up
```

Then open `http://localhost:8081`.

The container runs Airflow on Linux and maps it to port `8081` on Windows. The DAG folder is mounted from `airflow/dags`, and pipeline outputs are written back to `data/processed`.

Stop Airflow:

```bat
docker compose -f docker-compose.airflow.yml down
```

Reset Airflow metadata only when you intentionally want a clean Airflow database:

```bat
docker compose -f docker-compose.airflow.yml down -v
```

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements-airflow.txt
```

Set the local environment:

```bash
export AIRFLOW_HOME="$PWD/airflow_home"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__WEBSERVER__WEB_SERVER_PORT=8081
export AIRFLOW__WEBSERVER__WORKERS=1
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
export PYTHONPATH="$PWD"
```

## Run

```bash
airflow standalone
```

Then open `http://localhost:8081` and enable the `recommendation_pipeline` DAG.

You can also use the local helper script from the project root:

```bash
python scripts/start_airflow_local.py
```

The helper starts Airflow in the background, writes logs to `airflow_home/airflow_standalone.log`, and prints the generated standalone login credentials when Airflow is ready. It does not delete or reset `airflow_home`.

The recommendation DAG runs:

1. Find and validate `ratings.csv` and `movies.csv`
2. Build recommendation outputs
3. Verify dashboard artifacts

The final project DAG is `final_project_data_pipeline`. It runs:

1. Ingest all CSV files under `data/`
2. Clean rows and normalize columns
3. Export Parquet files to `data/processed/`
4. Write analysis reports to `reports/`
5. Write benchmark results to `reports/benchmark_results.csv`

The local demo dataset is intentionally kept at about 19.45 GB after cleanup. The benchmark samples large source files instead of loading the entire dataset into memory, while still reporting the real source size in the dashboard.

Outputs are written to `data/processed/` by default:

- `recommendations.csv`
- `recommendation_user_profiles.csv`
- `recommendation_pipeline_metadata.json`

## Manual Pipeline Run

Run the pipeline without Airflow:

```bash
python scripts/recommendation_pipeline.py --top-n 10
```

You can override input and output paths:

```bash
python scripts/recommendation_pipeline.py \
  --ratings-path data/ratings.csv \
  --movies-path data/movies.csv \
  --output-dir data/processed \
  --top-n 10
```
