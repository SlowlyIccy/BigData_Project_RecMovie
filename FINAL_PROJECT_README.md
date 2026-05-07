# Final Project Guide

## Project Summary

This project delivers an end-to-end data pipeline and dashboard:

1. Ingest raw CSV/TSV/Parquet data assets from `data/`
2. Clean duplicated rows, normalize column names, trim text fields, and coerce common numeric fields
3. Export cleaned data to Parquet in `data/processed/`
4. Analyze each dataset and write reports to `reports/`
5. Benchmark CSV vs Parquet file size, read time, and groupby analysis time
6. Present insights through the Streamlit dashboard and Airflow web UI

## Data Size And Cleanup

The original local `data/` folder reached about 87.7 GB because it contained multiple copies/layers of the same source:

- compressed download archive
- raw Amazon review TSV files
- bronze/intermediate Parquet outputs
- processed dashboard artifacts

For a stable final demo, the data was cleaned down to an Amazon review subset of about 19.45 GB. This keeps the project in a big-data range while making Airflow, benchmark runs, and the dashboard practical on a student laptop.

Cleanup command:

```bat
powershell -ExecutionPolicy Bypass -File scripts\cleanup_data_under_30gb.ps1
```

Dry run:

```bat
powershell -ExecutionPolicy Bypass -File scripts\cleanup_data_under_30gb.ps1 -DryRun
```

The benchmark uses sample rows from each large source file/dataset instead of loading the full 19.45 GB into memory at once. This is intentional: it keeps the benchmark reproducible while still reporting the real source data size.

## Main Commands

Run the Streamlit dashboard:

```bat
streamlit run dashboard/app.py
```

Run Airflow on Windows with Docker:

```bat
docker compose -f docker-compose.airflow.yml up
```

Open Airflow:

```text
http://localhost:8081
```

Run the pipeline without Airflow:

```bat
python scripts\final_project_pipeline.py --sample-rows 100000
```

## Airflow DAGs

Use these DAGs in the Airflow web UI:

- `final_project_data_pipeline`: ingest, clean, export Parquet, analyze, and benchmark all CSV files under `data/`
- `recommendation_pipeline`: build recommendation outputs used by the dashboard

For final project grading, trigger `final_project_data_pipeline` first.

## Generated Outputs

After running `final_project_data_pipeline`, these files should exist:

```text
data/processed/*.parquet
reports/benchmark_results.csv
reports/pipeline_metadata.json
reports/*_analysis.json
reports/analysis_summary.csv
```

These generated files are ignored by git because they can be recreated by Airflow.

## Dashboard Pages

The existing dashboard pages provide project analysis and recommendations. The added `Benchmark` page reads:

```text
reports/benchmark_results.csv
reports/pipeline_metadata.json
data/processed/*.parquet
```

It shows:

- number of datasets and total rows
- CSV vs Parquet size
- CSV vs Parquet read time
- CSV vs Parquet groupby analysis time
- generated Parquet artifacts

## Rubric Mapping

Data pipeline, 15%:

- `scripts/final_project_pipeline.py`
- `airflow/dags/final_project_pipeline_dag.py`
- outputs in `data/processed/` and `reports/`
- local dataset subset is about 19.45 GB after cleanup

Dashboard and analysis, 15%:

- Streamlit dashboard pages under `dashboard/pages/`
- Project Summary page for presentation flow
- Benchmark page for pipeline/benchmark visibility
- Recommendations page cleaned to skip invalid `NaN` movie rows

Benchmark, 10%:

- `reports/benchmark_results.csv`
- source vs Parquet sample comparisons for size and time
- real source size is shown separately from sample benchmark rows

Documentation/repo structure, 10%:

- `FINAL_PROJECT_README.md`
- `airflow/README.md`
- Docker compose and requirements files

Presentation/Q&A, 10%:

- Explain why the dataset was chosen
- Explain pipeline stages and Airflow DAG
- Show dashboard pages
- Show benchmark results and why Parquet is useful
- Explain one issue fixed during development: handling missing `rating_count` values in Recommendations
- Explain why the dataset was reduced from duplicated local layers to a 19.45 GB subset

## Presentation Talking Points

- The pipeline converts raw CSV data to Parquet because Parquet is smaller and faster for repeated analytic reads.
- Airflow is used to make the workflow reproducible: ingest, clean, export, analyze, benchmark.
- The benchmark page makes performance results visible in the dashboard instead of leaving them only in terminal output.
- Missing values are handled before display so the dashboard does not crash when source data contains `NaN`.
