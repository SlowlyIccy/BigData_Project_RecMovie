from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path
from typing import Any

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
BRONZE_DIR = DATA_DIR / "bronze"
PROCESSED_DIR = DATA_DIR / "processed"
REPORTS_DIR = PROJECT_ROOT / "reports"
DEFAULT_SAMPLE_ROWS = int(os.environ.get("PIPELINE_SAMPLE_ROWS", "100000"))


def file_size_mb(path: Path) -> float:
    return round(path.stat().st_size / (1024 * 1024), 4)


def directory_size_mb(path: Path) -> float:
    total = sum(file.stat().st_size for file in path.rglob("*") if file.is_file() and not file.name.startswith("."))
    return round(total / (1024 * 1024), 4)


def dataset_name(path: Path) -> str:
    if path.is_dir():
        return path.name
    return path.stem.replace(".tsv", "")


def discover_input_assets(input_dir: Path) -> list[Path]:
    ignored_parts = {".git", ".venv", "venv", "__pycache__", "airflow_home", "processed"}
    assets: list[Path] = []

    for pattern in ("*.csv", "*.tsv"):
        for path in input_dir.rglob(pattern):
            parts = {part.lower() for part in path.parts}
            if ignored_parts.intersection(parts):
                continue
            assets.append(path)

    for base_dir in [input_dir / "bronze", input_dir / "silver", input_dir / "gold"]:
        if not base_dir.exists():
            continue
        for directory in base_dir.rglob("*"):
            if directory.is_dir() and any(directory.glob("part-*.parquet")):
                assets.append(directory)

    return sorted(set(assets), key=lambda item: str(item))


def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    clean = df.copy()
    clean.columns = [
        str(column).strip().lower().replace(" ", "_").replace("-", "_")
        for column in clean.columns
    ]
    return clean


def make_hashable(value: Any) -> Any:
    if isinstance(value, (list, tuple, set)):
        return json.dumps(list(value), ensure_ascii=False, default=str)
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
    if hasattr(value, "tolist") and not isinstance(value, (str, bytes)):
        try:
            converted = value.tolist()
            if isinstance(converted, (list, dict)):
                return json.dumps(converted, ensure_ascii=False, sort_keys=True, default=str)
        except Exception:
            return str(value)
    return value


def clean_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    clean = normalize_columns(df)
    for column in clean.select_dtypes(include=["object"]).columns:
        clean[column] = clean[column].map(make_hashable)
    clean = clean.drop_duplicates()

    for column in clean.select_dtypes(include=["object"]).columns:
        clean[column] = clean[column].astype("string").str.strip()
        clean[column] = clean[column].replace({"": pd.NA, "nan": pd.NA, "None": pd.NA, "null": pd.NA})

    for column in clean.columns:
        lower = column.lower()
        if lower.endswith("_id") or lower in {"userid", "user_id", "movieid", "movie_id", "customer_id", "product_id"}:
            numeric = pd.to_numeric(clean[column], errors="coerce")
            if numeric.notna().any():
                clean[column] = numeric.astype("Int64")
        elif lower in {"rating", "score", "star_rating", "avg_rating", "average_rating"}:
            clean[column] = pd.to_numeric(clean[column], errors="coerce")

    return clean


def read_text_sample(path: Path, sample_rows: int) -> tuple[pd.DataFrame, float]:
    separator = "\t" if path.suffix.lower() == ".tsv" else ","
    start = time.perf_counter()
    df = pd.read_csv(
        path,
        sep=separator,
        nrows=sample_rows,
        low_memory=False,
        on_bad_lines="skip",
    )
    return df, time.perf_counter() - start


def read_parquet_sample(path: Path, sample_rows: int) -> tuple[pd.DataFrame, float]:
    import pyarrow.parquet as pq

    parquet_files = sorted(path.glob("part-*.parquet")) if path.is_dir() else [path]
    if not parquet_files:
        raise FileNotFoundError(f"No parquet part files found in {path}")
    start = time.perf_counter()
    parquet_file = pq.ParquetFile(parquet_files[0])
    batches = parquet_file.iter_batches(batch_size=sample_rows)
    try:
        first_batch = next(batches)
    except StopIteration:
        return pd.DataFrame(), time.perf_counter() - start
    df = first_batch.to_pandas()
    return df, time.perf_counter() - start


def write_sample_parquet(df: pd.DataFrame, output_path: Path) -> float:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    start = time.perf_counter()
    df.to_parquet(output_path, index=False)
    return time.perf_counter() - start


def read_written_parquet(path: Path) -> tuple[pd.DataFrame, float]:
    start = time.perf_counter()
    df = pd.read_parquet(path)
    return df, time.perf_counter() - start


def benchmark_groupby(df: pd.DataFrame) -> float:
    start = time.perf_counter()
    if df.empty:
        return time.perf_counter() - start

    rating_col = next((col for col in ["rating", "star_rating", "score"] if col in df.columns), None)
    group_col = next(
        (
            col
            for col in ["movieid", "movie_id", "product_id", "customer_id", "marketplace", "product_category"]
            if col in df.columns
        ),
        df.columns[0],
    )

    if rating_col:
        df.groupby(group_col)[rating_col].agg(["count", "mean"]).sort_values("count", ascending=False).head(20)
    else:
        df.groupby(group_col).size().sort_values(ascending=False).head(20)
    return time.perf_counter() - start


def analyze_dataset(name: str, df: pd.DataFrame, source_size_mb: float, source_format: str) -> dict[str, Any]:
    analysis: dict[str, Any] = {
        "dataset": name,
        "source_format": source_format,
        "source_size_mb": source_size_mb,
        "sample_rows": int(len(df)),
        "columns": int(len(df.columns)),
        "missing_values": {column: int(df[column].isna().sum()) for column in df.columns},
    }

    numeric_columns = list(df.select_dtypes(include=["number"]).columns)
    if numeric_columns:
        analysis["numeric_summary"] = df[numeric_columns].describe().fillna(0).round(4).to_dict()

    categorical_columns = list(df.select_dtypes(include=["object", "string", "category"]).columns)
    top_categories: dict[str, dict[str, int]] = {}
    for column in categorical_columns[:8]:
        top_categories[column] = {
            str(key): int(value)
            for key, value in df[column].value_counts(dropna=False).head(10).items()
        }
    if top_categories:
        analysis["top_categories"] = top_categories

    return analysis


def process_asset(asset_path: Path, processed_dir: Path, reports_dir: Path, sample_rows: int) -> dict[str, Any]:
    name = dataset_name(asset_path)
    source_format = "parquet" if asset_path.is_dir() or asset_path.suffix.lower() == ".parquet" else asset_path.suffix.lower().lstrip(".")
    source_size_mb = directory_size_mb(asset_path) if asset_path.is_dir() else file_size_mb(asset_path)

    if source_format == "parquet":
        raw_df, source_read_seconds = read_parquet_sample(asset_path, sample_rows)
    else:
        raw_df, source_read_seconds = read_text_sample(asset_path, sample_rows)

    clean_df = clean_dataframe(raw_df)
    output_path = processed_dir / f"{name}_sample.parquet"
    parquet_write_seconds = write_sample_parquet(clean_df, output_path)
    parquet_df, parquet_read_seconds = read_written_parquet(output_path)

    source_groupby_seconds = benchmark_groupby(clean_df)
    parquet_groupby_seconds = benchmark_groupby(parquet_df)

    reports_dir.mkdir(parents=True, exist_ok=True)
    analysis_path = reports_dir / f"{name}_analysis.json"
    analysis = analyze_dataset(name, clean_df, source_size_mb, source_format)
    analysis_path.write_text(json.dumps(analysis, indent=2, ensure_ascii=False), encoding="utf-8")

    return {
        "dataset": name,
        "source_format": source_format,
        "source_path": str(asset_path),
        "parquet_path": str(output_path),
        "analysis_path": str(analysis_path),
        "rows": int(len(clean_df)),
        "sample_rows": int(len(clean_df)),
        "columns": int(len(clean_df.columns)),
        "source_size_mb": source_size_mb,
        "parquet_size_mb": file_size_mb(output_path),
        "csv_size_mb": source_size_mb,
        "csv_read_seconds": round(source_read_seconds, 6),
        "parquet_read_seconds": round(parquet_read_seconds, 6),
        "parquet_write_seconds": round(parquet_write_seconds, 6),
        "csv_groupby_seconds": round(source_groupby_seconds, 6),
        "parquet_groupby_seconds": round(parquet_groupby_seconds, 6),
        "benchmark_note": "large source benchmark uses sample rows to avoid loading the full dataset into memory",
    }


def run_pipeline(input_dir: Path, processed_dir: Path, reports_dir: Path, sample_rows: int = DEFAULT_SAMPLE_ROWS) -> pd.DataFrame:
    assets = discover_input_assets(input_dir)
    if not assets:
        raise FileNotFoundError(f"No CSV, TSV, or parquet dataset assets found under {input_dir}")

    results = [process_asset(path, processed_dir, reports_dir, sample_rows) for path in assets]
    benchmark_df = pd.DataFrame(results)
    reports_dir.mkdir(parents=True, exist_ok=True)
    benchmark_df.to_csv(reports_dir / "benchmark_results.csv", index=False)

    metadata = {
        "input_dir": str(input_dir),
        "processed_dir": str(processed_dir),
        "reports_dir": str(reports_dir),
        "datasets": int(len(results)),
        "sample_rows_per_large_file": int(sample_rows),
        "total_sample_rows": int(benchmark_df["sample_rows"].sum()),
        "total_source_size_mb": round(float(benchmark_df["source_size_mb"].sum()), 4),
        "total_parquet_sample_size_mb": round(float(benchmark_df["parquet_size_mb"].sum()), 4),
        "source_formats": benchmark_df["source_format"].value_counts().to_dict(),
    }
    (reports_dir / "pipeline_metadata.json").write_text(
        json.dumps(metadata, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    return benchmark_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the final project data pipeline and benchmark.")
    parser.add_argument("--input-dir", type=Path, default=DATA_DIR)
    parser.add_argument("--processed-dir", type=Path, default=PROCESSED_DIR)
    parser.add_argument("--reports-dir", type=Path, default=REPORTS_DIR)
    parser.add_argument("--sample-rows", type=int, default=DEFAULT_SAMPLE_ROWS)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    output = run_pipeline(args.input_dir, args.processed_dir, args.reports_dir, args.sample_rows)
    print(output.to_string(index=False))
