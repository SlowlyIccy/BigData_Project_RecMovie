"""
Ingest TMDB Movies Dataset → Bronze Layer
อ่าน CSV จาก data/raw/tmdb/ พร้อม parse JSON columns
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, IntegerType, FloatType,
    StringType, DoubleType, LongType
)
from src.utils.spark_session import get_or_create_spark_session, stop_spark_session
from src.utils.logger import get_logger
from src.utils.quality_checks import run_bronze_checks
from config.paths import RAW_TMDB

log = get_logger("ingest_tmdb")

# ──────────────────────────────────────────────
# TMDB Movies Schema
# ──────────────────────────────────────────────
TMDB_SCHEMA = StructType([
    StructField("id", IntegerType(), False),
    StructField("title", StringType(), True),
    StructField("vote_average", DoubleType(), True),
    StructField("vote_count", IntegerType(), True),
    StructField("status", StringType(), True),
    StructField("release_date", StringType(), True),
    StructField("revenue", LongType(), True),
    StructField("runtime", IntegerType(), True),
    StructField("budget", LongType(), True),
    StructField("original_language", StringType(), True),
    StructField("original_title", StringType(), True),
    StructField("overview", StringType(), True),
    StructField("popularity", DoubleType(), True),
    StructField("genres", StringType(), True),
    StructField("production_companies", StringType(), True),
    StructField("production_countries", StringType(), True),
    StructField("spoken_languages", StringType(), True),
    StructField("keywords", StringType(), True),
])

# Credits schema (cast, crew)
CREDITS_SCHEMA = StructType([
    StructField("movie_id", IntegerType(), False),
    StructField("title", StringType(), True),
    StructField("cast", StringType(), True),
    StructField("crew", StringType(), True),
])


def ingest_tmdb_movies(spark: SparkSession) -> None:
    """อ่าน TMDB movies CSV → Parquet"""
    log.info("📥 Ingesting TMDB movies dataset...")
    input_path = str(RAW_TMDB / "tmdb_movies.csv")

    df = spark.read.csv(
        input_path,
        header=True,
        schema=TMDB_SCHEMA,
        multiLine=True,
        escape='"'
    )
    run_bronze_checks(df, "tmdb_movies")

    output_path = str(RAW_TMDB / "movies_parquet")
    df.write.mode("overwrite").parquet(output_path)
    log.info(f"✅ TMDB movies saved → {output_path} ({df.count():,} rows)")


def ingest_tmdb_credits(spark: SparkSession) -> None:
    """อ่าน TMDB credits CSV → Parquet"""
    log.info("📥 Ingesting TMDB credits dataset...")
    input_path = str(RAW_TMDB / "credits.csv")

    df = spark.read.csv(
        input_path,
        header=True,
        schema=CREDITS_SCHEMA,
        multiLine=True,
        escape='"'
    )
    run_bronze_checks(df, "tmdb_credits")

    output_path = str(RAW_TMDB / "credits_parquet")
    df.write.mode("overwrite").parquet(output_path)
    log.info(f"✅ TMDB credits saved → {output_path} ({df.count():,} rows)")


def run_all(spark: SparkSession = None) -> None:
    """รัน ingest ทั้งหมดของ TMDB"""
    own_spark = spark is None
    if own_spark:
        spark = get_or_create_spark_session("Ingest_TMDB")

    log.info("=" * 60)
    log.info("🎬 Starting TMDB Ingestion")
    log.info("=" * 60)

    try:
        ingest_tmdb_movies(spark)
        ingest_tmdb_credits(spark)
        log.info("🎉 TMDB ingestion completed!")
    finally:
        if own_spark:
            stop_spark_session(spark)


if __name__ == "__main__":
    run_all()
