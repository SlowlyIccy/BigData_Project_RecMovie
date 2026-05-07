"""
Ingest MovieLens 25M Dataset → Bronze Layer
อ่าน CSV files จาก data/raw/movielens/ เก็บเป็น Parquet ใน Bronze
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, IntegerType, FloatType,
    StringType, LongType, DoubleType
)
from src.utils.spark_session import get_or_create_spark_session, stop_spark_session
from src.utils.logger import get_logger
from src.utils.quality_checks import run_bronze_checks
from config.paths import RAW_MOVIELENS, SILVER_DIR

log = get_logger("ingest_movielens")

# ──────────────────────────────────────────────
# Schema definitions (กำหนด schema เองเพื่อความเร็ว)
# ──────────────────────────────────────────────
RATINGS_SCHEMA = StructType([
    StructField("userId", IntegerType(), False),
    StructField("movieId", IntegerType(), False),
    StructField("rating", FloatType(), False),
    StructField("timestamp", LongType(), False),
])

MOVIES_SCHEMA = StructType([
    StructField("movieId", IntegerType(), False),
    StructField("title", StringType(), False),
    StructField("genres", StringType(), True),
])

TAGS_SCHEMA = StructType([
    StructField("userId", IntegerType(), False),
    StructField("movieId", IntegerType(), False),
    StructField("tag", StringType(), True),
    StructField("timestamp", LongType(), False),
])

GENOME_SCORES_SCHEMA = StructType([
    StructField("movieId", IntegerType(), False),
    StructField("tagId", IntegerType(), False),
    StructField("relevance", DoubleType(), False),
])

GENOME_TAGS_SCHEMA = StructType([
    StructField("tagId", IntegerType(), False),
    StructField("tag", StringType(), False),
])


def ingest_ratings(spark: SparkSession) -> None:
    """อ่าน ratings.csv → Parquet"""
    log.info("📥 Ingesting MovieLens ratings.csv...")
    input_path = str(RAW_MOVIELENS / "ratings.csv")

    df = spark.read.csv(input_path, header=True, schema=RATINGS_SCHEMA)
    run_bronze_checks(df, "movielens_ratings")

    output_path = str(RAW_MOVIELENS / "ratings_parquet")
    df.write.mode("overwrite").parquet(output_path)
    log.info(f"✅ Ratings saved → {output_path} ({df.count():,} rows)")


def ingest_movies(spark: SparkSession) -> None:
    """อ่าน movies.csv → Parquet"""
    log.info("📥 Ingesting MovieLens movies.csv...")
    input_path = str(RAW_MOVIELENS / "movies.csv")

    df = spark.read.csv(input_path, header=True, schema=MOVIES_SCHEMA)
    run_bronze_checks(df, "movielens_movies")

    output_path = str(RAW_MOVIELENS / "movies_parquet")
    df.write.mode("overwrite").parquet(output_path)
    log.info(f"✅ Movies saved → {output_path} ({df.count():,} rows)")


def ingest_tags(spark: SparkSession) -> None:
    """อ่าน tags.csv → Parquet"""
    log.info("📥 Ingesting MovieLens tags.csv...")
    input_path = str(RAW_MOVIELENS / "tags.csv")

    df = spark.read.csv(input_path, header=True, schema=TAGS_SCHEMA)
    run_bronze_checks(df, "movielens_tags")

    output_path = str(RAW_MOVIELENS / "tags_parquet")
    df.write.mode("overwrite").parquet(output_path)
    log.info(f"✅ Tags saved → {output_path} ({df.count():,} rows)")


def ingest_genome_scores(spark: SparkSession) -> None:
    """อ่าน genome-scores.csv → Parquet"""
    log.info("📥 Ingesting MovieLens genome-scores.csv...")
    input_path = str(RAW_MOVIELENS / "genome-scores.csv")

    df = spark.read.csv(input_path, header=True, schema=GENOME_SCORES_SCHEMA)
    run_bronze_checks(df, "movielens_genome_scores")

    output_path = str(RAW_MOVIELENS / "genome_scores_parquet")
    df.write.mode("overwrite").parquet(output_path)
    log.info(f"✅ Genome scores saved → {output_path} ({df.count():,} rows)")


def ingest_genome_tags(spark: SparkSession) -> None:
    """อ่าน genome-tags.csv → Parquet"""
    log.info("📥 Ingesting MovieLens genome-tags.csv...")
    input_path = str(RAW_MOVIELENS / "genome-tags.csv")

    df = spark.read.csv(input_path, header=True, schema=GENOME_TAGS_SCHEMA)
    run_bronze_checks(df, "movielens_genome_tags")

    output_path = str(RAW_MOVIELENS / "genome_tags_parquet")
    df.write.mode("overwrite").parquet(output_path)
    log.info(f"✅ Genome tags saved → {output_path} ({df.count():,} rows)")


def run_all(spark: SparkSession = None) -> None:
    """รัน ingest ทั้งหมดของ MovieLens"""
    own_spark = spark is None
    if own_spark:
        spark = get_or_create_spark_session("Ingest_MovieLens")

    log.info("=" * 60)
    log.info("🎬 Starting MovieLens 25M Ingestion")
    log.info("=" * 60)

    try:
        ingest_ratings(spark)
        ingest_movies(spark)
        ingest_tags(spark)
        ingest_genome_scores(spark)
        ingest_genome_tags(spark)
        log.info("🎉 MovieLens ingestion completed!")
    finally:
        if own_spark:
            stop_spark_session(spark)


if __name__ == "__main__":
    run_all()
