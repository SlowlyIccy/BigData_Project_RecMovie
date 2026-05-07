"""
Ingest Netflix Prize Dataset → Bronze Layer
Parse custom TXT format: movieId อยู่บรรทัดที่มี ":" ตามด้วย userId,rating,date
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, FloatType,
    StringType
)
from pyspark.sql.window import Window
from src.utils.spark_session import get_or_create_spark_session, stop_spark_session
from src.utils.logger import get_logger
from src.utils.quality_checks import run_bronze_checks
from config.paths import RAW_NETFLIX

log = get_logger("ingest_netflix")


def parse_netflix_data(spark: SparkSession, file_path: str):
    """
    Parse Netflix Prize TXT format:
        movieId:
        userId,rating,date
        userId,rating,date
        ...
        movieId:
        ...

    Returns: DataFrame[userId, movieId, rating, date]
    """
    log.info(f"📥 Parsing Netflix file: {file_path}")

    # อ่านทุกบรรทัดเป็น text
    raw = spark.read.text(file_path)

    # เพิ่ม row index เพื่อรักษาลำดับ
    raw = raw.withColumn("row_id", F.monotonically_increasing_id())

    # แยก movieId (บรรทัดที่ลงท้ายด้วย ":")
    raw = raw.withColumn(
        "is_movie_line",
        F.col("value").endswith(":")
    )

    # ดึง movieId จากบรรทัดที่มี ":"
    raw = raw.withColumn(
        "movie_id_raw",
        F.when(
            F.col("is_movie_line"),
            F.regexp_replace(F.col("value"), ":", "")
        ).otherwise(None)
    )

    # Forward fill movieId ลงมาทุกบรรทัด
    window = Window.orderBy("row_id").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    raw = raw.withColumn(
        "movieId",
        F.last("movie_id_raw", ignorenulls=True).over(window).cast(IntegerType())
    )

    # เอาเฉพาะบรรทัดที่เป็น rating (ไม่ใช่ movie line)
    ratings = raw.filter(~F.col("is_movie_line"))

    # Parse userId, rating, date จาก "userId,rating,date"
    ratings = ratings.withColumn("parts", F.split(F.col("value"), ","))
    ratings = ratings.select(
        F.col("parts").getItem(0).cast(IntegerType()).alias("userId"),
        F.col("movieId"),
        F.col("parts").getItem(1).cast(FloatType()).alias("rating"),
        F.col("parts").getItem(2).alias("date"),
    )

    return ratings


def ingest_netflix(spark: SparkSession) -> None:
    """อ่าน Netflix Prize data ทั้งหมด → Parquet"""
    log.info("📥 Ingesting Netflix Prize dataset...")

    # Netflix Prize มี 4 ไฟล์: combined_data_1.txt → combined_data_4.txt
    all_dfs = []
    for i in range(1, 5):
        file_path = str(RAW_NETFLIX / f"combined_data_{i}.txt")
        if os.path.exists(file_path):
            df = parse_netflix_data(spark, file_path)
            all_dfs.append(df)
            log.info(f"  ✅ combined_data_{i}.txt parsed ({df.count():,} ratings)")
        else:
            log.warning(f"  ⚠️ {file_path} not found, skipping...")

    if not all_dfs:
        log.error("❌ No Netflix data files found!")
        return

    # รวมทุกไฟล์
    combined = all_dfs[0]
    for df in all_dfs[1:]:
        combined = combined.unionAll(df)

    run_bronze_checks(combined, "netflix_ratings")

    output_path = str(RAW_NETFLIX / "ratings_parquet")
    combined.write.mode("overwrite").parquet(output_path)
    log.info(f"✅ Netflix ratings saved → {output_path} ({combined.count():,} rows)")


def run_all(spark: SparkSession = None) -> None:
    """รัน ingest Netflix"""
    own_spark = spark is None
    if own_spark:
        spark = get_or_create_spark_session("Ingest_Netflix")

    log.info("=" * 60)
    log.info("🎬 Starting Netflix Prize Ingestion")
    log.info("=" * 60)

    try:
        ingest_netflix(spark)
        log.info("🎉 Netflix ingestion completed!")
    finally:
        if own_spark:
            stop_spark_session(spark)


if __name__ == "__main__":
    run_all()
