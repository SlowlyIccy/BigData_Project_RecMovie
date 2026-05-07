"""
Clean Ratings — Silver Layer
รวม ratings จาก MovieLens + Netflix แล้ว clean:
- ลบ duplicates
- ลบ nulls
- Normalize rating scale (1-5)
- Convert timestamp → readable datetime
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, FloatType, TimestampType
from src.utils.spark_session import get_or_create_spark_session, stop_spark_session
from src.utils.logger import get_logger
from src.utils.quality_checks import run_silver_checks
from config.paths import RAW_MOVIELENS, RAW_NETFLIX, SILVER_RATINGS

log = get_logger("clean_ratings")


def clean_movielens_ratings(spark: SparkSession):
    """Clean MovieLens ratings"""
    log.info("🧹 Cleaning MovieLens ratings...")

    df = spark.read.parquet(str(RAW_MOVIELENS / "ratings_parquet"))

    # Convert unix timestamp → datetime
    df = df.withColumn(
        "rating_date",
        F.from_unixtime(F.col("timestamp")).cast(TimestampType())
    )

    # Normalize rating: MovieLens ใช้ 0.5-5.0 → clamp เป็น 1.0-5.0
    df = df.withColumn(
        "rating",
        F.when(F.col("rating") < 1.0, 1.0).otherwise(F.col("rating"))
    )

    # เพิ่ม source column
    df = df.withColumn("source", F.lit("movielens"))

    # เลือก columns ที่ต้องการ
    df = df.select("userId", "movieId", "rating", "rating_date", "source")

    log.info(f"  ✅ MovieLens ratings cleaned: {df.count():,} rows")
    return df


def clean_netflix_ratings(spark: SparkSession):
    """Clean Netflix ratings"""
    log.info("🧹 Cleaning Netflix ratings...")

    netflix_path = str(RAW_NETFLIX / "ratings_parquet")
    if not os.path.exists(netflix_path):
        log.warning("  ⚠️ Netflix data not found, skipping...")
        return None

    df = spark.read.parquet(netflix_path)

    # Parse date string → datetime
    df = df.withColumn(
        "rating_date",
        F.to_timestamp(F.col("date"), "yyyy-MM-dd")
    )

    # Netflix ratings อยู่ใน 1-5 อยู่แล้ว

    # เพิ่ม offset ให้ movieId ไม่ชนกับ MovieLens
    # MovieLens movieId max ~209,000 → offset Netflix ด้วย 500,000
    NETFLIX_MOVIE_OFFSET = 500000
    NETFLIX_USER_OFFSET = 500000

    df = df.withColumn("movieId", F.col("movieId") + NETFLIX_MOVIE_OFFSET)
    df = df.withColumn("userId", F.col("userId") + NETFLIX_USER_OFFSET)
    df = df.withColumn("source", F.lit("netflix"))

    df = df.select("userId", "movieId", "rating", "rating_date", "source")

    log.info(f"  ✅ Netflix ratings cleaned: {df.count():,} rows")
    return df


def run_all(spark: SparkSession = None) -> None:
    """รวมและ clean ratings ทั้งหมด → Silver"""
    own_spark = spark is None
    if own_spark:
        spark = get_or_create_spark_session("Clean_Ratings")

    log.info("=" * 60)
    log.info("🧹 Starting Ratings Cleaning → Silver Layer")
    log.info("=" * 60)

    try:
        # Clean MovieLens
        ml_df = clean_movielens_ratings(spark)

        # Clean Netflix
        nf_df = clean_netflix_ratings(spark)

        # รวมทั้ง 2 sources
        if nf_df is not None:
            combined = ml_df.unionAll(nf_df)
        else:
            combined = ml_df

        # ลบ duplicates (same user + movie + source)
        combined = combined.dropDuplicates(["userId", "movieId", "source"])

        # ลบ nulls
        combined = combined.dropna(subset=["userId", "movieId", "rating"])

        # Quality checks
        run_silver_checks(
            combined, "silver_ratings",
            key_columns=["userId", "movieId", "source"],
            required_columns=["userId", "movieId", "rating", "rating_date", "source"]
        )

        # Write to Silver
        output_path = str(SILVER_RATINGS)
        combined.write.mode("overwrite").parquet(output_path)
        log.info(f"✅ Silver ratings saved → {output_path} ({combined.count():,} rows)")

    finally:
        if own_spark:
            stop_spark_session(spark)


if __name__ == "__main__":
    run_all()
