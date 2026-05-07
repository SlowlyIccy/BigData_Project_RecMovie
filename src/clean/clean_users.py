"""
Clean Users — Silver Layer
สร้าง user dimension จาก ratings data:
- userId, total_ratings, avg_rating, first_rating_date, last_rating_date, active_days
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from src.utils.spark_session import get_or_create_spark_session, stop_spark_session
from src.utils.logger import get_logger
from src.utils.quality_checks import run_silver_checks
from config.paths import SILVER_RATINGS, SILVER_USERS

log = get_logger("clean_users")


def build_user_dimension(spark: SparkSession):
    """สร้าง user dimension จาก cleaned ratings"""
    log.info("🧹 Building user dimension...")

    ratings = spark.read.parquet(str(SILVER_RATINGS))

    users = ratings.groupBy("userId").agg(
        F.count("*").alias("total_ratings"),
        F.round(F.avg("rating"), 2).alias("avg_rating"),
        F.min("rating").alias("min_rating"),
        F.max("rating").alias("max_rating"),
        F.stddev("rating").alias("rating_stddev"),
        F.min("rating_date").alias("first_rating_date"),
        F.max("rating_date").alias("last_rating_date"),
        F.countDistinct("movieId").alias("unique_movies_rated"),
        F.first("source").alias("primary_source"),
    )

    # คำนวณ active days
    users = users.withColumn(
        "active_days",
        F.datediff(F.col("last_rating_date"), F.col("first_rating_date"))
    )

    # จัดกลุ่ม user ตาม activity level
    users = users.withColumn(
        "user_segment",
        F.when(F.col("total_ratings") >= 500, "power_user")
         .when(F.col("total_ratings") >= 100, "active_user")
         .when(F.col("total_ratings") >= 20, "regular_user")
         .otherwise("casual_user")
    )

    log.info(f"  ✅ User dimension built: {users.count():,} users")
    return users


def run_all(spark: SparkSession = None) -> None:
    """สร้าง user dimension → Silver"""
    own_spark = spark is None
    if own_spark:
        spark = get_or_create_spark_session("Clean_Users")

    log.info("=" * 60)
    log.info("🧹 Starting User Dimension → Silver Layer")
    log.info("=" * 60)

    try:
        users = build_user_dimension(spark)

        run_silver_checks(
            users, "silver_users",
            key_columns=["userId"],
            required_columns=["userId", "total_ratings", "avg_rating", "user_segment"]
        )

        output_path = str(SILVER_USERS)
        users.write.mode("overwrite").parquet(output_path)
        log.info(f"✅ Silver users saved → {output_path} ({users.count():,} rows)")

    finally:
        if own_spark:
            stop_spark_session(spark)


if __name__ == "__main__":
    run_all()
