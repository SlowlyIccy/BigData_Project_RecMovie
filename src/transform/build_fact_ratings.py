"""
Build Fact Ratings — Gold Layer
Join ratings + movies → fact table สำหรับ analytics
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from src.utils.spark_session import get_or_create_spark_session, stop_spark_session
from src.utils.logger import get_logger
from src.utils.quality_checks import run_gold_checks
from config.paths import SILVER_RATINGS, SILVER_MOVIES, GOLD_FACT_RATINGS

log = get_logger("build_fact_ratings")


def build_fact_ratings(spark: SparkSession):
    """สร้าง fact_ratings: join ratings + movies"""
    log.info("🔨 Building fact_ratings...")

    ratings = spark.read.parquet(str(SILVER_RATINGS))
    movies = spark.read.parquet(str(SILVER_MOVIES))

    # Join ratings กับ movies
    fact = ratings.join(
        movies.select("movieId", "title", "year", "genres_string"),
        on="movieId",
        how="left"
    )

    # เพิ่ม time dimensions สำหรับ analytics
    fact = fact.withColumn("rating_year", F.year("rating_date"))
    fact = fact.withColumn("rating_month", F.month("rating_date"))
    fact = fact.withColumn("rating_dayofweek", F.dayofweek("rating_date"))
    fact = fact.withColumn("rating_hour", F.hour("rating_date"))

    # เพิ่ม rating category
    fact = fact.withColumn(
        "rating_category",
        F.when(F.col("rating") >= 4.0, "positive")
         .when(F.col("rating") >= 3.0, "neutral")
         .otherwise("negative")
    )

    log.info(f"  ✅ fact_ratings built: {fact.count():,} rows")
    return fact


def run_all(spark: SparkSession = None) -> None:
    """Build fact_ratings → Gold"""
    own_spark = spark is None
    if own_spark:
        spark = get_or_create_spark_session("Build_Fact_Ratings")

    log.info("=" * 60)
    log.info("🔨 Building Fact Ratings → Gold Layer")
    log.info("=" * 60)

    try:
        fact = build_fact_ratings(spark)

        run_gold_checks(
            fact, "gold_fact_ratings",
            required_columns=["userId", "movieId", "rating", "rating_date", "source"]
        )

        output_path = str(GOLD_FACT_RATINGS)
        fact.write.mode("overwrite").partitionBy("source").parquet(output_path)
        log.info(f"✅ Gold fact_ratings saved → {output_path}")

    finally:
        if own_spark:
            stop_spark_session(spark)


if __name__ == "__main__":
    run_all()
