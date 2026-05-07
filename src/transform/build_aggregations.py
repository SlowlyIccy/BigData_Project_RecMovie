"""
Build Aggregations — Gold Layer
สร้าง aggregate tables สำหรับ dashboard:
- agg_movie_stats: top movies per genre
- agg_genre_trends: genre trends over time
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from src.utils.spark_session import get_or_create_spark_session, stop_spark_session
from src.utils.logger import get_logger
from config.paths import (
    GOLD_FACT_RATINGS, GOLD_DIM_MOVIES,
    GOLD_AGG_MOVIE_STATS, GOLD_AGG_GENRE_TRENDS
)

log = get_logger("build_aggregations")


def build_movie_stats(spark: SparkSession):
    """สร้าง aggregate: movie stats by genre"""
    log.info("📊 Building movie stats aggregation...")

    dim_movies = spark.read.parquet(str(GOLD_DIM_MOVIES))

    # Explode genres array → 1 row per genre per movie
    exploded = dim_movies.select(
        "movieId", "title", "year", "avg_rating", "rating_count",
        "weighted_score", "overall_rank",
        F.explode("genres").alias("genre")
    )

    # Rank within each genre
    genre_window = Window.partitionBy("genre").orderBy(F.desc("weighted_score"))
    exploded = exploded.withColumn("genre_rank", F.row_number().over(genre_window))

    # Genre summary stats
    genre_summary = exploded.groupBy("genre").agg(
        F.count("*").alias("movie_count"),
        F.round(F.avg("avg_rating"), 2).alias("genre_avg_rating"),
        F.sum("rating_count").alias("total_ratings"),
    )

    # Save exploded movie stats
    output_path = str(GOLD_AGG_MOVIE_STATS)
    exploded.write.mode("overwrite").partitionBy("genre").parquet(output_path)
    log.info(f"  ✅ Movie stats saved → {output_path}")

    return genre_summary


def build_genre_trends(spark: SparkSession):
    """สร้าง aggregate: genre trends ตามเวลา (monthly)"""
    log.info("📊 Building genre trends...")

    fact = spark.read.parquet(str(GOLD_FACT_RATINGS))

    # Filter only rows ที่มี genres
    fact = fact.filter(F.col("genres_string").isNotNull())

    # Explode genres
    fact_exploded = fact.withColumn("genre", F.explode(F.split("genres_string", "\\|")))

    # Aggregate by year-month-genre
    trends = fact_exploded.groupBy(
        "rating_year", "rating_month", "genre"
    ).agg(
        F.count("*").alias("rating_count"),
        F.round(F.avg("rating"), 2).alias("avg_rating"),
        F.countDistinct("userId").alias("unique_users"),
        F.countDistinct("movieId").alias("unique_movies"),
    )

    # เรียงตามเวลา
    trends = trends.orderBy("rating_year", "rating_month", "genre")

    output_path = str(GOLD_AGG_GENRE_TRENDS)
    trends.write.mode("overwrite").parquet(output_path)
    log.info(f"  ✅ Genre trends saved → {output_path} ({trends.count():,} rows)")

    return trends


def run_all(spark: SparkSession = None) -> None:
    """Build all aggregations → Gold"""
    own_spark = spark is None
    if own_spark:
        spark = get_or_create_spark_session("Build_Aggregations")

    log.info("=" * 60)
    log.info("📊 Building Aggregations → Gold Layer")
    log.info("=" * 60)

    try:
        build_movie_stats(spark)
        build_genre_trends(spark)
        log.info("🎉 All aggregations completed!")
    finally:
        if own_spark:
            stop_spark_session(spark)


if __name__ == "__main__":
    run_all()
