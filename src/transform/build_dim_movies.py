"""
Build Dim Movies — Gold Layer
สร้าง dimension table ของหนัง พร้อม aggregated stats
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from src.utils.spark_session import get_or_create_spark_session, stop_spark_session
from src.utils.logger import get_logger
from src.utils.quality_checks import run_gold_checks
from config.paths import SILVER_MOVIES, SILVER_RATINGS, GOLD_DIM_MOVIES

log = get_logger("build_dim_movies")


def build_dim_movies(spark: SparkSession):
    """สร้าง dim_movies: movies + rating stats"""
    log.info("🔨 Building dim_movies...")

    movies = spark.read.parquet(str(SILVER_MOVIES))
    ratings = spark.read.parquet(str(SILVER_RATINGS))

    # Aggregate rating stats per movie
    movie_stats = ratings.groupBy("movieId").agg(
        F.count("*").alias("rating_count"),
        F.round(F.avg("rating"), 2).alias("avg_rating"),
        F.round(F.stddev("rating"), 2).alias("rating_stddev"),
        F.min("rating_date").alias("first_rated"),
        F.max("rating_date").alias("last_rated"),
        F.countDistinct("userId").alias("unique_raters"),
    )

    # Join movies กับ stats
    dim = movies.join(movie_stats, on="movieId", how="left")

    # คำนวณ weighted score (IMDb formula: WR = (v/(v+m)) * R + (m/(v+m)) * C)
    # v = rating_count, R = avg_rating, C = mean avg, m = minimum votes
    total_avg = dim.select(F.avg("avg_rating")).collect()[0][0] or 3.0
    min_votes = 50

    dim = dim.withColumn(
        "weighted_score",
        F.round(
            (F.col("rating_count") / (F.col("rating_count") + min_votes)) * F.col("avg_rating")
            + (F.lit(min_votes) / (F.col("rating_count") + min_votes)) * F.lit(total_avg),
            2
        )
    )

    # Rank หนัง
    window = Window.orderBy(F.desc("weighted_score"))
    dim = dim.withColumn("overall_rank", F.row_number().over(window))

    # Fill nulls
    dim = dim.fillna({"rating_count": 0, "avg_rating": 0.0, "weighted_score": 0.0})

    log.info(f"  ✅ dim_movies built: {dim.count():,} rows")
    return dim


def run_all(spark: SparkSession = None) -> None:
    """Build dim_movies → Gold"""
    own_spark = spark is None
    if own_spark:
        spark = get_or_create_spark_session("Build_Dim_Movies")

    log.info("=" * 60)
    log.info("🔨 Building Dim Movies → Gold Layer")
    log.info("=" * 60)

    try:
        dim = build_dim_movies(spark)

        run_gold_checks(
            dim, "gold_dim_movies",
            required_columns=["movieId", "title", "avg_rating", "rating_count", "weighted_score"]
        )

        output_path = str(GOLD_DIM_MOVIES)
        dim.write.mode("overwrite").parquet(output_path)
        log.info(f"✅ Gold dim_movies saved → {output_path}")

    finally:
        if own_spark:
            stop_spark_session(spark)


if __name__ == "__main__":
    run_all()
