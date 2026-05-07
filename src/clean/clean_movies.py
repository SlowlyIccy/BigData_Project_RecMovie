"""
Clean Movies — Silver Layer
รวม movie metadata จาก MovieLens + TMDB แล้ว clean:
- Parse genres เป็น array
- แยกปี ออกจากชื่อหนัง
- Enrich ด้วย TMDB metadata (budget, revenue, popularity)
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from src.utils.spark_session import get_or_create_spark_session, stop_spark_session
from src.utils.logger import get_logger
from src.utils.quality_checks import run_silver_checks
from config.paths import RAW_MOVIELENS, RAW_TMDB, SILVER_MOVIES

log = get_logger("clean_movies")


def clean_movielens_movies(spark: SparkSession):
    """Clean MovieLens movies"""
    log.info("🧹 Cleaning MovieLens movies...")

    df = spark.read.parquet(str(RAW_MOVIELENS / "movies_parquet"))

    # แยกปีจาก title: "Toy Story (1995)" → title="Toy Story", year=1995
    df = df.withColumn(
        "year",
        F.regexp_extract(F.col("title"), r"\((\d{4})\)\s*$", 1).cast("int")
    )
    df = df.withColumn(
        "clean_title",
        F.trim(F.regexp_replace(F.col("title"), r"\s*\(\d{4}\)\s*$", ""))
    )

    # Parse genres: "Action|Comedy|Drama" → ["Action", "Comedy", "Drama"]
    df = df.withColumn(
        "genres_array",
        F.split(F.col("genres"), "\\|")
    )

    # ลบหนังที่ไม่มี genre
    df = df.filter(F.col("genres") != "(no genres listed)")

    df = df.select(
        F.col("movieId"),
        F.col("clean_title").alias("title"),
        F.col("year"),
        F.col("genres_array").alias("genres"),
        F.col("genres").alias("genres_string"),
    )

    log.info(f"  ✅ MovieLens movies cleaned: {df.count():,} rows")
    return df


def enrich_with_tmdb(spark: SparkSession, movies_df):
    """Enrich MovieLens movies ด้วย TMDB metadata"""
    log.info("🔗 Enriching with TMDB metadata...")

    tmdb_path = str(RAW_TMDB / "movies_parquet")
    if not os.path.exists(tmdb_path):
        log.warning("  ⚠️ TMDB data not found, skipping enrichment...")
        # เพิ่ม empty columns
        return movies_df.withColumn("budget", F.lit(None).cast("long")) \
                        .withColumn("revenue", F.lit(None).cast("long")) \
                        .withColumn("popularity", F.lit(None).cast("double")) \
                        .withColumn("vote_average", F.lit(None).cast("double")) \
                        .withColumn("vote_count", F.lit(None).cast("int")) \
                        .withColumn("overview", F.lit(None).cast("string")) \
                        .withColumn("original_language", F.lit(None).cast("string"))

    tmdb = spark.read.parquet(tmdb_path)

    # เลือกเฉพาะ columns ที่ต้องการจาก TMDB
    tmdb = tmdb.select(
        F.col("title").alias("tmdb_title"),
        "budget", "revenue", "popularity",
        "vote_average", "vote_count", "overview",
        "original_language", "release_date"
    )

    # Join ด้วย title (fuzzy match - ใช้ lower case)
    movies_df = movies_df.withColumn("title_lower", F.lower(F.col("title")))
    tmdb = tmdb.withColumn("tmdb_title_lower", F.lower(F.col("tmdb_title")))

    enriched = movies_df.join(
        tmdb,
        movies_df["title_lower"] == tmdb["tmdb_title_lower"],
        "left"
    ).drop("title_lower", "tmdb_title_lower", "tmdb_title", "release_date")

    # ลบ duplicates จาก join (TMDB อาจมีหลาย entries สำหรับชื่อเดียวกัน)
    enriched = enriched.dropDuplicates(["movieId"])

    log.info(f"  ✅ Enriched movies: {enriched.count():,} rows")
    return enriched


def run_all(spark: SparkSession = None) -> None:
    """Clean movies → Silver"""
    own_spark = spark is None
    if own_spark:
        spark = get_or_create_spark_session("Clean_Movies")

    log.info("=" * 60)
    log.info("🧹 Starting Movies Cleaning → Silver Layer")
    log.info("=" * 60)

    try:
        movies = clean_movielens_movies(spark)
        movies = enrich_with_tmdb(spark, movies)

        # Quality checks
        run_silver_checks(
            movies, "silver_movies",
            key_columns=["movieId"],
            required_columns=["movieId", "title", "year", "genres"]
        )

        output_path = str(SILVER_MOVIES)
        movies.write.mode("overwrite").parquet(output_path)
        log.info(f"✅ Silver movies saved → {output_path} ({movies.count():,} rows)")

    finally:
        if own_spark:
            stop_spark_session(spark)


if __name__ == "__main__":
    run_all()
