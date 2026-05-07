"""
Train ALS Model — Gold Layer
ใช้ PySpark MLlib ALS (Alternating Least Squares)
สำหรับ Collaborative Filtering Recommendation
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator
from src.utils.spark_session import get_or_create_spark_session, stop_spark_session
from src.utils.logger import get_logger
from config.spark_config import SPARK_CONFIG
from config.paths import SILVER_RATINGS, GOLD_RECOMMENDATIONS, ALS_MODEL_PATH

log = get_logger("train_als_model")


def train_als(spark: SparkSession):
    """Train ALS model และ generate recommendations"""
    log.info("🤖 Training ALS Recommendation Model...")

    ratings = spark.read.parquet(str(SILVER_RATINGS))

    # เลือกเฉพาะ columns ที่ ALS ต้องการ
    als_data = ratings.select(
        F.col("userId").cast("int"),
        F.col("movieId").cast("int"),
        F.col("rating").cast("float")
    ).dropna()

    # Split train/test (80/20)
    train, test = als_data.randomSplit([0.8, 0.2], seed=42)
    log.info(f"  Train: {train.count():,} rows | Test: {test.count():,} rows")

    # สร้าง ALS Model
    als = ALS(
        maxIter=SPARK_CONFIG["als_max_iter"],
        regParam=SPARK_CONFIG["als_reg_param"],
        rank=SPARK_CONFIG["als_rank"],
        userCol="userId",
        itemCol="movieId",
        ratingCol="rating",
        coldStartStrategy=SPARK_CONFIG["als_cold_start_strategy"],
        nonnegative=True,
    )

    log.info("  🔄 Fitting ALS model...")
    model = als.fit(train)

    # Evaluate on test set
    log.info("  📏 Evaluating model...")
    predictions = model.transform(test)
    evaluator = RegressionEvaluator(
        metricName="rmse",
        labelCol="rating",
        predictionCol="prediction"
    )
    rmse = evaluator.evaluate(predictions)
    log.info(f"  📊 RMSE = {rmse:.4f}")

    # Save model
    model_path = str(ALS_MODEL_PATH)
    model.write().overwrite().save(model_path)
    log.info(f"  💾 Model saved → {model_path}")

    return model, rmse


def generate_recommendations(spark: SparkSession, model, top_n: int = 10):
    """Generate top-N recommendations สำหรับทุก user"""
    log.info(f"🎯 Generating top-{top_n} recommendations for all users...")

    # Generate recommendations
    user_recs = model.recommendForAllUsers(top_n)

    # Explode recommendations array → แต่ละ row = 1 recommendation
    recs_exploded = user_recs.select(
        "userId",
        F.posexplode("recommendations").alias("rank", "rec")
    ).select(
        "userId",
        (F.col("rank") + 1).alias("rank"),
        F.col("rec.movieId").alias("movieId"),
        F.round(F.col("rec.rating"), 2).alias("predicted_rating"),
    )

    output_path = str(GOLD_RECOMMENDATIONS)
    recs_exploded.write.mode("overwrite").parquet(output_path)
    log.info(f"  ✅ Recommendations saved → {output_path} ({recs_exploded.count():,} rows)")

    return recs_exploded


def run_all(spark: SparkSession = None) -> None:
    """Train ALS + Generate Recommendations → Gold"""
    own_spark = spark is None
    if own_spark:
        spark = get_or_create_spark_session("Train_ALS")

    log.info("=" * 60)
    log.info("🤖 Starting ALS Training → Gold Layer")
    log.info("=" * 60)

    try:
        model, rmse = train_als(spark)
        generate_recommendations(spark, model, top_n=10)
        log.info(f"🎉 ALS training completed! RMSE = {rmse:.4f}")
    finally:
        if own_spark:
            stop_spark_session(spark)


if __name__ == "__main__":
    run_all()
