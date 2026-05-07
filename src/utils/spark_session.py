"""
Spark Session Factory
สร้างและจัดการ SparkSession สำหรับใช้ทั่วทั้ง pipeline
"""
from pyspark.sql import SparkSession
import sys
import os

# เพิ่ม project root เข้า path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
from config.spark_config import SPARK_CONFIG


def get_or_create_spark_session(app_name: str = None) -> SparkSession:
    """
    สร้าง SparkSession หรือดึงตัวที่มีอยู่แล้ว

    Args:
        app_name: ชื่อ application (ถ้าไม่ระบุจะใช้จาก config)

    Returns:
        SparkSession instance
    """
    name = app_name or SPARK_CONFIG["app_name"]

    spark = (
        SparkSession.builder
        .appName(name)
        .master(SPARK_CONFIG["master"])
        .config("spark.driver.memory", SPARK_CONFIG["driver_memory"])
        .config("spark.executor.memory", SPARK_CONFIG["executor_memory"])
        .config("spark.sql.shuffle.partitions", SPARK_CONFIG["shuffle_partitions"])
        .config("spark.sql.parquet.compression.codec", SPARK_CONFIG["parquet_compression"])
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel(SPARK_CONFIG["log_level"])
    return spark


def stop_spark_session(spark: SparkSession):
    """หยุด SparkSession อย่างสะอาด"""
    if spark:
        spark.stop()
