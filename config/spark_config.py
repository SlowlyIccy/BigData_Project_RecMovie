"""
Spark Configuration สำหรับ Movie Recommendation Pipeline
ปรับ config ตาม resource ของเครื่อง local
"""

SPARK_CONFIG = {
    "app_name": "MovieRecommendation",
    "master": "local[*]",  # ใช้ทุก CPU core

    # Memory settings (ปรับตาม RAM ของเครื่อง)
    "driver_memory": "4g",
    "executor_memory": "4g",

    # Shuffle partitions (ลดจาก default 200 เพราะรัน local)
    "shuffle_partitions": 8,

    # Parquet settings
    "parquet_compression": "snappy",

    # ALS Model settings
    "als_max_iter": 10,
    "als_reg_param": 0.1,
    "als_rank": 50,
    "als_cold_start_strategy": "drop",

    # Logging
    "log_level": "WARN",
}
