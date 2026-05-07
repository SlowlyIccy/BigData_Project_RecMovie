"""
============================================================
🎬 AIRFLOW DAG — Movie Recommendation Pipeline
============================================================
ควบคุม pipeline ทั้งหมดแบบอัตโนมัติ:

  ingest_movielens ─┐
  ingest_tmdb ──────┼→ clean_ratings ──→ build_fact ─┐
  ingest_netflix ───┘   clean_movies ──→ build_dim ──┼→ build_agg → train_als → export → done
                        clean_users ───────────────┘

Schedule: ทุกวันจันทร์ 02:00 UTC
Retry: 2 ครั้ง, ห่างกัน 5 นาที
============================================================
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator  # Airflow 2.x ใช้ EmptyOperator แทน DummyOperator


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 1: DEFAULT ARGUMENTS                           ║
# ║  ตั้งค่าเริ่มต้นที่ทุก task จะใช้ร่วมกัน                  ║
# ╚══════════════════════════════════════════════════════════╝

default_args = {
    "owner": "data_engineering",          # เจ้าของ DAG (แสดงใน Airflow UI)
    "depends_on_past": False,             # False = ไม่ต้องรอ run ก่อนหน้าสำเร็จ
    "email_on_failure": True,             # ส่ง email เมื่อ task ล้มเหลว
    "email_on_retry": False,              # ไม่ส่ง email เมื่อ retry
    "retries": 2,                         # ลองใหม่ 2 ครั้งถ้า fail
    "retry_delay": timedelta(minutes=5),  # รอ 5 นาทีก่อน retry
    "start_date": datetime(2024, 1, 1),   # วันเริ่มต้น DAG
    "execution_timeout": timedelta(hours=2),  # timeout ต่อ task = 2 ชม.
}


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 2: TASK FUNCTIONS                              ║
# ║  แต่ละฟังก์ชัน = 1 ขั้นตอนใน pipeline                    ║
# ║  ใช้ import ภายในฟังก์ชันเพื่อไม่ให้ Airflow โหลดช้า       ║
# ╚══════════════════════════════════════════════════════════╝

# ──────────────────────────────────────────
# 📦 INGEST TASKS (Bronze Layer)
# อ่านข้อมูลดิบจากไฟล์ → แปลงเป็น Parquet
# ──────────────────────────────────────────

def task_ingest_movielens(**context):
    """
    📦 Ingest MovieLens 25M
    - อ่าน ratings.csv (25M rows), movies.csv (62K), tags.csv
    - แปลงเป็น Parquet ใน data/bronze/
    - ใช้เวลาประมาณ 2-5 นาที
    """
    from src.ingestion import (
        create_spark_session,
        ingest_movielens_ratings,
        ingest_movielens_movies,
        ingest_movielens_tags,
        save_to_bronze,
    )

    spark = create_spark_session("Airflow_Ingest_MovieLens")
    try:
        ratings = ingest_movielens_ratings(spark)
        save_to_bronze(ratings, "movielens_ratings")

        movies = ingest_movielens_movies(spark)
        save_to_bronze(movies, "movielens_movies")

        tags = ingest_movielens_tags(spark)
        save_to_bronze(tags, "movielens_tags")

        # ส่งจำนวน rows ไปยัง XCom (ให้ task อื่นเรียกดูได้)
        context["ti"].xcom_push(key="ml_ratings_count", value=ratings.count())
    finally:
        spark.stop()


def task_ingest_tmdb(**context):
    """
    📦 Ingest TMDB Movies
    - อ่าน metadata หนัง (budget, revenue, cast, crew)
    - ใช้เวลาประมาณ 1-2 นาที
    """
    from src.ingestion import (
        create_spark_session,
        ingest_tmdb_movies,
        save_to_bronze,
    )

    spark = create_spark_session("Airflow_Ingest_TMDB")
    try:
        tmdb = ingest_tmdb_movies(spark)
        if tmdb is not None:
            save_to_bronze(tmdb, "tmdb_movies")
            context["ti"].xcom_push(key="tmdb_count", value=tmdb.count())
    finally:
        spark.stop()


def task_ingest_netflix(**context):
    """
    📦 Ingest Netflix Prize
    - Parse custom TXT format (100M ratings)
    - ใช้เวลาประมาณ 10-20 นาที (ไฟล์ใหญ่)
    """
    from src.ingestion import (
        create_spark_session,
        ingest_netflix,
        save_to_bronze,
    )

    spark = create_spark_session("Airflow_Ingest_Netflix")
    try:
        netflix = ingest_netflix(spark)
        if netflix is not None:
            save_to_bronze(netflix, "netflix_ratings")
            context["ti"].xcom_push(key="nf_count", value=netflix.count())
    finally:
        spark.stop()


# ──────────────────────────────────────────
# 🧹 CLEAN TASKS (Silver Layer)
# ลบ null, deduplicate, normalize, parse
# ──────────────────────────────────────────

def task_clean_ratings(**context):
    """
    🧹 Clean Ratings
    - รวม MovieLens + Netflix ratings
    - ลบ nulls, duplicates
    - Normalize rating scale → 1.0-5.0
    - เพิ่ม ID offset ให้ Netflix ไม่ชนกับ MovieLens
    """
    from src.cleaning import create_spark_session, clean_ratings, save_to_silver

    spark = create_spark_session("Airflow_Clean_Ratings")
    try:
        df = clean_ratings(spark)
        save_to_silver(df, "ratings")
        context["ti"].xcom_push(key="clean_ratings_count", value=df.count())
    finally:
        spark.stop()


def task_clean_movies(**context):
    """
    🧹 Clean Movies
    - แยกปีจากชื่อหนัง: "Toy Story (1995)" → title="Toy Story", year=1995
    - Parse genres: "Action|Comedy" → array
    - Enrich ด้วย TMDB metadata (budget, revenue)
    """
    from src.cleaning import create_spark_session, clean_movies, save_to_silver

    spark = create_spark_session("Airflow_Clean_Movies")
    try:
        df = clean_movies(spark)
        save_to_silver(df, "movies")
        context["ti"].xcom_push(key="clean_movies_count", value=df.count())
    finally:
        spark.stop()


def task_clean_users(**context):
    """
    🧹 Build User Dimension
    - สร้างข้อมูลสรุปของ user (total_ratings, avg_rating)
    - จัดกลุ่ม: power / active / regular / casual
    - ต้องรอ clean_ratings เสร็จก่อน (ใช้ข้อมูล Silver ratings)
    """
    from src.cleaning import create_spark_session, build_user_dimension, save_to_silver
    from pyspark.sql import SparkSession

    spark = create_spark_session("Airflow_Clean_Users")
    try:
        from config.paths import DATA_DIR
        ratings = spark.read.parquet(str(DATA_DIR / "silver" / "ratings"))
        users = build_user_dimension(spark, ratings)
        save_to_silver(users, "users")
        context["ti"].xcom_push(key="users_count", value=users.count())
    finally:
        spark.stop()


# ──────────────────────────────────────────
# 🔨 TRANSFORM TASKS (Gold Layer)
# สร้าง Fact/Dim tables + Aggregations
# ──────────────────────────────────────────

def task_build_fact_ratings(**context):
    """
    🔨 Build Fact Table
    - JOIN ratings + movies → fact_ratings
    - เพิ่ม time dimensions (year, month, dayofweek)
    - เพิ่ม rating_category (positive/neutral/negative)
    - บันทึกเป็น Parquet (partitioned by source)
    """
    from src.transformation import create_spark_session, build_fact_ratings, save_to_gold

    spark = create_spark_session("Airflow_Build_Fact")
    try:
        df = build_fact_ratings(spark)
        save_to_gold(df, "fact_ratings", partition_by="source")
        context["ti"].xcom_push(key="fact_count", value=df.count())
    finally:
        spark.stop()


def task_build_dim_movies(**context):
    """
    🔨 Build Dimension Table
    - Movies + aggregated rating stats
    - คำนวณ IMDb-style Weighted Score
    - จัดอันดับ overall_rank
    """
    from src.transformation import create_spark_session, build_dim_movies, save_to_gold

    spark = create_spark_session("Airflow_Build_Dim")
    try:
        df = build_dim_movies(spark)
        save_to_gold(df, "dim_movies")
        context["ti"].xcom_push(key="dim_count", value=df.count())
    finally:
        spark.stop()


def task_build_aggregations(**context):
    """
    📊 Build Aggregations
    - agg_movie_stats: ranking หนังแยกตาม genre
    - agg_genre_trends: trend ของแต่ละ genre ตามเวลา
    - ต้องรอ fact + dim เสร็จก่อน
    """
    from src.transformation import create_spark_session, build_aggregations
    from config.paths import DATA_DIR

    spark = create_spark_session("Airflow_Build_Agg")
    try:
        fact = spark.read.parquet(str(DATA_DIR / "gold" / "fact_ratings"))
        dim = spark.read.parquet(str(DATA_DIR / "gold" / "dim_movies"))
        build_aggregations(spark, fact, dim)
    finally:
        spark.stop()


# ──────────────────────────────────────────
# 🤖 TRAIN TASK
# Train ALS + generate recommendations
# ──────────────────────────────────────────

def task_train_als(**context):
    """
    🤖 Train ALS Model
    - Collaborative Filtering: "คนที่ชอบหนังเหมือนคุณ ยังชอบอะไรอีก"
    - Split 80/20 train/test
    - Evaluate ด้วย RMSE
    - Generate top-10 recommendations ให้ทุก user
    - บันทึก model + recommendations เป็น Parquet
    """
    from src.transformation import create_spark_session, train_als_model

    spark = create_spark_session("Airflow_Train_ALS")
    try:
        train_als_model(spark)
    finally:
        spark.stop()


# ──────────────────────────────────────────
# 📤 EXPORT TASK
# สรุปผลลัพธ์ + ตรวจคุณภาพ
# ──────────────────────────────────────────

def task_export_results(**context):
    """
    📤 Export & Validate Results
    - ตรวจว่า Gold Layer มีข้อมูลครบ
    - นับจำนวน rows ทุก table
    - Log สรุปผลลัพธ์ทั้งหมด
    """
    import os
    from config.paths import DATA_DIR

    gold_tables = {
        "fact_ratings": DATA_DIR / "gold" / "fact_ratings",
        "dim_movies": DATA_DIR / "gold" / "dim_movies",
        "agg_movie_stats": DATA_DIR / "gold" / "agg_movie_stats",
        "agg_genre_trends": DATA_DIR / "gold" / "agg_genre_trends",
        "recommendations": DATA_DIR / "gold" / "recommendations",
    }

    print("=" * 50)
    print("📤 EXPORT: Validating Gold Layer")
    print("=" * 50)

    all_ok = True
    for name, path in gold_tables.items():
        exists = os.path.exists(str(path))
        icon = "✅" if exists else "❌"
        print(f"   {icon} {name}: {path}")
        if not exists:
            all_ok = False

    if not all_ok:
        raise Exception("❌ Gold Layer ไม่ครบ! กรุณาตรวจสอบ pipeline")

    print("\n🎉 Gold Layer validated successfully!")
    print("📊 Dashboard ready: streamlit run dashboard/app.py")


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 3: DAG DEFINITION                              ║
# ║  กำหนดโครงสร้าง DAG + dependency ระหว่าง tasks           ║
# ╚══════════════════════════════════════════════════════════╝

with DAG(
    # ──── DAG Metadata ────
    dag_id="movie_recommendation_pipeline",
    default_args=default_args,
    description="End-to-end Movie Recommendation: Ingest → Clean → Transform → Train → Export",
    schedule_interval="0 2 * * 1",     # ทุกวันจันทร์ 02:00 UTC (cron expression)
    catchup=False,                      # ไม่รัน backfill วันที่ผ่านมา
    max_active_runs=1,                  # รันได้ทีละ 1 instance เท่านั้น
    tags=["bigdata", "recommendation", "pyspark", "movie"],

    # ──── Documentation (แสดงใน Airflow UI) ────
    doc_md="""
    ## 🎬 Movie Recommendation Pipeline

    ### Architecture: Medallion (Bronze → Silver → Gold)

    | Layer  | ข้อมูล | Format |
    |--------|--------|--------|
    | Bronze | Raw data (CSV/TXT) | Parquet |
    | Silver | Cleaned & normalized | Parquet |
    | Gold   | Fact/Dim/Agg + Recommendations | Parquet |

    ### วิธีรัน Manual:
    1. เปิด Airflow UI: `http://localhost:8080`
    2. Login: `admin / admin`
    3. คลิก DAG → Trigger DAG

    ### Dashboard:
    `streamlit run dashboard/app.py` → `http://localhost:8501`
    """,

) as dag:

    # ════════════════════════════════════════
    # Milestone markers (จุดรวม task)
    # ════════════════════════════════════════
    start        = EmptyOperator(task_id="start")
    ingest_done  = EmptyOperator(task_id="ingest_done",  trigger_rule="none_failed")
    clean_done   = EmptyOperator(task_id="clean_done",   trigger_rule="none_failed")
    transform_done = EmptyOperator(task_id="transform_done")
    end          = EmptyOperator(task_id="end")

    # ════════════════════════════════════════
    # 📦 INGEST TASKS (รัน parallel)
    # ════════════════════════════════════════
    ingest_ml = PythonOperator(
        task_id="ingest_movielens",
        python_callable=task_ingest_movielens,
        doc_md="📦 อ่าน MovieLens 25M (ratings, movies, tags) → Bronze Parquet",
    )

    ingest_tmdb = PythonOperator(
        task_id="ingest_tmdb",
        python_callable=task_ingest_tmdb,
        doc_md="📦 อ่าน TMDB metadata (budget, revenue, cast) → Bronze Parquet",
    )

    ingest_nf = PythonOperator(
        task_id="ingest_netflix",
        python_callable=task_ingest_netflix,
        doc_md="📦 Parse Netflix Prize TXT (100M ratings) → Bronze Parquet",
    )

    # ════════════════════════════════════════
    # 🧹 CLEAN TASKS
    # ════════════════════════════════════════
    clean_rat = PythonOperator(
        task_id="clean_ratings",
        python_callable=task_clean_ratings,
        doc_md="🧹 Merge + normalize ratings (MovieLens + Netflix) → Silver",
    )

    clean_mov = PythonOperator(
        task_id="clean_movies",
        python_callable=task_clean_movies,
        doc_md="🧹 Parse title/year/genres + enrich TMDB → Silver",
    )

    clean_usr = PythonOperator(
        task_id="clean_users",
        python_callable=task_clean_users,
        doc_md="🧹 Build user dimension + segments → Silver",
    )

    # ════════════════════════════════════════
    # 🔨 TRANSFORM TASKS
    # ════════════════════════════════════════
    build_fact = PythonOperator(
        task_id="build_fact_ratings",
        python_callable=task_build_fact_ratings,
        doc_md="🔨 JOIN ratings+movies → fact table + time dims → Gold",
    )

    build_dim = PythonOperator(
        task_id="build_dim_movies",
        python_callable=task_build_dim_movies,
        doc_md="🔨 Movies + rating stats + IMDb weighted score → Gold",
    )

    build_agg = PythonOperator(
        task_id="build_aggregations",
        python_callable=task_build_aggregations,
        doc_md="📊 Genre stats + time trends → Gold",
    )

    # ════════════════════════════════════════
    # 🤖 TRAIN TASK
    # ════════════════════════════════════════
    train = PythonOperator(
        task_id="train_als_model",
        python_callable=task_train_als,
        doc_md="🤖 Train ALS Collaborative Filtering + top-10 recs → Gold",
        execution_timeout=timedelta(hours=3),  # ALS อาจใช้เวลานาน
    )

    # ════════════════════════════════════════
    # 📤 EXPORT TASK
    # ════════════════════════════════════════
    export = PythonOperator(
        task_id="export_results",
        python_callable=task_export_results,
        doc_md="📤 Validate Gold Layer + log summary",
    )

    # ╔══════════════════════════════════════════════════════╗
    # ║  SECTION 4: TASK DEPENDENCIES                       ║
    # ║  กำหนดลำดับการทำงาน (>> = runs after)               ║
    # ║                                                      ║
    # ║  start                                               ║
    # ║    ├── ingest_movielens ──┐                          ║
    # ║    ├── ingest_tmdb ───────┼── ingest_done            ║
    # ║    └── ingest_netflix ────┘       │                  ║
    # ║                                   ▼                  ║
    # ║                          ┌── clean_ratings ──┐       ║
    # ║                          ├── clean_movies    ├ done  ║
    # ║                          └── clean_users ────┘       ║
    # ║                                   │                  ║
    # ║                          ┌── build_fact ──┐          ║
    # ║                          └── build_dim ───┤          ║
    # ║                                           ▼          ║
    # ║                                     build_agg        ║
    # ║                                        │             ║
    # ║                                   transform_done     ║
    # ║                                        │             ║
    # ║                                   train_als          ║
    # ║                                        │             ║
    # ║                                   export_results     ║
    # ║                                        │             ║
    # ║                                       end            ║
    # ╚══════════════════════════════════════════════════════╝

    # Ingest: 3 sources รันพร้อมกัน (parallel)
    start >> [ingest_ml, ingest_tmdb, ingest_nf] >> ingest_done

    # Clean: ratings + movies รันพร้อมกัน, users ต้องรอ ratings
    ingest_done >> [clean_rat, clean_mov]
    clean_rat >> clean_usr
    [clean_rat, clean_mov, clean_usr] >> clean_done

    # Transform: fact + dim พร้อมกัน → agg ต้องรอทั้งคู่
    clean_done >> [build_fact, build_dim]
    [build_fact, build_dim] >> build_agg >> transform_done

    # Train → Export → End
    transform_done >> train >> export >> end
