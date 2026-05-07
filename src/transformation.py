"""
============================================================
🔨 TRANSFORMATION MODULE — Gold Layer
============================================================
หน้าที่: แปลงข้อมูลจาก Silver → Gold Layer (Analytics-Ready)
ประกอบด้วย:
  1. Fact Table:  fact_ratings (join ratings + movies)
  2. Dim Table:   dim_movies (movies + aggregated stats + IMDb score)
  3. Aggregations: movie stats by genre, genre trends over time
  4. ALS Model:   Collaborative Filtering recommendation

Input:  data/silver/ (Cleaned Parquet)
Output: data/gold/   (Analytics-Ready Parquet)
============================================================
"""

# ──────────────────────────────────────────────
# 📌 Import Libraries
# ──────────────────────────────────────────────
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator
import os
import sys

# ──── Fix Java 23 + Hadoop Windows ────
from config.env_fix import apply_fixes
apply_fixes()

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from config.paths import DATA_DIR


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 1: SPARK SESSION                               ║
# ╚══════════════════════════════════════════════════════════╝

def create_spark_session(app_name: str = "MovieRecSys_Transform") -> SparkSession:
    """สร้าง SparkSession พร้อม config สำหรับ ML workload"""
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.hadoop.io.nativeio.enabled", "false")       # ปิด NativeIO (Windows fix)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(f"✅ SparkSession created: {app_name}")
    return spark


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 2: BUILD FACT TABLE — fact_ratings              ║
# ║  JOIN ratings กับ movies → สร้าง fact table              ║
# ╚══════════════════════════════════════════════════════════╝

def build_fact_ratings(spark: SparkSession) -> DataFrame:
    """
    สร้าง Fact Table: fact_ratings

    Fact Table คืออะไร?
    ─────────────────
    ในระบบ Data Warehouse, Fact Table เก็บ "เหตุการณ์" ที่เกิดขึ้น
    ในที่นี้ = "user ให้คะแนนหนัง" แต่ละ row = 1 เหตุการณ์
    พร้อมข้อมูลเสริมจาก movies (title, genres, year)

    Schema:
    ├── userId          (FK → users)
    ├── movieId         (FK → movies)
    ├── rating          (คะแนน 1.0 - 5.0)
    ├── rating_date     (วันที่ให้คะแนน)
    ├── source          (movielens / netflix)
    ├── title           (ชื่อหนัง)
    ├── year            (ปีที่ออกฉาย)
    ├── genres_string   (แนวหนัง)
    ├── rating_year     (ปีที่ให้คะแนน)
    ├── rating_month    (เดือนที่ให้คะแนน)
    ├── rating_dayofweek (วันในสัปดาห์)
    └── rating_category (positive / neutral / negative)
    """
    print("\n🔨 [TRANSFORM] Building Fact Table: fact_ratings")
    print("=" * 50)

    # ────────────────────────────────────────────
    # Step 1: อ่าน Silver data
    # ────────────────────────────────────────────
    print("   📂 Reading Silver ratings & movies...")
    ratings = spark.read.parquet(str(DATA_DIR / "silver" / "ratings"))
    movies = spark.read.parquet(str(DATA_DIR / "silver" / "movies"))

    print(f"   📊 Ratings: {ratings.count():,} rows")
    print(f"   📊 Movies: {movies.count():,} rows")

    # ────────────────────────────────────────────
    # Step 2: JOIN ratings กับ movies
    # ────────────────────────────────────────────
    # LEFT JOIN: เก็บทุก rating แม้จะไม่เจอ movie (กรณี Netflix)
    # เลือก columns จาก movies ที่ต้องการ
    print("   🔗 Joining ratings ← movies (LEFT JOIN on movieId)...")
    fact = ratings.join(
        movies.select("movieId", "title", "year", "genres_string"),
        on="movieId",
        how="left"
    )

    # ────────────────────────────────────────────
    # Step 3: เพิ่ม Time Dimensions
    # ────────────────────────────────────────────
    # แยก rating_date เป็น year, month, day_of_week, hour
    # ใช้สำหรับวิเคราะห์ trend ตามเวลา
    print("   📅 Adding time dimensions...")
    fact = (fact
        .withColumn("rating_year", F.year("rating_date"))           # ปี: 2005
        .withColumn("rating_month", F.month("rating_date"))         # เดือน: 1-12
        .withColumn("rating_dayofweek", F.dayofweek("rating_date")) # วัน: 1(Sun)-7(Sat)
        .withColumn("rating_hour", F.hour("rating_date"))           # ชั่วโมง: 0-23
    )

    # ────────────────────────────────────────────
    # Step 4: เพิ่ม Rating Category
    # ────────────────────────────────────────────
    # จัดกลุ่มคะแนนเป็น 3 ระดับ:
    #   positive : ≥ 4.0  (ชอบ)
    #   neutral  : ≥ 3.0  (กลางๆ)
    #   negative : < 3.0  (ไม่ชอบ)
    print("   🏷️ Adding rating categories...")
    fact = fact.withColumn(
        "rating_category",
        F.when(F.col("rating") >= 4.0, "positive")
         .when(F.col("rating") >= 3.0, "neutral")
         .otherwise("negative")
    )

    # สรุป
    print(f"\n   🔍 Fact Table Summary:")
    print(f"   📊 Total rows: {fact.count():,}")
    fact.groupBy("rating_category").count().show()

    return fact


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 3: BUILD DIMENSION TABLE — dim_movies           ║
# ║  สร้าง Movie Dimension พร้อม Weighted Score (สูตร IMDb)  ║
# ╚══════════════════════════════════════════════════════════╝

def build_dim_movies(spark: SparkSession) -> DataFrame:
    """
    สร้าง Dimension Table: dim_movies

    Dimension Table คืออะไร?
    ──────────────────────
    เก็บข้อมูล "อธิบาย" entity (ในที่นี้ = หนัง)
    พร้อม aggregate stats จาก ratings

    Weighted Score (สูตร IMDb):
    ──────────────────────────
    WR = (v / (v + m)) × R + (m / (v + m)) × C

    โดยที่:
    - v = จำนวน ratings ของหนัง
    - m = minimum votes ที่ต้องมี (ตั้งไว้ 50)
    - R = avg rating ของหนัง
    - C = avg rating ของทุกหนัง (overall mean)
    """
    print("\n🔨 [TRANSFORM] Building Dim Table: dim_movies")
    print("=" * 50)

    # ────────────────────────────────────────────
    # Step 1: อ่าน Silver data
    # ────────────────────────────────────────────
    movies = spark.read.parquet(str(DATA_DIR / "silver" / "movies"))
    ratings = spark.read.parquet(str(DATA_DIR / "silver" / "ratings"))

    # ────────────────────────────────────────────
    # Step 2: Aggregate rating stats per movie
    # ────────────────────────────────────────────
    # คำนวณสถิติ ratings สำหรับแต่ละหนัง
    print("   📊 Aggregating rating statistics per movie...")
    movie_stats = ratings.groupBy("movieId").agg(
        F.count("*").alias("rating_count"),                    # จำนวน ratings
        F.round(F.avg("rating"), 2).alias("avg_rating"),       # คะแนนเฉลี่ย
        F.round(F.stddev("rating"), 2).alias("rating_stddev"), # ส่วนเบี่ยงเบน
        F.min("rating_date").alias("first_rated"),             # rated ครั้งแรก
        F.max("rating_date").alias("last_rated"),              # rated ครั้งล่าสุด
        F.countDistinct("userId").alias("unique_raters"),      # จำนวนคนให้คะแนน
    )

    # ────────────────────────────────────────────
    # Step 3: JOIN movies + stats
    # ────────────────────────────────────────────
    print("   🔗 Joining movies ← rating stats...")
    dim = movies.join(movie_stats, on="movieId", how="left")
    dim = dim.fillna({"rating_count": 0, "avg_rating": 0.0})

    # ────────────────────────────────────────────
    # Step 4: คำนวณ Weighted Score (สูตร IMDb)
    # ────────────────────────────────────────────
    # WR = (v/(v+m)) * R + (m/(v+m)) * C
    # v = rating_count, R = avg_rating
    # m = 50 (minimum votes), C = overall mean
    print("   ⚖️ Calculating IMDb-style Weighted Score...")

    # C = คะแนนเฉลี่ยของทุกหนัง (overall mean)
    C = dim.select(F.avg("avg_rating")).collect()[0][0] or 3.0
    m = 50  # minimum votes threshold

    print(f"   📊 Overall mean (C) = {C:.2f}")
    print(f"   📊 Min votes threshold (m) = {m}")

    # คำนวณ Weighted Score
    dim = dim.withColumn(
        "weighted_score",
        F.round(
            (F.col("rating_count") / (F.col("rating_count") + m)) * F.col("avg_rating")
            + (F.lit(m) / (F.col("rating_count") + m)) * F.lit(C),
            2
        )
    )

    # ────────────────────────────────────────────
    # Step 5: Rank หนัง (1 = ดีที่สุด)
    # ────────────────────────────────────────────
    # Window function: row_number() ให้ลำดับตาม weighted_score
    print("   🏆 Ranking movies by weighted score...")
    window = Window.orderBy(F.desc("weighted_score"))
    dim = dim.withColumn("overall_rank", F.row_number().over(window))

    # แสดง Top 10
    print("\n   🏆 Top 10 Movies (Weighted Score):")
    dim.select("overall_rank", "title", "year", "avg_rating", "rating_count", "weighted_score") \
       .orderBy("overall_rank") \
       .show(10, truncate=40)

    return dim


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 4: BUILD AGGREGATIONS                          ║
# ║  สร้าง aggregation tables สำหรับ Dashboard               ║
# ╚══════════════════════════════════════════════════════════╝

def build_aggregations(spark: SparkSession, fact_df: DataFrame, dim_df: DataFrame):
    """
    สร้าง Aggregation Tables:

    1. agg_movie_stats  — Stats ของหนังแยกตาม genre + rank within genre
    2. agg_genre_trends — จำนวน ratings ตามเวลา แยกตาม genre
    """
    print("\n🔨 [TRANSFORM] Building Aggregations")
    print("=" * 50)

    # ──────────────────────────────────────────
    # Aggregation 1: Movie Stats by Genre
    # ──────────────────────────────────────────
    # explode() = แตก array เป็นหลาย rows
    # ["Action", "Comedy"] → 2 rows (1 row ต่อ 1 genre)
    print("   📊 Building movie stats by genre...")

    exploded = dim_df.select(
        "movieId", "title", "year", "avg_rating",
        "rating_count", "weighted_score", "overall_rank",
        F.explode("genres_array").alias("genre")      # แตก genres array
    )

    # Rank within genre
    # แต่ละ genre มี ranking ของตัวเอง (Top 1 ของ Action ≠ Top 1 ของ Comedy)
    genre_window = Window.partitionBy("genre").orderBy(F.desc("weighted_score"))
    exploded = exploded.withColumn("genre_rank", F.row_number().over(genre_window))

    # Save
    stats_path = str(DATA_DIR / "gold" / "agg_movie_stats")
    exploded.write.mode("overwrite").partitionBy("genre").parquet(stats_path)
    print(f"   ✅ Movie stats saved → {stats_path}")

    # แสดง Top 3 ของ Action
    print("\n   🎬 Top 3 Action Movies:")
    exploded.filter(F.col("genre") == "Action") \
            .select("genre_rank", "title", "weighted_score") \
            .orderBy("genre_rank").show(3, truncate=40)

    # ──────────────────────────────────────────
    # Aggregation 2: Genre Trends over Time
    # ──────────────────────────────────────────
    # วิเคราะห์ว่าแต่ละ genre มี ratings เท่าไหร่ในแต่ละเดือน
    print("   📈 Building genre trends over time...")

    # Filter เฉพาะ rows ที่มี genres
    fact_with_genres = fact_df.filter(F.col("genres_string").isNotNull())

    # Explode genres string
    # "Action|Comedy" → split → ["Action", "Comedy"] → explode → 2 rows
    trends = fact_with_genres.withColumn(
        "genre",
        F.explode(F.split("genres_string", "\\|"))
    )

    # Group by year-month-genre
    trends = trends.groupBy(
        "rating_year", "rating_month", "genre"
    ).agg(
        F.count("*").alias("rating_count"),                    # จำนวน ratings
        F.round(F.avg("rating"), 2).alias("avg_rating"),       # คะแนนเฉลี่ย
        F.countDistinct("userId").alias("unique_users"),       # จำนวน users
        F.countDistinct("movieId").alias("unique_movies"),     # จำนวน movies
    )

    trends = trends.orderBy("rating_year", "rating_month", "genre")

    # Save
    trends_path = str(DATA_DIR / "gold" / "agg_genre_trends")
    trends.write.mode("overwrite").parquet(trends_path)
    print(f"   ✅ Genre trends saved → {trends_path} ({trends.count():,} rows)")

    return exploded, trends


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 5: TRAIN ALS MODEL                             ║
# ║  Collaborative Filtering ด้วย ALS (MLlib)               ║
# ╚══════════════════════════════════════════════════════════╝

def train_als_model(spark: SparkSession) -> None:
    """
    Train ALS (Alternating Least Squares) Model

    ALS คืออะไร?
    ────────────
    อัลกอริทึมสำหรับ Collaborative Filtering:
    "คนที่ชอบหนังเหมือนคุณ ยังชอบหนังอะไรอีก?"

    หลักการทำงาน:
    ┌──────────┐         ┌───────────────┐         ┌──────────┐
    │  User    │    →    │ Latent Factor │    →    │  Movie   │
    │ Features │         │   Matrix      │         │ Features │
    └──────────┘         └───────────────┘         └──────────┘
    User ที่มี latent factors คล้ายกัน → ชอบหนังคล้ายกัน

    Parameters:
    - rank = 50    → ขนาด latent factor (ยิ่งมาก ยิ่งจับ pattern ละเอียด)
    - maxIter = 10 → จำนวนรอบ iteration
    - regParam = 0.1 → regularization (ป้องกัน overfitting)
    """
    print("\n🤖 [TRANSFORM] Training ALS Recommendation Model")
    print("=" * 50)

    # ────────────────────────────────────────────
    # Step 1: เตรียมข้อมูลสำหรับ ALS
    # ────────────────────────────────────────────
    print("   📂 Loading Silver ratings...")
    ratings = spark.read.parquet(str(DATA_DIR / "silver" / "ratings"))

    # ALS ต้องการ 3 columns: userId (int), movieId (int), rating (float)
    als_data = ratings.select(
        F.col("userId").cast("int"),
        F.col("movieId").cast("int"),
        F.col("rating").cast("float")
    ).dropna()

    print(f"   📊 Total ratings for ALS: {als_data.count():,}")

    # ────────────────────────────────────────────
    # Step 2: Split Train / Test (80% / 20%)
    # ────────────────────────────────────────────
    # randomSplit() = แบ่งข้อมูลแบบสุ่ม
    # seed=42 = ให้ผลลัพธ์ซ้ำได้ (reproducible)
    print("   ✂️ Splitting data: 80% train / 20% test...")
    train, test = als_data.randomSplit([0.8, 0.2], seed=42)
    print(f"   📊 Train: {train.count():,} | Test: {test.count():,}")

    # ────────────────────────────────────────────
    # Step 3: สร้างและ Train ALS Model
    # ────────────────────────────────────────────
    print("\n   🔄 Training ALS model...")
    print("   ⚙️ Parameters:")
    print("      rank = 50 (latent factors)")
    print("      maxIter = 10")
    print("      regParam = 0.1")

    als = ALS(
        rank=50,                        # จำนวน latent factors
        maxIter=10,                     # จำนวนรอบ
        regParam=0.1,                   # regularization
        userCol="userId",
        itemCol="movieId",
        ratingCol="rating",
        coldStartStrategy="drop",       # ลบ user/movie ใหม่ที่ไม่เคยเจอ
        nonnegative=True,               # ไม่ให้ค่าติดลบ
    )

    model = als.fit(train)
    print("   ✅ Model trained!")

    # ────────────────────────────────────────────
    # Step 4: Evaluate Model (RMSE)
    # ────────────────────────────────────────────
    # RMSE = Root Mean Squared Error
    # ยิ่งต่ำยิ่งดี (< 0.9 = ดี, < 0.8 = ดีมาก)
    print("\n   📏 Evaluating model on test set...")
    predictions = model.transform(test)

    evaluator = RegressionEvaluator(
        metricName="rmse",
        labelCol="rating",
        predictionCol="prediction"
    )
    rmse = evaluator.evaluate(predictions)
    print(f"   📊 RMSE = {rmse:.4f}")

    if rmse < 0.9:
        print("   ✅ Model quality: GOOD (RMSE < 0.9)")
    elif rmse < 1.0:
        print("   ⚠️ Model quality: ACCEPTABLE (RMSE < 1.0)")
    else:
        print("   ❌ Model quality: NEEDS IMPROVEMENT (RMSE ≥ 1.0)")

    # ────────────────────────────────────────────
    # Step 5: Generate Top-10 Recommendations
    # ────────────────────────────────────────────
    # recommendForAllUsers(10) = สร้าง top-10 recommendations ให้ทุก user
    print("\n   🎯 Generating Top-10 recommendations for all users...")
    user_recs = model.recommendForAllUsers(10)

    # Explode recommendations array
    # recommendations = [{movieId: 123, rating: 4.5}, {movieId: 456, rating: 4.2}, ...]
    # → แต่ละ row = 1 recommendation
    recs_exploded = user_recs.select(
        "userId",
        F.posexplode("recommendations").alias("rank", "rec")   # posexplode = explode + position
    ).select(
        "userId",
        (F.col("rank") + 1).alias("rank"),                      # rank เริ่มจาก 1
        F.col("rec.movieId").alias("movieId"),
        F.round(F.col("rec.rating"), 2).alias("predicted_rating"),
    )

    print(f"   📊 Total recommendations: {recs_exploded.count():,}")

    # แสดงตัวอย่าง recommendations สำหรับ user คนแรก
    sample_user = recs_exploded.select("userId").first()[0]
    print(f"\n   👤 Sample recommendations for User #{sample_user}:")
    recs_exploded.filter(F.col("userId") == sample_user) \
                 .orderBy("rank").show(10, truncate=False)

    # ────────────────────────────────────────────
    # Step 6: Save recommendations (Parquet)
    # ────────────────────────────────────────────
    recs_path = str(DATA_DIR / "gold" / "recommendations")
    recs_exploded.write.mode("overwrite").parquet(recs_path)
    print(f"   💾 Recommendations saved → {recs_path}")

    # Save model
    model_path = str(DATA_DIR / ".." / "models" / "als_model")
    model.write().overwrite().save(model_path)
    print(f"   💾 ALS model saved → {model_path}")

    print(f"\n   🎉 ALS Training Complete! RMSE = {rmse:.4f}")


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 6: SAVE TO GOLD (PARQUET)                      ║
# ╚══════════════════════════════════════════════════════════╝

def save_to_gold(df: DataFrame, name: str, partition_by: str = None) -> str:
    """
    บันทึก DataFrame เป็น Parquet ใน Gold Layer

    partition_by: แบ่ง Parquet files ตาม column ที่ระบุ
                  เช่น partitionBy("source") → แยกไฟล์ตาม movielens / netflix
                  ช่วยให้ query เร็วขึ้นเมื่อ filter ตาม partition column
    """
    output_path = str(DATA_DIR / "gold" / name)

    print(f"\n💾 [SAVE] Saving to Gold: {name}")
    print(f"   📂 Path: {output_path}")

    writer = df.write.mode("overwrite")

    if partition_by:
        writer = writer.partitionBy(partition_by)
        print(f"   📁 Partitioned by: {partition_by}")

    writer.parquet(output_path)
    print(f"   ✅ Saved! ({df.count():,} rows)")
    return output_path


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 7: MAIN — รันทั้งหมด                           ║
# ╚══════════════════════════════════════════════════════════╝

def run_transformation():
    """
    รัน Transformation Pipeline ทั้งหมด:
    Silver (Parquet) → Transform → Gold (Analytics-Ready Parquet)
    """
    print("=" * 60)
    print("🚀 STARTING TRANSFORMATION PIPELINE")
    print("   Gold Layer: Silver → Transform → Analytics-Ready Parquet")
    print("=" * 60)

    spark = create_spark_session("MovieRecSys_Transform")

    try:
        # ──── 1. Build Fact Table ────
        fact_df = build_fact_ratings(spark)
        save_to_gold(fact_df, "fact_ratings", partition_by="source")

        # ──── 2. Build Dim Table ────
        dim_df = build_dim_movies(spark)
        save_to_gold(dim_df, "dim_movies")

        # ──── 3. Build Aggregations ────
        build_aggregations(spark, fact_df, dim_df)

        # ──── 4. Train ALS Model ────
        train_als_model(spark)

        # ──── สรุปผล ────
        print("\n" + "=" * 60)
        print("🎉 TRANSFORMATION COMPLETED!")
        print("=" * 60)
        print(f"   ✅ fact_ratings:      {fact_df.count():,} rows")
        print(f"   ✅ dim_movies:        {dim_df.count():,} rows")
        print(f"   ✅ agg_movie_stats:   saved (partitioned by genre)")
        print(f"   ✅ agg_genre_trends:  saved")
        print(f"   ✅ recommendations:   saved (ALS model trained)")
        print(f"\n   📂 Output: data/gold/ (Analytics-Ready Parquet)")

    finally:
        spark.stop()
        print("   🔒 SparkSession stopped.")


if __name__ == "__main__":
    run_transformation()
