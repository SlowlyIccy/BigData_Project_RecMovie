"""
============================================================
🧹 CLEANING MODULE — Silver Layer
============================================================
หน้าที่: ทำความสะอาดข้อมูลจาก Bronze Layer
ประกอบด้วย:
  1. ลบ Null values
  2. ลบ Duplicate records
  3. Normalize rating scale (ให้ทุก source เป็น 1.0 - 5.0)
  4. Type casting (แปลง type ให้ถูกต้อง)
  5. Parse & standardize genres, titles
  6. สร้าง User Dimension (จัดกลุ่ม user)

Input:  data/bronze/ (Parquet จาก Ingestion)
Output: data/silver/ (Cleaned Parquet)
============================================================
"""

# ──────────────────────────────────────────────
# 📌 Import Libraries
# ──────────────────────────────────────────────
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, FloatType, TimestampType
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

def create_spark_session(app_name: str = "MovieRecSys_Cleaning") -> SparkSession:
    """สร้าง SparkSession (เหมือน ingestion module)"""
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
# ║  SECTION 2: CLEAN RATINGS                               ║
# ║  รวม ratings จาก MovieLens + Netflix → ทำความสะอาด      ║
# ╚══════════════════════════════════════════════════════════╝

def clean_ratings(spark: SparkSession) -> DataFrame:
    """
    ทำความสะอาด Ratings Data:

    ขั้นตอน:
    ┌─────────────┐    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐
    │ Read Bronze │ →  │ Remove Nulls │ →  │  Normalize   │ →  │  Deduplicate │
    │  (Parquet)  │    │  & Invalid   │    │   Ratings    │    │   & Save     │
    └─────────────┘    └──────────────┘    └──────────────┘    └──────────────┘
    """
    print("\n🧹 [CLEAN] Ratings Data")
    print("=" * 50)

    # ────────────────────────────────────────────
    # Step 1: อ่าน MovieLens ratings จาก Bronze
    # ────────────────────────────────────────────
    print("   📂 Reading MovieLens ratings from Bronze...")
    ml_path = str(DATA_DIR / "bronze" / "movielens_ratings")
    ml_ratings = spark.read.parquet(ml_path)
    print(f"   📊 MovieLens ratings: {ml_ratings.count():,} rows")

    # ────────────────────────────────────────────
    # Step 2: แปลง Unix timestamp → Datetime
    # ────────────────────────────────────────────
    # Unix timestamp (เช่น 1112486027) → "2005-04-03 10:33:47"
    # from_unixtime() แปลงเป็น string ก่อน แล้ว cast เป็น TimestampType
    print("   🔄 Converting Unix timestamp → DateTime...")
    ml_ratings = ml_ratings.withColumn(
        "rating_date",
        F.from_unixtime(F.col("timestamp")).cast(TimestampType())
    )

    # ────────────────────────────────────────────
    # Step 3: Normalize rating scale
    # ────────────────────────────────────────────
    # MovieLens ใช้ 0.5 - 5.0 (ทีละ 0.5)
    # ถ้ามี rating < 1.0 → ปรับเป็น 1.0 (minimum)
    print("   📏 Normalizing rating scale (1.0 - 5.0)...")
    ml_ratings = ml_ratings.withColumn(
        "rating",
        F.when(F.col("rating") < 1.0, 1.0)   # clamp minimum = 1.0
         .otherwise(F.col("rating"))
    )

    # เพิ่ม column บอกแหล่งที่มา
    # F.lit() = สร้าง column ที่มีค่าเหมือนกันทุก row
    ml_ratings = ml_ratings.withColumn("source", F.lit("movielens"))

    # เลือกเฉพาะ columns ที่ต้องการ (ลบ timestamp ดิบออก)
    ml_ratings = ml_ratings.select(
        "userId", "movieId", "rating", "rating_date", "source"
    )

    # ────────────────────────────────────────────
    # Step 4: อ่าน Netflix ratings (ถ้ามี)
    # ────────────────────────────────────────────
    nf_path = str(DATA_DIR / "bronze" / "netflix_ratings")
    combined = ml_ratings  # เริ่มจาก MovieLens ก่อน

    if os.path.exists(nf_path):
        print("   📂 Reading Netflix ratings from Bronze...")
        nf_ratings = spark.read.parquet(nf_path)
        print(f"   📊 Netflix ratings: {nf_ratings.count():,} rows")

        # แปลง date string → DateTime
        nf_ratings = nf_ratings.withColumn(
            "rating_date",
            F.to_timestamp(F.col("date"), "yyyy-MM-dd")
        )

        # ────────────────────────────────────────
        # เพิ่ม Offset ให้ ID ไม่ชนกัน
        # ────────────────────────────────────────
        # MovieLens movieId max ≈ 209,000
        # Netflix movieId max ≈ 17,770
        # → เพิ่ม 500,000 ให้ Netflix เพื่อไม่ให้ ID ซ้ำกัน
        OFFSET = 500000
        print(f"   🔢 Adding ID offset (+{OFFSET:,}) to Netflix...")

        nf_ratings = nf_ratings.withColumn("movieId", F.col("movieId") + OFFSET)
        nf_ratings = nf_ratings.withColumn("userId", F.col("userId") + OFFSET)
        nf_ratings = nf_ratings.withColumn("source", F.lit("netflix"))

        nf_ratings = nf_ratings.select(
            "userId", "movieId", "rating", "rating_date", "source"
        )

        # ────────────────────────────────────────
        # Step 5: รวม MovieLens + Netflix
        # ────────────────────────────────────────
        # unionAll() = ต่อ rows ของ 2 DataFrames เข้าด้วยกัน
        print("   🔗 Merging MovieLens + Netflix ratings...")
        combined = ml_ratings.unionAll(nf_ratings)
    else:
        print("   ⚠️ Netflix data not found → ใช้เฉพาะ MovieLens")

    # ────────────────────────────────────────────
    # Step 6: ลบ Null values
    # ────────────────────────────────────────────
    # dropna() = ลบ rows ที่มี null ใน columns ที่ระบุ
    before_count = combined.count()
    print(f"\n   🧹 Removing null values...")
    combined = combined.dropna(subset=["userId", "movieId", "rating"])
    after_count = combined.count()
    removed = before_count - after_count
    print(f"   📊 Removed {removed:,} null rows ({removed/before_count*100:.2f}%)")

    # ────────────────────────────────────────────
    # Step 7: ลบ Duplicates
    # ────────────────────────────────────────────
    # dropDuplicates() = เก็บ row แรกที่เจอ ลบที่เหลือ
    # ตรวจซ้ำตาม userId + movieId + source (user ให้คะแนนหนังเดียวกัน 2 ครั้ง)
    before_count = combined.count()
    print(f"   🧹 Removing duplicates (userId + movieId + source)...")
    combined = combined.dropDuplicates(["userId", "movieId", "source"])
    after_count = combined.count()
    removed = before_count - after_count
    print(f"   📊 Removed {removed:,} duplicate rows")

    # ────────────────────────────────────────────
    # Step 8: ตรวจสอบคุณภาพข้อมูล (Quality Check)
    # ────────────────────────────────────────────
    print(f"\n   🔍 Quality Check:")
    print(f"   📊 Total rows: {combined.count():,}")
    print(f"   📊 Unique users: {combined.select('userId').distinct().count():,}")
    print(f"   📊 Unique movies: {combined.select('movieId').distinct().count():,}")

    # แสดงสถิติ rating
    combined.select("rating").describe().show()

    # แสดงจำนวนตาม source
    combined.groupBy("source").count().show()

    return combined


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 3: CLEAN MOVIES                                ║
# ║  ทำความสะอาด + เสริมข้อมูลหนัง (Enrich)                 ║
# ╚══════════════════════════════════════════════════════════╝

def clean_movies(spark: SparkSession) -> DataFrame:
    """
    ทำความสะอาด Movies Data:

    1. แยกปีจากชื่อหนัง: "Toy Story (1995)" → title="Toy Story", year=1995
    2. Parse genres: "Action|Comedy" → ["Action", "Comedy"]
    3. ลบหนังที่ไม่มีแนว (no genres listed)
    4. Enrich ด้วย TMDB metadata (budget, revenue, popularity)
    """
    print("\n🧹 [CLEAN] Movies Data")
    print("=" * 50)

    # ────────────────────────────────────────────
    # Step 1: อ่าน MovieLens movies จาก Bronze
    # ────────────────────────────────────────────
    ml_path = str(DATA_DIR / "bronze" / "movielens_movies")
    print(f"   📂 Reading movies from: {ml_path}")
    movies = spark.read.parquet(ml_path)
    print(f"   📊 Total movies: {movies.count():,}")

    # ────────────────────────────────────────────
    # Step 2: แยกปีจากชื่อหนัง
    # ────────────────────────────────────────────
    # regexp_extract() = ดึงข้อความจาก pattern
    # Pattern: \((\d{4})\)\s*$ = จับ 4 ตัวเลขในวงเล็บท้ายสุด
    # เช่น "Toy Story (1995)" → "1995"
    print("   📅 Extracting year from title...")
    movies = movies.withColumn(
        "year",
        F.regexp_extract(F.col("title"), r"\((\d{4})\)\s*$", 1)   # ดึงปี
         .cast("int")
    )

    # ลบปีออกจากชื่อ: "Toy Story (1995)" → "Toy Story"
    # regexp_replace() = แทนที่ pattern ด้วย string ใหม่
    movies = movies.withColumn(
        "clean_title",
        F.trim(                                                     # ลบช่องว่างหัวท้าย
            F.regexp_replace(F.col("title"), r"\s*\(\d{4}\)\s*$", "")  # ลบ "(1995)" ออก
        )
    )

    # แสดงตัวอย่างการแยกปี
    print("   👀 ตัวอย่าง title parsing:")
    movies.select("title", "clean_title", "year").show(5, truncate=False)

    # ────────────────────────────────────────────
    # Step 3: Parse genres
    # ────────────────────────────────────────────
    # split() = แยก string เป็น array ตาม delimiter
    # "Action|Comedy|Drama" → ["Action", "Comedy", "Drama"]
    print("   🎭 Parsing genres (split by |)...")
    movies = movies.withColumn(
        "genres_array",
        F.split(F.col("genres"), "\\|")   # \\ เพราะ | เป็น special character ใน regex
    )

    # ────────────────────────────────────────────
    # Step 4: ลบหนังที่ไม่มี genre
    # ────────────────────────────────────────────
    before = movies.count()
    movies = movies.filter(F.col("genres") != "(no genres listed)")
    after = movies.count()
    print(f"   🗑️ Removed {before - after} movies without genres")

    # ────────────────────────────────────────────
    # Step 5: Enrich ด้วย TMDB (ถ้ามี)
    # ────────────────────────────────────────────
    tmdb_path = str(DATA_DIR / "bronze" / "tmdb_movies")
    if os.path.exists(tmdb_path):
        print("   🔗 Enriching with TMDB metadata...")

        tmdb = spark.read.parquet(tmdb_path)
        tmdb = tmdb.select(
            F.col("title").alias("tmdb_title"),
            "budget", "revenue", "popularity",
            "vote_average", "vote_count", "overview",
            "original_language"
        )

        # Join โดยใช้ชื่อหนัง (lower case matching)
        # ใช้ left join เพื่อเก็บหนังทุกเรื่องจาก MovieLens
        # แม้จะไม่มีใน TMDB
        movies = movies.withColumn("title_lower", F.lower("clean_title"))
        tmdb = tmdb.withColumn("tmdb_lower", F.lower("tmdb_title"))

        movies = movies.join(
            tmdb,
            movies["title_lower"] == tmdb["tmdb_lower"],
            how="left"          # LEFT JOIN: เก็บทุก row จาก movies
        ).drop("title_lower", "tmdb_lower", "tmdb_title")

        # ลบ duplicate ที่เกิดจาก TMDB มีหนังชื่อซ้ำ
        movies = movies.dropDuplicates(["movieId"])
        print(f"   ✅ Enriched movies: {movies.count():,} rows")
    else:
        # ถ้าไม่มี TMDB → เพิ่ม empty columns เพื่อให้ schema เหมือนกัน
        print("   ⚠️ TMDB not found → adding empty metadata columns")
        movies = (movies
            .withColumn("budget", F.lit(None).cast("long"))
            .withColumn("revenue", F.lit(None).cast("long"))
            .withColumn("popularity", F.lit(None).cast("double"))
            .withColumn("vote_average", F.lit(None).cast("double"))
            .withColumn("vote_count", F.lit(None).cast("int"))
            .withColumn("overview", F.lit(None).cast("string"))
            .withColumn("original_language", F.lit(None).cast("string"))
        )

    # ────────────────────────────────────────────
    # Step 6: เลือก columns สุดท้าย
    # ────────────────────────────────────────────
    movies = movies.select(
        "movieId",
        F.col("clean_title").alias("title"),
        "year",
        "genres_array",
        F.col("genres").alias("genres_string"),   # เก็บ string ไว้ด้วย
        "budget", "revenue", "popularity",
        "vote_average", "vote_count", "overview",
        "original_language"
    )

    # Quality Check
    print(f"\n   🔍 Quality Check:")
    print(f"   📊 Total movies: {movies.count():,}")
    print(f"   📊 With year: {movies.filter(F.col('year').isNotNull()).count():,}")
    print(f"   📊 With budget: {movies.filter(F.col('budget').isNotNull() & (F.col('budget') > 0)).count():,}")
    movies.show(5, truncate=50)

    return movies


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 4: BUILD USER DIMENSION                        ║
# ║  สร้างข้อมูลสรุปของ user จาก ratings                     ║
# ╚══════════════════════════════════════════════════════════╝

def build_user_dimension(spark: SparkSession, clean_ratings_df: DataFrame) -> DataFrame:
    """
    สร้าง User Dimension Table:
    จาก ratings → สรุปพฤติกรรมของแต่ละ user

    Output columns:
    - userId, total_ratings, avg_rating, min/max rating
    - unique_movies_rated, active_days
    - user_segment (power / active / regular / casual)
    """
    print("\n🧹 [CLEAN] Building User Dimension")
    print("=" * 50)

    # ────────────────────────────────────────────
    # Step 1: Aggregate ข้อมูลตาม userId
    # ────────────────────────────────────────────
    # groupBy("userId") = จัดกลุ่มตาม user
    # agg() = คำนวณหลายค่าพร้อมกัน
    print("   📊 Aggregating user statistics...")
    users = clean_ratings_df.groupBy("userId").agg(
        F.count("*").alias("total_ratings"),                        # จำนวน ratings ทั้งหมด
        F.round(F.avg("rating"), 2).alias("avg_rating"),           # คะแนนเฉลี่ย
        F.min("rating").alias("min_rating"),                        # คะแนนต่ำสุด
        F.max("rating").alias("max_rating"),                        # คะแนนสูงสุด
        F.round(F.stddev("rating"), 2).alias("rating_stddev"),     # ส่วนเบี่ยงเบนมาตรฐาน
        F.min("rating_date").alias("first_rating_date"),            # วันที่ rating แรก
        F.max("rating_date").alias("last_rating_date"),             # วันที่ rating ล่าสุด
        F.countDistinct("movieId").alias("unique_movies_rated"),    # จำนวนหนังที่ให้คะแนน (ไม่ซ้ำ)
        F.first("source").alias("primary_source"),                  # แหล่งข้อมูลหลัก
    )

    # ────────────────────────────────────────────
    # Step 2: คำนวณ Active Days
    # ────────────────────────────────────────────
    # datediff() = จำนวนวันระหว่าง 2 dates
    print("   📅 Calculating active days...")
    users = users.withColumn(
        "active_days",
        F.datediff(F.col("last_rating_date"), F.col("first_rating_date"))
    )

    # ────────────────────────────────────────────
    # Step 3: จัดกลุ่ม User Segments
    # ────────────────────────────────────────────
    # แบ่ง user เป็น 4 กลุ่มตามจำนวน ratings:
    #   power_user  : ≥ 500 ratings (ผู้ใช้หนักมาก)
    #   active_user : ≥ 100 ratings (ผู้ใช้ประจำ)
    #   regular_user: ≥ 20 ratings  (ผู้ใช้ปกติ)
    #   casual_user : < 20 ratings  (ผู้ใช้นานๆ ครั้ง)
    print("   👥 Segmenting users...")
    users = users.withColumn(
        "user_segment",
        F.when(F.col("total_ratings") >= 500, "power_user")
         .when(F.col("total_ratings") >= 100, "active_user")
         .when(F.col("total_ratings") >= 20, "regular_user")
         .otherwise("casual_user")
    )

    # แสดงสรุป segments
    print("   📊 User Segments:")
    users.groupBy("user_segment").count().orderBy(F.desc("count")).show()

    print(f"   📊 Total users: {users.count():,}")

    return users


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 5: SAVE TO SILVER (PARQUET)                    ║
# ╚══════════════════════════════════════════════════════════╝

def save_to_silver(df: DataFrame, name: str) -> str:
    """
    บันทึก DataFrame เป็น Parquet ใน Silver Layer
    """
    output_path = str(DATA_DIR / "silver" / name)

    print(f"\n💾 [SAVE] Saving to Silver: {name}")
    print(f"   📂 Path: {output_path}")

    df.write \
      .mode("overwrite") \
      .parquet(output_path)

    print(f"   ✅ Saved! ({df.count():,} rows)")
    return output_path


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 6: MAIN — รันทั้งหมด                           ║
# ╚══════════════════════════════════════════════════════════╝

def run_cleaning():
    """
    รัน Cleaning Pipeline ทั้งหมด:
    Bronze (Parquet) → Clean → Silver (Parquet)
    """
    print("=" * 60)
    print("🚀 STARTING CLEANING PIPELINE")
    print("   Silver Layer: Bronze → Clean → Parquet")
    print("=" * 60)

    spark = create_spark_session("MovieRecSys_Cleaning")

    try:
        # ──── 1. Clean Ratings ────
        clean_ratings_df = clean_ratings(spark)
        save_to_silver(clean_ratings_df, "ratings")

        # ──── 2. Clean Movies ────
        clean_movies_df = clean_movies(spark)
        save_to_silver(clean_movies_df, "movies")

        # ──── 3. Build User Dimension ────
        users_df = build_user_dimension(spark, clean_ratings_df)
        save_to_silver(users_df, "users")

        # ──── สรุปผล ────
        print("\n" + "=" * 60)
        print("🎉 CLEANING COMPLETED!")
        print("=" * 60)
        print(f"   ✅ Clean Ratings: {clean_ratings_df.count():,} rows")
        print(f"   ✅ Clean Movies:  {clean_movies_df.count():,} rows")
        print(f"   ✅ User Dimension: {users_df.count():,} rows")
        print(f"\n   📂 Output: data/silver/ (Cleaned Parquet)")

    finally:
        spark.stop()
        print("   🔒 SparkSession stopped.")


if __name__ == "__main__":
    run_cleaning()
