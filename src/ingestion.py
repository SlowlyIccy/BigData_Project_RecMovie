"""
============================================================
📦 INGESTION MODULE — Bronze Layer
============================================================
หน้าที่: อ่านข้อมูลดิบ (Raw Data) จากหลายแหล่ง เข้าสู่ระบบ
รองรับ 3 Dataset:
  1. MovieLens 25M  — CSV format (ratings, movies, tags)
  2. TMDB           — CSV format (movies metadata)
  3. Netflix Prize  — TXT format (custom format ต้อง parse)

Input:  CSV / TXT files จาก data/raw/
Output: Parquet files ใน data/bronze/
============================================================
"""

# ──────────────────────────────────────────────
# 📌 Import Libraries
# ──────────────────────────────────────────────
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, FloatType, DoubleType,
    StringType, LongType
)
from pyspark.sql.window import Window
import os
import sys

# ──── Fix Java 23 + Hadoop Windows ────
from config.env_fix import apply_fixes
apply_fixes()

# เพิ่ม project root เข้า Python path เพื่อ import config ได้
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from config.paths import RAW_MOVIELENS, RAW_TMDB, RAW_NETFLIX, RAW_AMAZON, DATA_DIR


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 1: SCHEMA DEFINITIONS                          ║
# ║  กำหนด Schema ล่วงหน้า → เร็วกว่าให้ Spark infer เอง    ║
# ╚══════════════════════════════════════════════════════════╝

# --- MovieLens: ratings.csv ---
# แต่ละ row = 1 การให้คะแนน (userId ให้คะแนน movieId เท่าไหร่ เมื่อไหร่)
RATINGS_SCHEMA = StructType([
    StructField("userId", IntegerType(), nullable=False),      # รหัสผู้ใช้
    StructField("movieId", IntegerType(), nullable=False),      # รหัสหนัง
    StructField("rating", FloatType(), nullable=False),         # คะแนน (0.5 - 5.0)
    StructField("timestamp", LongType(), nullable=False),       # เวลา (Unix timestamp)
])

# --- MovieLens: movies.csv ---
# แต่ละ row = 1 หนัง (ชื่อ + แนวหนัง)
MOVIES_SCHEMA = StructType([
    StructField("movieId", IntegerType(), nullable=False),      # รหัสหนัง
    StructField("title", StringType(), nullable=False),         # ชื่อหนัง เช่น "Toy Story (1995)"
    StructField("genres", StringType(), nullable=True),         # แนวหนัง เช่น "Action|Comedy"
])

# --- MovieLens: tags.csv ---
# แต่ละ row = 1 tag ที่ user ติดให้หนัง
TAGS_SCHEMA = StructType([
    StructField("userId", IntegerType(), nullable=False),
    StructField("movieId", IntegerType(), nullable=False),
    StructField("tag", StringType(), nullable=True),            # เช่น "funny", "dark comedy"
    StructField("timestamp", LongType(), nullable=False),
])

# --- TMDB: tmdb_movies.csv ---
# Metadata จาก The Movie Database (budget, revenue, popularity ฯลฯ)
TMDB_SCHEMA = StructType([
    StructField("id", IntegerType(), nullable=False),           # TMDB movie ID
    StructField("title", StringType(), nullable=True),
    StructField("vote_average", DoubleType(), nullable=True),   # คะแนนเฉลี่ยจาก TMDB
    StructField("vote_count", IntegerType(), nullable=True),
    StructField("status", StringType(), nullable=True),         # Released / Post Production
    StructField("release_date", StringType(), nullable=True),
    StructField("revenue", LongType(), nullable=True),          # รายได้ (USD)
    StructField("runtime", IntegerType(), nullable=True),       # ความยาว (นาที)
    StructField("budget", LongType(), nullable=True),           # งบประมาณ (USD)
    StructField("original_language", StringType(), nullable=True),
    StructField("original_title", StringType(), nullable=True),
    StructField("overview", StringType(), nullable=True),       # เรื่องย่อ
    StructField("popularity", DoubleType(), nullable=True),
    StructField("genres", StringType(), nullable=True),         # แนวหนัง (JSON string)
    StructField("production_companies", StringType(), nullable=True),
    StructField("production_countries", StringType(), nullable=True),
    StructField("spoken_languages", StringType(), nullable=True),
    StructField("keywords", StringType(), nullable=True),
])

# --- Amazon: Customer Reviews ---
# แต่ละ row = 1 review ที่ user ให้คะแนนสินค้า
AMAZON_SCHEMA = StructType([
    StructField("marketplace", StringType(), nullable=True),       # US, UK, JP, etc.
    StructField("customer_id", StringType(), nullable=True),       # รหัสลูกค้า
    StructField("review_id", StringType(), nullable=True),         # รหัส review
    StructField("product_id", StringType(), nullable=True),        # รหัสสินค้า (ASIN)
    StructField("product_parent", StringType(), nullable=True),    # parent product ID
    StructField("product_title", StringType(), nullable=True),     # ชื่อสินค้า
    StructField("product_category", StringType(), nullable=True),  # หมวดหมู่
    StructField("star_rating", StringType(), nullable=True),       # คะแนน 1-5
    StructField("helpful_votes", StringType(), nullable=True),     # จำนวน helpful votes
    StructField("total_votes", StringType(), nullable=True),       # จำนวน votes ทั้งหมด
    StructField("vine", StringType(), nullable=True),              # Vine program (Y/N)
    StructField("verified_purchase", StringType(), nullable=True), # ซื้อจริง (Y/N)
    StructField("review_headline", StringType(), nullable=True),   # หัวข้อ review
    StructField("review_body", StringType(), nullable=True),       # เนื้อหา review
    StructField("review_date", StringType(), nullable=True),       # วันที่ review
])


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 2: SPARK SESSION                               ║
# ║  สร้าง SparkSession — จุดเริ่มต้นของทุกงาน PySpark      ║
# ╚══════════════════════════════════════════════════════════╝

def create_spark_session(app_name: str = "MovieRecSys_Ingestion") -> SparkSession:
    """
    สร้าง SparkSession สำหรับรัน pipeline บน local machine

    การตั้งค่าสำคัญ:
    - local[*] = ใช้ทุก CPU core ที่มี
    - driver.memory = RAM ที่จอง (ปรับตามเครื่อง)
    - shuffle.partitions = จำนวน partition ตอน shuffle (ลดจาก 200 เพราะรัน local)
    - adaptive.enabled = ให้ Spark ปรับ partition อัตโนมัติ
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")                                        # ใช้ทุก core
        .config("spark.driver.memory", "4g")                       # จอง RAM 4 GB
        .config("spark.sql.shuffle.partitions", "8")               # 8 partitions (เหมาะกับ local)
        .config("spark.sql.parquet.compression.codec", "snappy")   # บีบอัด Parquet ด้วย Snappy
        .config("spark.sql.adaptive.enabled", "true")              # Adaptive Query Execution
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.hadoop.io.nativeio.enabled", "false")       # ปิด NativeIO (Windows fix)
        .getOrCreate()
    )

    # ลด log level เหลือแค่ WARNING (ไม่แสดง INFO ที่เยอะเกินไป)
    spark.sparkContext.setLogLevel("WARN")

    print(f"✅ SparkSession created: {app_name}")
    print(f"   Spark version: {spark.version}")
    print(f"   Master: {spark.sparkContext.master}")
    return spark


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 3: INGEST MOVIELENS 25M                        ║
# ║  อ่าน ratings.csv, movies.csv, tags.csv                 ║
# ╚══════════════════════════════════════════════════════════╝

def ingest_movielens_ratings(spark: SparkSession) -> DataFrame:
    """
    อ่าน MovieLens ratings.csv
    - 25 ล้าน ratings จาก 162,000 users ให้กับ 62,000 หนัง
    - คะแนน: 0.5 ถึง 5.0 (ทีละ 0.5)
    - timestamp: Unix epoch seconds
    """
    print("\n📥 [INGEST] MovieLens ratings.csv")
    print("=" * 50)

    input_path = str(RAW_MOVIELENS / "ratings.csv")
    print(f"   📂 Input: {input_path}")

    # อ่าน CSV โดยใช้ schema ที่กำหนดไว้ (เร็วกว่า inferSchema)
    df = spark.read.csv(
        input_path,
        header=True,           # บรรทัดแรกเป็น header
        schema=RATINGS_SCHEMA  # ใช้ schema ที่กำหนด
    )

    # แสดงข้อมูลเบื้องต้น
    row_count = df.count()
    print(f"   📊 Rows: {row_count:,}")
    print(f"   📋 Schema:")
    df.printSchema()
    print(f"   👀 ตัวอย่างข้อมูล 5 rows แรก:")
    df.show(5, truncate=False)

    return df


def ingest_movielens_movies(spark: SparkSession) -> DataFrame:
    """
    อ่าน MovieLens movies.csv
    - 62,000 หนัง
    - genres = "Action|Comedy|Drama" (คั่นด้วย |)
    """
    print("\n📥 [INGEST] MovieLens movies.csv")
    print("=" * 50)

    input_path = str(RAW_MOVIELENS / "movies.csv")
    print(f"   📂 Input: {input_path}")

    df = spark.read.csv(
        input_path,
        header=True,
        schema=MOVIES_SCHEMA
    )

    row_count = df.count()
    print(f"   📊 Rows: {row_count:,}")
    df.show(5, truncate=False)

    return df


def ingest_movielens_tags(spark: SparkSession) -> DataFrame:
    """
    อ่าน MovieLens tags.csv
    - User-generated tags เช่น "funny", "sci-fi", "based on a book"
    """
    print("\n📥 [INGEST] MovieLens tags.csv")
    print("=" * 50)

    input_path = str(RAW_MOVIELENS / "tags.csv")
    print(f"   📂 Input: {input_path}")

    df = spark.read.csv(
        input_path,
        header=True,
        schema=TAGS_SCHEMA
    )

    row_count = df.count()
    print(f"   📊 Rows: {row_count:,}")
    df.show(5, truncate=False)

    return df


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 4: INGEST TMDB                                 ║
# ║  อ่าน metadata หนังจาก The Movie Database               ║
# ╚══════════════════════════════════════════════════════════╝

def ingest_tmdb_movies(spark: SparkSession) -> DataFrame:
    """
    อ่าน TMDB Movies Dataset
    - มี metadata เพิ่มเติม: budget, revenue, popularity, overview
    - genres เป็น JSON string: '[{"id": 28, "name": "Action"}]'
    - ใช้ multiLine=True เพราะ overview อาจมีหลายบรรทัด
    """
    print("\n📥 [INGEST] TMDB movies dataset")
    print("=" * 50)

    input_path = str(RAW_TMDB / "tmdb_movies.csv")
    print(f"   📂 Input: {input_path}")

    df = spark.read.csv(
        input_path,
        header=True,
        schema=TMDB_SCHEMA,
        multiLine=True,        # รองรับ field ที่มี newline
        escape='"'             # ใช้ " เป็น escape character
    )

    row_count = df.count()
    print(f"   📊 Rows: {row_count:,}")
    print(f"   📋 Columns: {df.columns}")
    df.show(5, truncate=50)

    return df


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 5: INGEST NETFLIX PRIZE                        ║
# ║  Parse custom TXT format ที่ซับซ้อน                      ║
# ╚══════════════════════════════════════════════════════════╝

def ingest_netflix(spark: SparkSession) -> DataFrame:
    """
    อ่าน Netflix Prize Dataset
    Format พิเศษ:
        12345:              ← movieId (บรรทัดที่ลงท้ายด้วย ":")
        1234567,4,2005-09-06  ← userId, rating, date
        7654321,3,2004-12-15
        67890:              ← movieId ถัดไป
        ...

    ขั้นตอนการ parse:
    1. อ่านทุกบรรทัดเป็น text
    2. แยกบรรทัด movieId (มี ":") ออกจาก rating
    3. Forward-fill movieId ลงมาทุก rating row
    4. Split userId, rating, date จาก comma
    """
    print("\n📥 [INGEST] Netflix Prize Dataset")
    print("=" * 50)

    all_dfs = []

    # Netflix Prize มี 4 ไฟล์: combined_data_1.txt ถึง combined_data_4.txt
    for i in range(1, 5):
        file_path = str(RAW_NETFLIX / f"combined_data_{i}.txt")

        if not os.path.exists(file_path):
            print(f"   ⚠️ ไม่พบ {file_path} → ข้าม")
            continue

        print(f"   📂 Parsing: combined_data_{i}.txt ...")

        # ──── Step 1: อ่านทุกบรรทัดเป็น text ────
        raw = spark.read.text(file_path)

        # ──── Step 2: เพิ่ม row_id เพื่อรักษาลำดับ ────
        # monotonically_increasing_id() สร้าง ID ที่เพิ่มขึ้นเรื่อยๆ
        raw = raw.withColumn("row_id", F.monotonically_increasing_id())

        # ──── Step 3: ระบุว่าบรรทัดไหนเป็น movieId ────
        # บรรทัดที่ลงท้ายด้วย ":" = movieId
        raw = raw.withColumn(
            "is_movie_line",
            F.col("value").endswith(":")      # True ถ้าเป็น "12345:"
        )

        # ──── Step 4: ดึง movieId จากบรรทัดที่มี ":" ────
        raw = raw.withColumn(
            "movie_id_raw",
            F.when(
                F.col("is_movie_line"),
                F.regexp_replace(F.col("value"), ":", "")  # ลบ ":" ออก
            ).otherwise(None)
        )

        # ──── Step 5: Forward-fill movieId ────
        # ใช้ Window function เพื่อ "ส่งต่อ" movieId ลงมาทุก row
        # จนกว่าจะเจอ movieId ใหม่
        window = Window.orderBy("row_id") \
                       .rowsBetween(Window.unboundedPreceding, Window.currentRow)

        raw = raw.withColumn(
            "movieId",
            F.last("movie_id_raw", ignorenulls=True)   # ดึงค่าล่าสุดที่ไม่เป็น null
             .over(window)
             .cast(IntegerType())
        )

        # ──── Step 6: เอาเฉพาะ rating rows (ไม่ใช่ movie header) ────
        ratings = raw.filter(~F.col("is_movie_line"))

        # ──── Step 7: Split "userId,rating,date" ────
        ratings = ratings.withColumn("parts", F.split(F.col("value"), ","))
        ratings = ratings.select(
            F.col("parts").getItem(0).cast(IntegerType()).alias("userId"),
            F.col("movieId"),
            F.col("parts").getItem(1).cast(FloatType()).alias("rating"),
            F.col("parts").getItem(2).alias("date"),
        )

        count = ratings.count()
        print(f"   ✅ combined_data_{i}.txt → {count:,} ratings")
        all_dfs.append(ratings)

    # ──── Step 8: รวมทุกไฟล์เข้าด้วยกัน ────
    if not all_dfs:
        print("   ❌ ไม่พบ Netflix data files!")
        return None

    combined = all_dfs[0]
    for df in all_dfs[1:]:
        combined = combined.unionAll(df)

    total = combined.count()
    print(f"\n   📊 Netflix Total: {total:,} ratings")
    combined.show(5, truncate=False)

    return combined


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 6: SAVE TO BRONZE (PARQUET)                    ║
# ║  บันทึกข้อมูลดิบเป็น Parquet format                     ║
# ╚══════════════════════════════════════════════════════════╝

def save_to_bronze(df: DataFrame, name: str) -> str:
    """
    บันทึก DataFrame เป็น Parquet ใน Bronze Layer

    ทำไมต้อง Parquet?
    1. เร็วกว่า CSV มาก (columnar format → อ่านเฉพาะ column ที่ต้องการ)
    2. บีบอัดได้ดี (Snappy compression → ลดขนาด 50-80%)
    3. เก็บ schema ไว้ในไฟล์ (ไม่ต้อง infer ทุกครั้ง)
    4. รองรับ nested data types (array, struct, map)
    """
    output_path = str(DATA_DIR / "bronze" / name)

    print(f"\n💾 [SAVE] Saving to Bronze: {name}")
    print(f"   📂 Path: {output_path}")

    df.write \
      .mode("overwrite") \
      .parquet(output_path)

    print(f"   ✅ Saved successfully!")
    return output_path


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 6.5: INGEST AMAZON REVIEWS                     ║
# ║  อ่าน Amazon US Customer Reviews Dataset                ║
# ╚══════════════════════════════════════════════════════════╝

def ingest_amazon(spark: SparkSession) -> DataFrame:
    """
    อ่าน Amazon US Customer Reviews Dataset
    - หลายล้าน reviews จากลูกค้า Amazon
    - รองรับทั้ง .tsv และ .csv files
    - Filter เฉพาะหมวด Video/Movies/Digital_Video
    """
    print("\n📥 [INGEST] Amazon Customer Reviews")
    print("=" * 50)

    amazon_path = str(RAW_AMAZON)
    print(f"   📂 Input: {amazon_path}")

    if not os.path.exists(amazon_path) or not os.listdir(amazon_path):
        print("   ⚠️ Amazon data not found, skipping...")
        return None

    # หาไฟล์ทั้งหมดใน amazon folder
    all_files = []
    for f in os.listdir(amazon_path):
        fpath = os.path.join(amazon_path, f)
        if os.path.isfile(fpath) and (f.endswith('.tsv') or f.endswith('.csv') or f.endswith('.txt')):
            all_files.append(fpath)

    if not all_files:
        print("   ⚠️ No data files found in Amazon folder")
        return None

    print(f"   📂 Found {len(all_files)} files")

    # อ่านทีละไฟล์แล้ว union
    all_dfs = []
    for fpath in all_files:
        fname = os.path.basename(fpath)
        print(f"   📄 Reading: {fname}")
        try:
            # Amazon data เป็น TSV (tab-separated)
            df = spark.read.csv(
                fpath,
                header=True,
                sep="\t",
                quote='"',
                escape='"',
                multiLine=True
            )
            all_dfs.append(df)
            print(f"      ✅ {df.count():,} rows, {len(df.columns)} columns")
        except Exception as e:
            print(f"      ❌ Error reading {fname}: {e}")
            continue

    if not all_dfs:
        print("   ❌ No files could be read")
        return None

    combined = all_dfs[0]
    for df in all_dfs[1:]:
        combined = combined.unionByName(df, allowMissingColumns=True)

    total = combined.count()
    print(f"\n   📊 Amazon Total: {total:,} reviews")
    print(f"   📋 Columns: {combined.columns}")
    combined.show(5, truncate=50)

    return combined


# ╔══════════════════════════════════════════════════════════╗
# ║  SECTION 7: MAIN — รันทั้งหมด                           ║
# ╚══════════════════════════════════════════════════════════╝

def run_ingestion():
    """
    รัน Ingestion Pipeline ทั้งหมด:
    Kaggle CSV/TXT → PySpark → Bronze Layer (Parquet)
    """
    print("=" * 60)
    print("🚀 STARTING INGESTION PIPELINE")
    print("   Bronze Layer: Raw Data → Parquet")
    print("=" * 60)

    # สร้าง Spark Session
    spark = create_spark_session("MovieRecSys_Ingestion")

    try:
        # ──── 1. MovieLens 25M ────
        print("\n" + "─" * 60)
        print("📦 DATASET 1: MovieLens 25M")
        print("─" * 60)

        ratings_df = ingest_movielens_ratings(spark)
        save_to_bronze(ratings_df, "movielens_ratings")

        movies_df = ingest_movielens_movies(spark)
        save_to_bronze(movies_df, "movielens_movies")

        tags_df = ingest_movielens_tags(spark)
        save_to_bronze(tags_df, "movielens_tags")

        # ──── 2. TMDB ────
        print("\n" + "─" * 60)
        print("📦 DATASET 2: TMDB Movies")
        print("─" * 60)

        tmdb_df = ingest_tmdb_movies(spark)
        if tmdb_df is not None:
            save_to_bronze(tmdb_df, "tmdb_movies")

        # ──── 3. Netflix Prize ────
        print("\n" + "─" * 60)
        print("📦 DATASET 3: Netflix Prize")
        print("─" * 60)

        netflix_df = ingest_netflix(spark)
        if netflix_df is not None:
            save_to_bronze(netflix_df, "netflix_ratings")

        # ──── 4. Amazon Reviews ────
        print("\n" + "─" * 60)
        print("📦 DATASET 4: Amazon Customer Reviews")
        print("─" * 60)

        amazon_df = ingest_amazon(spark)
        if amazon_df is not None:
            save_to_bronze(amazon_df, "amazon_reviews")

        # ──── สรุปผล ────
        print("\n" + "=" * 60)
        print("🎉 INGESTION COMPLETED!")
        print("=" * 60)
        print(f"   ✅ MovieLens Ratings: {ratings_df.count():,} rows")
        print(f"   ✅ MovieLens Movies:  {movies_df.count():,} rows")
        print(f"   ✅ MovieLens Tags:    {tags_df.count():,} rows")
        if tmdb_df is not None:
            print(f"   ✅ TMDB Movies:      {tmdb_df.count():,} rows")
        if netflix_df is not None:
            print(f"   ✅ Netflix Ratings:  {netflix_df.count():,} rows")
        if amazon_df is not None:
            print(f"   ✅ Amazon Reviews:   {amazon_df.count():,} rows")
        print(f"\n   📂 Output: data/bronze/ (Parquet format)")

    finally:
        # ปิด Spark Session เสมอ (ป้องกัน memory leak)
        spark.stop()
        print("   🔒 SparkSession stopped.")


# ──────────────────────────────────────────────
# รันได้โดยตรง: python -m src.ingestion
# ──────────────────────────────────────────────
if __name__ == "__main__":
    run_ingestion()
