"""
============================================================
📏 BENCHMARK: CSV vs Parquet
============================================================
เปรียบเทียบ performance ระหว่าง CSV กับ Parquet:
  1. ขนาดไฟล์ (File Size)
  2. เวลาในการอ่าน (Read Time)
  3. เวลาในการ Query (Query Time)
  4. เวลาในการเขียน (Write Time)

วิธีรัน: python src/benchmark.py
============================================================
"""
import time
import os
import sys
import shutil

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# ──── Fix Java 23 + Hadoop Windows ────
from config.env_fix import apply_fixes
apply_fixes()

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from config.paths import DATA_DIR


def create_spark():
    spark = SparkSession.builder \
        .appName("Benchmark_CSV_vs_Parquet") \
        .master("local[*]") \
        .config("spark.driver.memory", "4g") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.hadoop.io.nativeio.enabled", "false") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def get_dir_size_mb(path: str) -> float:
    """คำนวณขนาดโฟลเดอร์ (MB)"""
    total = 0
    if os.path.isfile(path):
        return os.path.getsize(path) / (1024 * 1024)
    for dirpath, _, filenames in os.walk(path):
        for f in filenames:
            total += os.path.getsize(os.path.join(dirpath, f))
    return total / (1024 * 1024)


def timer(func):
    """จับเวลาการรัน function (วินาที)"""
    start = time.time()
    result = func()
    elapsed = time.time() - start
    return result, elapsed


def run_benchmark():
    spark = create_spark()
    bench_dir = str(DATA_DIR / "benchmark")
    os.makedirs(bench_dir, exist_ok=True)

    print("=" * 70)
    print("📏 BENCHMARK: CSV vs Parquet Performance")
    print("=" * 70)

    # ────────────────────────────────────────
    # สร้าง sample data (5 ล้าน rows)
    # ────────────────────────────────────────
    N_ROWS = 5_000_000
    print(f"\n📊 สร้าง sample data: {N_ROWS:,} rows...")

    df = spark.range(0, N_ROWS).select(
        F.col("id").alias("userId"),
        (F.rand() * 60000).cast("int").alias("movieId"),
        (F.rand() * 4 + 1).cast("float").alias("rating"),
        F.current_timestamp().alias("timestamp"),
        F.concat(F.lit("movie_title_"), F.col("id").cast("string")).alias("title"),
        F.lit("Action|Drama|Comedy").alias("genres"),
    ).cache()

    df.count()  # trigger cache
    print(f"   ✅ Data created: {N_ROWS:,} rows, {len(df.columns)} columns")

    # ╔═══════════════════════════════════════╗
    # ║  TEST 1: WRITE SPEED                 ║
    # ╚═══════════════════════════════════════╝
    csv_path = os.path.join(bench_dir, "test_data.csv")
    parquet_path = os.path.join(bench_dir, "test_data.parquet")
    parquet_snappy_path = os.path.join(bench_dir, "test_data_snappy.parquet")
    parquet_gzip_path = os.path.join(bench_dir, "test_data_gzip.parquet")

    print("\n" + "─" * 70)
    print("📝 TEST 1: WRITE SPEED (เวลาเขียน)")
    print("─" * 70)

    # CSV Write
    _, csv_write = timer(lambda: df.write.mode("overwrite").option("header", "true").csv(csv_path))
    print(f"   CSV            → {csv_write:.2f} วินาที")

    # Parquet Write (no compression)
    _, pq_write = timer(lambda: df.write.mode("overwrite").option("compression", "none").parquet(parquet_path))
    print(f"   Parquet (none)  → {pq_write:.2f} วินาที")

    # Parquet + Snappy
    _, pq_snappy = timer(lambda: df.write.mode("overwrite").option("compression", "snappy").parquet(parquet_snappy_path))
    print(f"   Parquet (snappy)→ {pq_snappy:.2f} วินาที")

    # Parquet + GZIP
    _, pq_gzip = timer(lambda: df.write.mode("overwrite").option("compression", "gzip").parquet(parquet_gzip_path))
    print(f"   Parquet (gzip)  → {pq_gzip:.2f} วินาที")

    # ╔═══════════════════════════════════════╗
    # ║  TEST 2: FILE SIZE                   ║
    # ╚═══════════════════════════════════════╝
    print("\n" + "─" * 70)
    print("💾 TEST 2: FILE SIZE (ขนาดไฟล์)")
    print("─" * 70)

    csv_size = get_dir_size_mb(csv_path)
    pq_size = get_dir_size_mb(parquet_path)
    pq_snappy_size = get_dir_size_mb(parquet_snappy_path)
    pq_gzip_size = get_dir_size_mb(parquet_gzip_path)

    print(f"   CSV              → {csv_size:.1f} MB")
    print(f"   Parquet (none)   → {pq_size:.1f} MB  ({(1-pq_size/csv_size)*100:.0f}% smaller)")
    print(f"   Parquet (snappy) → {pq_snappy_size:.1f} MB  ({(1-pq_snappy_size/csv_size)*100:.0f}% smaller)")
    print(f"   Parquet (gzip)   → {pq_gzip_size:.1f} MB  ({(1-pq_gzip_size/csv_size)*100:.0f}% smaller)")

    # ╔═══════════════════════════════════════╗
    # ║  TEST 3: READ SPEED                  ║
    # ╚═══════════════════════════════════════╝
    print("\n" + "─" * 70)
    print("📖 TEST 3: READ SPEED (เวลาอ่าน)")
    print("─" * 70)

    # CSV Read
    _, csv_read = timer(lambda: spark.read.option("header","true").option("inferSchema","true").csv(csv_path).count())
    print(f"   CSV              → {csv_read:.2f} วินาที")

    # Parquet Read
    _, pq_read = timer(lambda: spark.read.parquet(parquet_snappy_path).count())
    print(f"   Parquet (snappy) → {pq_read:.2f} วินาที  ({csv_read/pq_read:.1f}x faster)")

    # ╔═══════════════════════════════════════╗
    # ║  TEST 4: QUERY SPEED                 ║
    # ╚═══════════════════════════════════════╝
    print("\n" + "─" * 70)
    print("🔍 TEST 4: QUERY SPEED (เวลา query)")
    print("   Query: SELECT AVG(rating), COUNT(*) WHERE movieId < 1000 GROUP BY movieId")
    print("─" * 70)

    query_csv = lambda: (spark.read.option("header","true").option("inferSchema","true").csv(csv_path)
                         .filter(F.col("movieId") < 1000)
                         .groupBy("movieId").agg(F.avg("rating"), F.count("*"))
                         .count())

    query_pq = lambda: (spark.read.parquet(parquet_snappy_path)
                        .filter(F.col("movieId") < 1000)
                        .groupBy("movieId").agg(F.avg("rating"), F.count("*"))
                        .count())

    _, csv_query = timer(query_csv)
    _, pq_query = timer(query_pq)

    print(f"   CSV              → {csv_query:.2f} วินาที")
    print(f"   Parquet (snappy) → {pq_query:.2f} วินาที  ({csv_query/pq_query:.1f}x faster)")

    # ╔═══════════════════════════════════════╗
    # ║  TEST 5: COLUMN PRUNING              ║
    # ╚═══════════════════════════════════════╝
    print("\n" + "─" * 70)
    print("✂️ TEST 5: COLUMN PRUNING (อ่านเฉพาะบาง column)")
    print("   Query: SELECT rating FROM table")
    print("─" * 70)

    _, csv_col = timer(lambda: spark.read.option("header","true").option("inferSchema","true").csv(csv_path).select("rating").count())
    _, pq_col = timer(lambda: spark.read.parquet(parquet_snappy_path).select("rating").count())

    print(f"   CSV              → {csv_col:.2f} วินาที (ต้องอ่านทุก column)")
    print(f"   Parquet (snappy) → {pq_col:.2f} วินาที  ({csv_col/pq_col:.1f}x faster, อ่านเฉพาะ rating)")

    # ╔═══════════════════════════════════════╗
    # ║  SUMMARY TABLE                       ║
    # ╚═══════════════════════════════════════╝
    print("\n" + "=" * 70)
    print("📊 SUMMARY: CSV vs Parquet ({:,} rows)".format(N_ROWS))
    print("=" * 70)
    print(f"{'Metric':<25} {'CSV':>12} {'Parquet':>12} {'Improvement':>15}")
    print("-" * 70)
    print(f"{'File Size (MB)':<25} {csv_size:>12.1f} {pq_snappy_size:>12.1f} {(1-pq_snappy_size/csv_size)*100:>14.0f}%")
    print(f"{'Write Time (s)':<25} {csv_write:>12.2f} {pq_snappy:>12.2f} {csv_write/pq_snappy:>13.1f}x")
    print(f"{'Read Time (s)':<25} {csv_read:>12.2f} {pq_read:>12.2f} {csv_read/pq_read:>13.1f}x")
    print(f"{'Query Time (s)':<25} {csv_query:>12.2f} {pq_query:>12.2f} {csv_query/pq_query:>13.1f}x")
    print(f"{'Column Select (s)':<25} {csv_col:>12.2f} {pq_col:>12.2f} {csv_col/pq_col:>13.1f}x")
    print("=" * 70)

    # Cleanup
    spark.stop()
    shutil.rmtree(bench_dir, ignore_errors=True)
    print("\n🧹 Benchmark data cleaned up.")


if __name__ == "__main__":
    run_benchmark()
