"""
============================================================
📥 DOWNLOAD REAL DATA FROM KAGGLE
============================================================
ดาวน์โหลด dataset จริงจาก Kaggle สำหรับ Big Data Pipeline
รวม ~10-15 GB

วิธีเตรียม Kaggle API:
  1. ไปที่ https://www.kaggle.com/settings → API → Create New Token
  2. จะได้ไฟล์ kaggle.json
  3. วางไว้ที่ C:\\Users\\<ชื่อ>\\.kaggle\\kaggle.json

วิธีรัน:
  pip install kaggle
  python download_kaggle_data.py
============================================================
"""
import os
import sys
import subprocess
import zipfile
import shutil

# ──── Paths ────
BASE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE, "data")
RAW_DIR = os.path.join(DATA_DIR, "raw")
RAW_ML = os.path.join(RAW_DIR, "movielens")
RAW_TMDB = os.path.join(RAW_DIR, "tmdb")
RAW_NETFLIX = os.path.join(RAW_DIR, "netflix")
RAW_AMAZON = os.path.join(RAW_DIR, "amazon")
DOWNLOAD_DIR = os.path.join(DATA_DIR, "downloads")

# สร้างโฟลเดอร์ทั้งหมด
for d in [RAW_ML, RAW_TMDB, RAW_NETFLIX, RAW_AMAZON, DOWNLOAD_DIR]:
    os.makedirs(d, exist_ok=True)


def check_kaggle():
    """เช็คว่า Kaggle API พร้อมใช้งาน"""
    try:
        import kaggle
        print("✅ Kaggle API installed")
        return True
    except ImportError:
        print("❌ Kaggle not installed!")
        print("   รัน: pip install kaggle")
        return False
    except Exception as e:
        if "Could not find kaggle.json" in str(e):
            print("❌ Kaggle API key not found!")
            print("   1. ไปที่ https://www.kaggle.com/settings")
            print("   2. กด API → Create New Token")
            print("   3. วาง kaggle.json ที่ C:\\Users\\<ชื่อ>\\.kaggle\\kaggle.json")
            return False
        raise


def download_dataset(dataset_id, output_dir, display_name):
    """ดาวน์โหลด dataset จาก Kaggle"""
    print(f"\n{'='*60}")
    print(f"📥 Downloading: {display_name}")
    print(f"   Dataset: {dataset_id}")
    print(f"   Output:  {output_dir}")
    print(f"{'='*60}")

    # ดาวน์โหลดไปที่โฟลเดอร์ชั่วคราว
    temp_dir = os.path.join(DOWNLOAD_DIR, dataset_id.replace("/", "_"))
    os.makedirs(temp_dir, exist_ok=True)

    try:
        cmd = f'kaggle datasets download -d {dataset_id} -p "{temp_dir}" --unzip'
        print(f"   🔄 Running: {cmd}")
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True)

        if result.returncode != 0:
            print(f"   ❌ Error: {result.stderr}")
            # ลอง Competition download (สำหรับ Netflix)
            if "netflix" in dataset_id.lower():
                cmd = f'kaggle competitions download -c netflix-prize-data -p "{temp_dir}" --force'
                print(f"   🔄 Retry as competition: {cmd}")
                result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
            if result.returncode != 0:
                print(f"   ❌ Failed: {result.stderr}")
                return False

        # ย้ายไฟล์ไปที่ output directory
        for f in os.listdir(temp_dir):
            src = os.path.join(temp_dir, f)
            dst = os.path.join(output_dir, f)

            # ถ้าเป็น zip ให้ unzip
            if f.endswith('.zip'):
                print(f"   📦 Extracting: {f}")
                with zipfile.ZipFile(src, 'r') as z:
                    z.extractall(output_dir)
                os.remove(src)
            else:
                shutil.move(src, dst)

        # แสดงไฟล์ที่ได้
        files = os.listdir(output_dir)
        total_size = sum(
            os.path.getsize(os.path.join(output_dir, f))
            for f in files if os.path.isfile(os.path.join(output_dir, f))
        )
        print(f"   ✅ Downloaded! {len(files)} files, {total_size/1024/1024:.1f} MB")
        for f in files[:10]:
            fpath = os.path.join(output_dir, f)
            if os.path.isfile(fpath):
                size = os.path.getsize(fpath) / 1024 / 1024
                print(f"      📄 {f} ({size:.1f} MB)")

        return True

    except Exception as e:
        print(f"   ❌ Error: {e}")
        return False


def show_summary():
    """แสดงสรุปขนาดข้อมูลทั้งหมด"""
    print("\n" + "=" * 60)
    print("📊 DATA SUMMARY")
    print("=" * 60)

    total = 0
    for name in ["movielens", "tmdb", "netflix", "amazon"]:
        path = os.path.join(RAW_DIR, name)
        if os.path.exists(path):
            size = 0
            for dirpath, _, filenames in os.walk(path):
                for f in filenames:
                    size += os.path.getsize(os.path.join(dirpath, f))
            size_mb = size / 1024 / 1024
            size_gb = size / 1024 / 1024 / 1024
            total += size
            icon = "✅" if size > 0 else "❌"
            print(f"   {icon} {name:15s} → {size_mb:>10,.1f} MB ({size_gb:.2f} GB)")
        else:
            print(f"   ❌ {name:15s} → not found")

    total_gb = total / 1024 / 1024 / 1024
    print(f"\n   📦 TOTAL RAW DATA: {total_gb:.2f} GB")

    if total_gb < 10:
        print(f"   ⚠️ ยังไม่ถึง 10 GB (ขาดอีก {10 - total_gb:.1f} GB)")
        print(f"   💡 Pipeline จะสร้าง Bronze/Silver/Gold เพิ่มอีก ~2-3x")
        print(f"   💡 รวมทั้ง project จะได้ ~{total_gb * 3:.1f} GB")
    else:
        print(f"   🎉 ข้อมูลเกิน 10 GB แล้ว!")


def main():
    print("=" * 60)
    print("📥 KAGGLE DATA DOWNLOADER")
    print("   Movie Recommendation Big Data Pipeline")
    print("=" * 60)

    # เช็ค Kaggle API
    if not check_kaggle():
        print("\n" + "=" * 60)
        print("📌 วิธีตั้งค่า Kaggle API:")
        print("=" * 60)
        print("1. pip install kaggle")
        print("2. ไปที่ https://www.kaggle.com/settings")
        print("3. กด API section → Create New Token")
        print("4. จะได้ไฟล์ kaggle.json")
        print("5. วางไว้ที่:")
        kaggle_dir = os.path.join(os.path.expanduser("~"), ".kaggle")
        print(f"   {kaggle_dir}\\kaggle.json")
        print("6. รัน python download_kaggle_data.py อีกครั้ง")
        return

    # ╔══════════════════════════════════════════╗
    # ║  DATASET 1: MovieLens 25M (~1 GB)       ║
    # ╚══════════════════════════════════════════╝
    if not os.path.exists(os.path.join(RAW_ML, "ratings.csv")):
        download_dataset(
            "grouplens/movielens-25m-dataset",
            RAW_ML,
            "MovieLens 25M (25 million ratings)"
        )
        # MovieLens อาจมี subfolder — ย้ายไฟล์ขึ้นมา
        for sub in os.listdir(RAW_ML):
            subpath = os.path.join(RAW_ML, sub)
            if os.path.isdir(subpath):
                for f in os.listdir(subpath):
                    shutil.move(os.path.join(subpath, f), os.path.join(RAW_ML, f))
                os.rmdir(subpath)
    else:
        print(f"\n✅ MovieLens already exists: {RAW_ML}")

    # ╔══════════════════════════════════════════╗
    # ║  DATASET 2: TMDB Movies (~6 MB)         ║
    # ╚══════════════════════════════════════════╝
    if not os.path.exists(os.path.join(RAW_TMDB, "tmdb_movies.csv")):
        download_dataset(
            "tmdb/tmdb-movie-metadata",
            RAW_TMDB,
            "TMDB 5000 Movie Metadata"
        )
        # Rename ถ้าชื่อไฟล์ต่างจากที่ pipeline คาด
        for f in os.listdir(RAW_TMDB):
            if "movie" in f.lower() and f.endswith(".csv") and f != "tmdb_movies.csv":
                old = os.path.join(RAW_TMDB, f)
                new = os.path.join(RAW_TMDB, "tmdb_movies.csv")
                if not os.path.exists(new):
                    os.rename(old, new)
                    print(f"   📝 Renamed: {f} → tmdb_movies.csv")
    else:
        print(f"\n✅ TMDB already exists: {RAW_TMDB}")

    # ╔══════════════════════════════════════════╗
    # ║  DATASET 3: Netflix Prize (~2 GB)       ║
    # ╚══════════════════════════════════════════╝
    if not os.path.exists(os.path.join(RAW_NETFLIX, "combined_data_1.txt")):
        success = download_dataset(
            "netflix-inc/netflix-prize-data",
            RAW_NETFLIX,
            "Netflix Prize (100M ratings)"
        )
        if not success:
            print("   ⚠️ Netflix Prize อาจต้อง accept rules บน Kaggle ก่อน")
            print("   📌 ไปที่: https://www.kaggle.com/datasets/netflix-inc/netflix-prize-data")
            print("   📌 กด 'Download' เพื่อ accept แล้วรัน script นี้อีกครั้ง")
    else:
        print(f"\n✅ Netflix already exists: {RAW_NETFLIX}")

    # ╔══════════════════════════════════════════╗
    # ║  DATASET 4: Amazon Movie Reviews (~8 GB)║
    # ║  เพิ่มให้ครบ 10-15 GB                     ║
    # ╚══════════════════════════════════════════╝
    if not os.listdir(RAW_AMAZON):
        print(f"\n{'='*60}")
        print("📥 Downloading: Amazon Movie Reviews (~8 GB)")
        print("   เพิ่มให้ data ครบ 10-15 GB")
        print(f"{'='*60}")

        success = download_dataset(
            "cynthiarempel/amazon-us-customer-reviews-dataset",
            RAW_AMAZON,
            "Amazon US Customer Reviews (Video/Movies)"
        )

        if not success:
            # ลอง dataset อื่น
            download_dataset(
                "lakshmi25npathi/imdb-dataset-of-50k-movie-reviews",
                RAW_AMAZON,
                "IMDB 50K Reviews (fallback)"
            )
    else:
        print(f"\n✅ Amazon already exists: {RAW_AMAZON}")

    # ╔══════════════════════════════════════════╗
    # ║  SUMMARY                                ║
    # ╚══════════════════════════════════════════╝
    show_summary()

    print("\n" + "=" * 60)
    print("🚀 NEXT STEPS:")
    print("=" * 60)
    print("1. รัน Pipeline:     python src/pipeline.py")
    print("2. รัน Benchmark:    python src/benchmark.py")
    print("3. เปิด Dashboard:   streamlit run dashboard/app.py")
    print("=" * 60)


if __name__ == "__main__":
    main()
