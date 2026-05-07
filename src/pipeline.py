"""
============================================================
🚀 MAIN PIPELINE RUNNER
============================================================
รัน pipeline ทั้งหมดตามลำดับ:

  ┌──────────┐    ┌──────────┐    ┌──────────────┐    ┌───────────┐
  │ Ingest   │ →  │  Clean   │ →  │  Transform   │ →  │ Dashboard │
  │ (Bronze) │    │ (Silver) │    │   (Gold)     │    │(Streamlit)│
  └──────────┘    └──────────┘    └──────────────┘    └───────────┘

วิธีใช้:
  python src/pipeline.py              ← รันทั้ง pipeline
  python src/pipeline.py ingest       ← รันเฉพาะ ingestion
  python src/pipeline.py clean        ← รันเฉพาะ cleaning
  python src/pipeline.py transform    ← รันเฉพาะ transformation
============================================================
"""
import sys
import time
import os

# ──── Fix path: เพิ่ม project root เข้า Python path ────
# ทำให้ import src.xxx ได้เมื่อรัน python src/pipeline.py
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

# ──── Fix Java 23: Security Manager ถูกลบออกแล้ว ────
os.environ["JAVA_TOOL_OPTIONS"] = "-Djava.security.manager=allow"


def run_full_pipeline():
    """รัน pipeline ทั้ง 3 ขั้นตอน"""
    start = time.time()

    print("\n" + "🔥" * 30)
    print("🎬 MOVIE RECOMMENDATION SYSTEM")
    print("   Big Data Pipeline")
    print("🔥" * 30)

    # ──── Step 1: Ingestion ────
    print("\n\n" + "▶" * 60)
    print("STEP 1/3: INGESTION (Raw → Bronze)")
    print("▶" * 60)
    from src.ingestion import run_ingestion
    run_ingestion()

    # ──── Step 2: Cleaning ────
    print("\n\n" + "▶" * 60)
    print("STEP 2/3: CLEANING (Bronze → Silver)")
    print("▶" * 60)
    from src.cleaning import run_cleaning
    run_cleaning()

    # ──── Step 3: Transformation ────
    print("\n\n" + "▶" * 60)
    print("STEP 3/3: TRANSFORMATION (Silver → Gold)")
    print("▶" * 60)
    from src.transformation import run_transformation
    run_transformation()

    # ──── Summary ────
    elapsed = time.time() - start
    minutes = int(elapsed // 60)
    seconds = int(elapsed % 60)

    print("\n\n" + "🎉" * 30)
    print("PIPELINE COMPLETE!")
    print(f"Total time: {minutes}m {seconds}s")
    print()
    print("Next step: Open Dashboard")
    print("  → streamlit run dashboard/app.py")
    print("  → http://localhost:8501")
    print("🎉" * 30)


if __name__ == "__main__":
    # รับ argument จาก command line
    if len(sys.argv) > 1:
        step = sys.argv[1].lower()

        if step == "ingest":
            from src.ingestion import run_ingestion
            run_ingestion()
        elif step == "clean":
            from src.cleaning import run_cleaning
            run_cleaning()
        elif step == "transform":
            from src.transformation import run_transformation
            run_transformation()
        else:
            print(f"❌ Unknown step: {step}")
            print("   Available: ingest, clean, transform")
    else:
        # ไม่มี argument → รันทั้งหมด
        run_full_pipeline()
