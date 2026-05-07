"""
Path constants สำหรับ Movie Recommendation Pipeline
กำหนด path ของ Bronze / Silver / Gold layers ทั้งหมด
"""
import os
from pathlib import Path

# ──────────────────────────────────────────────
# Base paths
# ──────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"

# ──────────────────────────────────────────────
# Bronze Layer (Raw Data)
# ──────────────────────────────────────────────
RAW_DIR = DATA_DIR / "raw"
RAW_MOVIELENS = RAW_DIR / "movielens"
RAW_TMDB = RAW_DIR / "tmdb"
RAW_NETFLIX = RAW_DIR / "netflix"
RAW_AMAZON = RAW_DIR / "amazon"

# ──────────────────────────────────────────────
# Silver Layer (Cleaned Parquet)
# ──────────────────────────────────────────────
SILVER_DIR = DATA_DIR / "silver"
SILVER_RATINGS = SILVER_DIR / "ratings"
SILVER_MOVIES = SILVER_DIR / "movies"
SILVER_USERS = SILVER_DIR / "users"

# ──────────────────────────────────────────────
# Gold Layer (Analytics-Ready Parquet)
# ──────────────────────────────────────────────
GOLD_DIR = DATA_DIR / "gold"
GOLD_FACT_RATINGS = GOLD_DIR / "fact_ratings"
GOLD_DIM_MOVIES = GOLD_DIR / "dim_movies"
GOLD_AGG_MOVIE_STATS = GOLD_DIR / "agg_movie_stats"
GOLD_AGG_GENRE_TRENDS = GOLD_DIR / "agg_genre_trends"
GOLD_RECOMMENDATIONS = GOLD_DIR / "recommendations"

# ──────────────────────────────────────────────
# Model artifacts
# ──────────────────────────────────────────────
MODEL_DIR = PROJECT_ROOT / "models"
ALS_MODEL_PATH = MODEL_DIR / "als_model"


def ensure_directories():
    """สร้างโฟลเดอร์ทั้งหมดถ้ายังไม่มี"""
    dirs = [
        RAW_MOVIELENS, RAW_TMDB, RAW_NETFLIX, RAW_AMAZON,
        SILVER_RATINGS, SILVER_MOVIES, SILVER_USERS,
        GOLD_FACT_RATINGS, GOLD_DIM_MOVIES, GOLD_AGG_MOVIE_STATS,
        GOLD_AGG_GENRE_TRENDS, GOLD_RECOMMENDATIONS,
        MODEL_DIR,
    ]
    for d in dirs:
        d.mkdir(parents=True, exist_ok=True)


if __name__ == "__main__":
    ensure_directories()
    print("✅ All directories created successfully!")
    for name, path in [
        ("PROJECT_ROOT", PROJECT_ROOT),
        ("RAW_MOVIELENS", RAW_MOVIELENS),
        ("SILVER_RATINGS", SILVER_RATINGS),
        ("GOLD_FACT_RATINGS", GOLD_FACT_RATINGS),
    ]:
        print(f"  {name}: {path}")
