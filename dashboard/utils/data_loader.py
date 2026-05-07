"""
Dashboard Utilities — Data Loader
อ่าน Parquet จาก Gold Layer โดยใช้ pandas (ไม่ต้องมี Spark)
"""
import pandas as pd
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
from config.paths import (
    GOLD_FACT_RATINGS, GOLD_DIM_MOVIES,
    GOLD_AGG_MOVIE_STATS, GOLD_AGG_GENRE_TRENDS,
    GOLD_RECOMMENDATIONS, SILVER_USERS
)

import streamlit as st


@st.cache_data(ttl=3600)
def load_dim_movies(limit: int = None) -> pd.DataFrame:
    """โหลด dim_movies จาก Gold Layer"""
    path = str(GOLD_DIM_MOVIES)
    if not os.path.exists(path):
        return _empty_df(["movieId", "title", "year", "avg_rating", "rating_count", "weighted_score"])
    df = pd.read_parquet(path)
    if limit:
        df = df.head(limit)
    return df


@st.cache_data(ttl=3600)
def load_fact_ratings(limit: int = None) -> pd.DataFrame:
    """โหลด fact_ratings จาก Gold Layer"""
    path = str(GOLD_FACT_RATINGS)
    if not os.path.exists(path):
        return _empty_df(["userId", "movieId", "rating", "rating_date", "source"])
    df = pd.read_parquet(path)
    if limit:
        df = df.head(limit)
    return df


@st.cache_data(ttl=3600)
def load_movie_stats() -> pd.DataFrame:
    """โหลด aggregated movie stats"""
    path = str(GOLD_AGG_MOVIE_STATS)
    if not os.path.exists(path):
        return _empty_df(["movieId", "title", "genre", "avg_rating", "rating_count"])
    return pd.read_parquet(path)


@st.cache_data(ttl=3600)
def load_genre_trends() -> pd.DataFrame:
    """โหลด genre trends"""
    path = str(GOLD_AGG_GENRE_TRENDS)
    if not os.path.exists(path):
        return _empty_df(["rating_year", "rating_month", "genre", "rating_count"])
    return pd.read_parquet(path)


@st.cache_data(ttl=3600)
def load_recommendations() -> pd.DataFrame:
    """โหลด recommendations"""
    path = str(GOLD_RECOMMENDATIONS)
    if not os.path.exists(path):
        return _empty_df(["userId", "rank", "movieId", "predicted_rating"])
    return pd.read_parquet(path)


@st.cache_data(ttl=3600)
def load_users() -> pd.DataFrame:
    """โหลด user dimension"""
    path = str(SILVER_USERS)
    if not os.path.exists(path):
        return _empty_df(["userId", "total_ratings", "avg_rating", "user_segment"])
    return pd.read_parquet(path)


def _empty_df(columns: list) -> pd.DataFrame:
    """สร้าง empty DataFrame พร้อม columns"""
    return pd.DataFrame(columns=columns)


def get_data_status() -> dict:
    """ตรวจสอบว่ามีข้อมูลใน Gold Layer หรือยัง"""
    return {
        "dim_movies": os.path.exists(str(GOLD_DIM_MOVIES)),
        "fact_ratings": os.path.exists(str(GOLD_FACT_RATINGS)),
        "movie_stats": os.path.exists(str(GOLD_AGG_MOVIE_STATS)),
        "genre_trends": os.path.exists(str(GOLD_AGG_GENRE_TRENDS)),
        "recommendations": os.path.exists(str(GOLD_RECOMMENDATIONS)),
        "users": os.path.exists(str(SILVER_USERS)),
    }
