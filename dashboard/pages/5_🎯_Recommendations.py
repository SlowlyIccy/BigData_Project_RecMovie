from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd
import streamlit as st


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
PROCESSED_DIR = DATA_DIR / "processed"


st.set_page_config(page_title="แนะนำหนัง", page_icon="🎯", layout="wide")


def find_file(candidates: list[str]) -> Path | None:
    for candidate in candidates:
        path = PROJECT_ROOT / candidate
        if path.exists():
            return path

    names = {Path(candidate).name.lower() for candidate in candidates}
    ignored = {".git", ".venv", "venv", "__pycache__", "airflow_home"}
    for path in PROJECT_ROOT.rglob("*"):
        if path.is_file() and path.name.lower() in names:
            if ignored.intersection({part.lower() for part in path.parts}):
                continue
            return path
    return None


def read_table(path: Path | None) -> pd.DataFrame:
    if path is None:
        return pd.DataFrame()
    if path.suffix.lower() == ".parquet":
        return pd.read_parquet(path)
    return pd.read_csv(path)


def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    clean = df.copy()
    clean.columns = [str(col).strip().lower().replace(" ", "_") for col in clean.columns]
    return clean


@st.cache_data(show_spinner=False)
def load_data() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    ratings_path = find_file(
        [
            "data/processed/ratings.parquet",
            "data/raw/movielens/ratings.csv",
            "data/ratings.csv",
            "ratings.csv",
        ]
    )
    movies_path = find_file(
        [
            "data/processed/movies.parquet",
            "data/raw/movielens/movies.csv",
            "data/movies.csv",
            "movies.csv",
        ]
    )
    recommendations_path = find_file(
        [
            "data/processed/recommendations.csv",
            "data/processed/recommendations.parquet",
            "recommendations.csv",
        ]
    )

    ratings = normalize_columns(read_table(ratings_path))
    movies = normalize_columns(read_table(movies_path))
    recommendations = normalize_columns(read_table(recommendations_path))
    return ratings, movies, recommendations


def first_existing(df: pd.DataFrame, names: list[str]) -> str | None:
    for name in names:
        if name in df.columns:
            return name
    return None


def safe_float(value: Any, default: float = 0.0) -> float:
    try:
        if pd.isna(value):
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def safe_int(value: Any, default: int = 0) -> int:
    try:
        if pd.isna(value):
            return default
        return int(float(value))
    except (TypeError, ValueError):
        return default


def clean_text(value: Any, fallback: str = "Unknown") -> str:
    if pd.isna(value):
        return fallback
    text = str(value).strip()
    if not text or text.lower() in {"nan", "none", "null"}:
        return fallback
    return text


def build_recommendations_for_user(
    user_id: int,
    ratings: pd.DataFrame,
    movies: pd.DataFrame,
    existing_recommendations: pd.DataFrame,
    top_n: int = 10,
) -> pd.DataFrame:
    user_col = first_existing(ratings, ["userid", "user_id"])
    movie_col = first_existing(ratings, ["movieid", "movie_id"])
    rating_col = first_existing(ratings, ["rating", "score"])
    movie_id_col = first_existing(movies, ["movieid", "movie_id"])
    title_col = first_existing(movies, ["title", "name"])
    genre_col = first_existing(movies, ["genres", "genre"])

    if not existing_recommendations.empty and first_existing(existing_recommendations, ["userid", "user_id"]):
        rec_user_col = first_existing(existing_recommendations, ["userid", "user_id"])
        rows = existing_recommendations[existing_recommendations[rec_user_col] == user_id].copy()
        if not rows.empty:
            return rows.head(top_n)

    if not all([user_col, movie_col, rating_col, movie_id_col, title_col]):
        return pd.DataFrame()

    clean_ratings = ratings.dropna(subset=[user_col, movie_col, rating_col]).copy()
    clean_movies = movies.dropna(subset=[movie_id_col, title_col]).copy()
    watched = set(clean_ratings.loc[clean_ratings[user_col] == user_id, movie_col])

    movie_stats = (
        clean_ratings.groupby(movie_col)
        .agg(avg_rating=(rating_col, "mean"), rating_count=(rating_col, "size"))
        .reset_index()
        .rename(columns={movie_col: "movie_id"})
    )
    catalog = clean_movies.rename(columns={movie_id_col: "movie_id", title_col: "title"}).merge(
        movie_stats,
        on="movie_id",
        how="inner",
    )
    if genre_col and genre_col in catalog.columns:
        catalog = catalog.rename(columns={genre_col: "genres"})
    else:
        catalog["genres"] = "Unknown"

    catalog = catalog[~catalog["movie_id"].isin(watched)].copy()
    catalog = catalog.dropna(subset=["title", "avg_rating"])
    catalog["rating_count"] = catalog["rating_count"].fillna(0).astype(int)
    catalog["recommend_score"] = catalog["avg_rating"] * catalog["rating_count"].clip(lower=1).pow(0.25)
    return (
        catalog.sort_values(["recommend_score", "avg_rating", "rating_count"], ascending=False)
        .head(top_n)
        .reset_index(drop=True)
    )


def get_user_ids(ratings: pd.DataFrame) -> list[int]:
    user_col = first_existing(ratings, ["userid", "user_id"])
    if not user_col:
        return []
    ids = pd.to_numeric(ratings[user_col], errors="coerce").dropna().astype(int).unique()
    return sorted(ids.tolist())


def user_profile(user_id: int, ratings: pd.DataFrame) -> dict[str, Any]:
    user_col = first_existing(ratings, ["userid", "user_id"])
    rating_col = first_existing(ratings, ["rating", "score"])
    if not user_col or not rating_col:
        return {"rating_count": 0, "avg_rating": 0.0}
    rows = ratings[ratings[user_col] == user_id]
    return {
        "rating_count": int(len(rows)),
        "avg_rating": safe_float(rows[rating_col].mean()) if len(rows) else 0.0,
    }


ratings_df, movies_df, saved_recommendations_df = load_data()
user_ids = get_user_ids(ratings_df)

st.title("🎯 ระบบแนะนำหนัง")
st.caption("เลือกผู้ใช้ แล้วระบบจะแนะนำหนังจากพฤติกรรมการให้คะแนนและความนิยมของหนัง")

if not user_ids:
    st.error("ไม่พบข้อมูล user ratings กรุณาตรวจสอบไฟล์ ratings.csv หรือรัน pipeline อีกครั้ง")
    st.stop()

top_area_left, top_area_right = st.columns([1, 2])
with top_area_left:
    selected_user = st.selectbox("🔍 เลือก User ID", user_ids, index=0)
    top_n = st.slider("จำนวนหนังที่แนะนำ", min_value=5, max_value=20, value=10, step=5)

profile = user_profile(int(selected_user), ratings_df)
recommendations = build_recommendations_for_user(
    int(selected_user),
    ratings_df,
    movies_df,
    saved_recommendations_df,
    top_n=top_n,
)

with top_area_right:
    metric1, metric2, metric3 = st.columns(3)
    metric1.metric("ผู้ใช้", f"#{int(selected_user)}")
    metric2.metric("เคยให้คะแนน", f"{profile['rating_count']:,} เรื่อง")
    metric3.metric("คะแนนเฉลี่ย", f"{profile['avg_rating']:.2f}")
    st.info(
        "วิธีอ่านผล: ระบบตัดหนังที่ผู้ใช้เคยดูแล้วออก จากนั้นเรียงหนังที่น่าจะเหมาะจากคะแนนเฉลี่ยและจำนวน rating ของหนัง"
    )

st.divider()

if recommendations.empty:
    st.warning("ยังสร้าง recommendation ไม่ได้ เพราะข้อมูล movies/ratings ไม่ครบ")
    st.stop()

title_col = first_existing(recommendations, ["title", "movie_title", "name"])
genre_col = first_existing(recommendations, ["genres", "genre"])
avg_col = first_existing(recommendations, ["avg_rating", "average_rating", "rating"])
count_col = first_existing(recommendations, ["rating_count", "count"])
score_col = first_existing(recommendations, ["recommend_score", "score", "prediction", "predicted_rating"])

valid_rows = recommendations.copy()
if title_col:
    valid_rows = valid_rows[valid_rows[title_col].notna()]
    valid_rows = valid_rows[~valid_rows[title_col].astype(str).str.lower().isin(["nan", "none", "null", ""])]

st.subheader(f"Top {min(top_n, len(valid_rows))} หนังที่แนะนำสำหรับ User #{int(selected_user)}")

for rank, (_, row) in enumerate(valid_rows.head(top_n).iterrows(), start=1):
    title = clean_text(row.get(title_col), "Unknown title") if title_col else "Unknown title"
    genres = clean_text(row.get(genre_col), "Unknown genre") if genre_col else "Unknown genre"
    avg_rating = safe_float(row.get(avg_col), 0.0) if avg_col else 0.0
    rating_count = safe_int(row.get(count_col), 0) if count_col else 0
    score = safe_float(row.get(score_col), avg_rating) if score_col else avg_rating

    with st.container(border=True):
        left, right = st.columns([5, 1])
        with left:
            st.markdown(f"### #{rank} {title}")
            st.caption(f"Genre: {genres}")
            info1, info2, info3 = st.columns(3)
            info1.metric("คะแนนเฉลี่ย", f"{avg_rating:.2f}")
            info2.metric("จำนวนรีวิว", f"{rating_count:,}")
            info3.metric("คะแนนแนะนำ", f"{score:.2f}")
        with right:
            st.markdown(f"## ⭐ {score:.1f}")

with st.expander("ดูข้อมูลหนังแนะนำแบบตาราง"):
    display_cols = [col for col in [title_col, genre_col, avg_col, count_col, score_col] if col]
    st.dataframe(valid_rows[display_cols].head(top_n), use_container_width=True, hide_index=True)
