"""
🎭 Genre Analysis Page — วิเคราะห์แนวหนัง
แสดง genre distribution, trends over time, heatmap
"""
import streamlit as st
import pandas as pd
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from dashboard.utils.data_loader import load_movie_stats, load_genre_trends, load_dim_movies
from dashboard.utils.charts import donut_chart, line_chart, bar_chart, heatmap

st.set_page_config(page_title="🎭 วิเคราะห์แนวหนัง", page_icon="🎭", layout="wide")

st.markdown("# 🎭 วิเคราะห์แนวหนัง")
st.markdown("""
> 🎬 **สำรวจว่าแนวหนังไหนได้รับความนิยมมากที่สุด** คะแนนเฉลี่ยของแต่ละแนวเป็นเท่าไหร่
> และแนวโน้มเปลี่ยนไปอย่างไรตามเวลา
""")
st.markdown("---")

# Load data
movies = load_dim_movies()
genre_trends = load_genre_trends()

if len(movies) == 0:
    st.warning("⚠️ ยังไม่มีข้อมูล — กรุณารัน Pipeline ก่อน!")
    st.stop()

# ──── Genre Distribution (Donut) ────
st.subheader("📊 สัดส่วนแนวหนัง")
st.caption("แสดงว่ามีหนังแนวไหนมากที่สุด — Drama, Comedy, Action ฯลฯ")

# Explode genres
if "genres" in movies.columns:
    genre_list = movies["genres"].dropna().explode().value_counts().reset_index()
    genre_list.columns = ["genre", "count"]
    genre_list = genre_list.head(15)

    col1, col2 = st.columns(2)
    with col1:
        fig = donut_chart(genre_list, "genre", "count", "สัดส่วนแนวหนัง (Top 15)")
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        fig = bar_chart(genre_list, "genre", "count", "จำนวนหนังตามแนว")
        st.plotly_chart(fig, use_container_width=True)

# ──── Genre Trends ────
st.markdown("---")
st.subheader("📈 แนวโน้มความนิยมของแนวหนังตามเวลา")
st.caption("เลือกแนวหนังด้านล่างเพื่อเปรียบเทียบ — เส้นสูง = มีคนรีวิวเยอะในช่วงนั้น")

if len(genre_trends) > 0:
    # เลือก genres ที่จะแสดง
    available_genres = sorted(genre_trends["genre"].unique())
    selected_genres = st.multiselect(
        "เลือกแนวหนัง",
        available_genres,
        default=available_genres[:5] if len(available_genres) >= 5 else available_genres
    )

    if selected_genres:
        filtered_trends = genre_trends[genre_trends["genre"].isin(selected_genres)]
        # สร้าง year-month column
        filtered_trends = filtered_trends.copy()
        filtered_trends["period"] = (
            filtered_trends["rating_year"].astype(str) + "-" +
            filtered_trends["rating_month"].astype(str).str.zfill(2)
        )

        fig = line_chart(
            filtered_trends, "period", "rating_count",
            "จำนวน Ratings ตามเวลา", color="genre"
        )
        st.plotly_chart(fig, use_container_width=True)

        # Average rating by genre over time
        fig2 = line_chart(
            filtered_trends, "period", "avg_rating",
            "คะแนนเฉลี่ยตามเวลา", color="genre"
        )
        st.plotly_chart(fig2, use_container_width=True)
else:
    st.info("📊 ไม่มีข้อมูล genre trends — กรุณารัน build_aggregations")

# ──── Genre Average Rating ────
st.markdown("---")
st.subheader("⭐ คะแนนเฉลี่ยตามแนวหนัง")
st.caption("แนวไหนได้คะแนนสูงสุด? — เรียงจากดีที่สุด")

if "genres" in movies.columns and "avg_rating" in movies.columns:
    genre_ratings = movies.explode("genres").groupby("genres")["avg_rating"].mean().reset_index()
    genre_ratings.columns = ["genre", "avg_rating"]
    genre_ratings = genre_ratings.sort_values("avg_rating", ascending=False).head(20)

    fig = bar_chart(genre_ratings, "genre", "avg_rating", "คะแนนเฉลี่ยตามแนวหนัง")
    st.plotly_chart(fig, use_container_width=True)
