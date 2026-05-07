"""
🎬 หนังยอดนิยม — Top Movies Page
แสดง ranking, bar chart, detailed table
พร้อม filter ช่วงปี + หมวดหมู่หนัง (genre)
"""
import streamlit as st
import pandas as pd
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from dashboard.utils.data_loader import load_dim_movies
from dashboard.utils.charts import bar_chart, scatter_chart

st.set_page_config(page_title="🎬 หนังยอดนิยม", page_icon="🎬", layout="wide")

st.markdown("# 🏆 หนังยอดนิยม")
st.markdown("""
> 🎬 **จัดอันดับหนังที่ดีที่สุด** โดยใช้ Weighted Score (คำนวณจากคะแนนเฉลี่ย × จำนวนผู้ให้คะแนน)
> 
> 📌 **วิธีใช้:** ปรับตัวกรองด้านล่างเพื่อเลือกจำนวน, ช่วงปี, จำนวน ratings ขั้นต่ำ หรือ หมวดหมู่หนัง
""")
st.markdown("---")

# Load data
movies = load_dim_movies()

if len(movies) == 0:
    st.warning("⚠️ ยังไม่มีข้อมูล — กรุณารัน Pipeline ก่อน: `python src/pipeline.py`")
    st.stop()

# ──── สร้างรายการ genre ทั้งหมด ────
all_genres = set()
genre_col = None
if "genres" in movies.columns:
    genre_col = "genres"
    for g in movies["genres"].dropna():
        if isinstance(g, list):
            all_genres.update(g)
        elif isinstance(g, str):
            all_genres.update(g.split("|"))
elif "genres_string" in movies.columns:
    genre_col = "genres_string"
    for g in movies["genres_string"].dropna():
        if isinstance(g, str):
            all_genres.update(g.split("|"))

all_genres = sorted([g.strip() for g in all_genres if g.strip() and g.strip() != "(no genres listed)"])

# ──── ตัวกรอง ────
st.subheader("🔧 ตัวกรอง")
col1, col2 = st.columns(2)
with col1:
    top_n = st.slider("📊 จำนวนหนังที่แสดง", 10, 100, 30, help="เลือกว่าอยากเห็น Top กี่เรื่อง")
with col2:
    min_ratings = st.number_input("⭐ จำนวน Ratings ขั้นต่ำ", value=50, step=10, help="กรองเฉพาะหนังที่มีคนรีวิวเยอะพอ")

col3, col4 = st.columns(2)
with col3:
    year_range = st.slider(
        "📅 ช่วงปีของหนัง",
        int(movies["year"].min()) if movies["year"].notna().any() else 1900,
        int(movies["year"].max()) if movies["year"].notna().any() else 2024,
        (1990, 2024),
        help="เลือกช่วงปีที่ต้องการดู"
    )
with col4:
    selected_genres = st.multiselect(
        "🎭 หมวดหมู่หนัง",
        options=all_genres,
        default=[],
        help="เลือกหมวดหมู่ที่ต้องการ (ไม่เลือก = แสดงทุกหมวดหมู่)"
    )

# ──── Filter ────
filtered = movies[
    (movies["rating_count"] >= min_ratings) &
    (movies["year"] >= year_range[0]) &
    (movies["year"] <= year_range[1])
]

# Filter by genre
if selected_genres and genre_col:
    def has_genre(row):
        val = row.get(genre_col, "")
        if isinstance(val, list):
            return any(g in selected_genres for g in val)
        elif isinstance(val, str):
            return any(g.strip() in selected_genres for g in val.split("|"))
        return False
    filtered = filtered[filtered.apply(has_genre, axis=1)]

filtered = filtered.nlargest(top_n, "weighted_score")

st.markdown("---")

# ──── Bar Chart: หนังคะแนนสูงสุด ────
st.subheader(f"🏆 {top_n} อันดับหนังคะแนนสูงสุด")
genre_text = f" (หมวดหมู่: {', '.join(selected_genres)})" if selected_genres else ""
st.caption(f"กราฟแท่งแสดงคะแนน Weighted Score ของแต่ละเรื่อง — ยิ่งยาว = ยิ่งดี{genre_text}")

if len(filtered) == 0:
    st.info("ไม่พบหนังที่ตรงเงื่อนไข ลองปรับตัวกรองใหม่")
else:
    fig = bar_chart(
        filtered, "title", "weighted_score",
        f"Top {top_n} หนังคะแนนสูงสุด",
        horizontal=True
    )
    fig.update_layout(height=max(400, len(filtered) * 25))
    st.plotly_chart(fig, use_container_width=True)

    # ──── Scatter: คะแนนเฉลี่ย vs จำนวนรีวิว ────
    st.subheader("📊 คะแนนเฉลี่ย vs จำนวนรีวิว")
    st.caption("จุดแต่ละจุด = 1 เรื่อง | แกน X = จำนวนรีวิว, แกน Y = คะแนนเฉลี่ย | จุดใหญ่ = มีคนรีวิวเยอะ")
    fig = scatter_chart(
        filtered, "rating_count", "avg_rating",
        "ความสัมพันธ์ระหว่างจำนวน Ratings กับคะแนนเฉลี่ย",
        size="rating_count"
    )
    st.plotly_chart(fig, use_container_width=True)

    # ──── ตารางอันดับ ────
    st.subheader("📋 ตารางอันดับทั้งหมด")
    st.caption("คลิกที่หัวคอลัมน์เพื่อเรียงลำดับ")
    display_cols = ["overall_rank", "title", "year", "weighted_score", "avg_rating", "rating_count"]
    available_cols = [c for c in display_cols if c in filtered.columns]
    st.dataframe(
        filtered[available_cols].reset_index(drop=True),
        use_container_width=True,
        height=400,
    )
