"""
🎬 ระบบแนะนำภาพยนตร์ — Movie Recommendation Dashboard
Single-page dashboard: ทุกหน้าอยู่ในไฟล์เดียว ไม่ redirect
"""
import streamlit as st
import pandas as pd
import plotly.express as px


_original_px_bar = px.bar


def _bar_or_genre_year_stacked_area(data_frame=None, *args, **kwargs):
    """Render genre-by-year as grouped columns to compare each genre across years."""
    x_col = kwargs.get("x")
    y_col = kwargs.get("y")
    color_col = kwargs.get("color")
    if (
        data_frame is not None
        and x_col in {"year", "ปี"}
        and y_col in {"count", "จำนวนหนัง"}
        and color_col in {"genre", "แนวหนัง"}
        and hasattr(data_frame, "columns")
        and x_col in data_frame.columns
        and y_col in data_frame.columns
        and color_col in data_frame.columns
    ):
        chart_df = (
            data_frame.groupby([x_col, color_col], as_index=False)[y_col]
            .sum()
            .sort_values([x_col, color_col])
        )
        years = sorted(chart_df[x_col].dropna().unique().tolist())
        default_years = years[-5:] if len(years) > 5 else years
        selected_years = st.multiselect(
            "เลือกปีที่ต้องการเปรียบเทียบ",
            years,
            default=default_years,
            key="genre_year_compare_filter",
        )
        if not selected_years:
            selected_years = default_years

        filtered_df = chart_df[chart_df[x_col].isin(selected_years)].copy()
        top_genres = (
            filtered_df.groupby(color_col)[y_col]
            .sum()
            .sort_values(ascending=False)
            .head(8)
            .index
        )
        filtered_df = filtered_df[filtered_df[color_col].isin(top_genres)]
        fig = _original_px_bar(
            filtered_df,
            x=color_col,
            y=y_col,
            color=x_col,
            barmode="group",
            text=y_col,
            labels={color_col: "แนวหนัง", y_col: "จำนวนหนัง", x_col: "ปี"},
            title="เปรียบเทียบจำนวนหนังแต่ละแนวตามปี",
            color_discrete_sequence=["#ff9f43", "#6c63ff", "#15c8e8", "#70e6ae", "#ff4fa3", "#ffe66d"],
        )
        fig.update_layout(
            margin=dict(l=20, r=20, t=60, b=20),
            xaxis_title="แนวหนัง",
            yaxis_title="จำนวนหนัง",
            legend_title_text="ปี",
        )
        fig.update_traces(textposition="outside", cliponaxis=False)
        return fig
    return _original_px_bar(data_frame, *args, **kwargs)


px.bar = _bar_or_genre_year_stacked_area
import plotly.graph_objects as go
import numpy as np
import os, sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from config.paths import DATA_DIR

st.set_page_config(page_title="🎬 ระบบแนะนำภาพยนตร์", page_icon="🎬", layout="wide")

# ── CSS ──
st.markdown("""
<style>
.stApp { background: linear-gradient(135deg, #0f0c29 0%, #302b63 50%, #24243e 100%); }
[data-testid="stSidebar"] { background: rgba(15,12,41,0.95); border-right: 1px solid rgba(255,255,255,0.1); }
.kpi-card {
    background: rgba(255,255,255,0.05); backdrop-filter: blur(10px);
    border: 1px solid rgba(255,255,255,0.1); border-radius: 16px;
    padding: 20px; text-align: center; margin: 4px 0;
}
.kpi-value {
    font-size: 2.2rem; font-weight: 700;
    background: linear-gradient(135deg, #6c63ff, #f857a6);
    -webkit-background-clip: text; -webkit-text-fill-color: transparent;
}
.kpi-label { font-size: 0.85rem; color: rgba(255,255,255,0.6); margin-top: 6px; }
</style>
""", unsafe_allow_html=True)

COLORS = ["#29B6F6","#66BB6A","#FFA726","#EF5350","#AB47BC","#26A69A","#FFCA28","#78909C"]
GRAD = ["#29B6F6","#26A69A","#FFA726"]
LAYOUT = dict(paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
              font=dict(color="#fff"),
              xaxis=dict(gridcolor="rgba(255,255,255,0.1)"),
              yaxis=dict(gridcolor="rgba(255,255,255,0.1)"))

# ── DATA ──
@st.cache_data(ttl=3600)
def load_data():
    gold, silver = DATA_DIR / "gold", DATA_DIR / "silver"
    data = {}
    for key, path in [("movies", gold/"dim_movies"), ("ratings", gold/"fact_ratings"),
                       ("users", silver/"users"), ("recs", gold/"recommendations")]:
        data[key] = pd.read_parquet(str(path)) if os.path.exists(str(path)) else _demo(key)
    return data

def _demo(key):
    np.random.seed(42)
    if key == "movies":
        titles = ["The Shawshank Redemption","The Godfather","The Dark Knight","Pulp Fiction",
                  "Schindler's List","The Lord of the Rings","Fight Club","Forrest Gump",
                  "Inception","The Matrix","Goodfellas","Interstellar","Silence of the Lambs",
                  "Se7en","The Green Mile","The Prestige","Memento","Gladiator",
                  "The Departed","Whiplash","Django Unchained","The Lion King","Toy Story",
                  "WALL-E","Up","Finding Nemo","Coco","Inside Out","Ratatouille","Monsters Inc",
                  "Spirited Away","Princess Mononoke","My Neighbor Totoro","Howl's Moving Castle",
                  "Akira","Ghost in the Shell","Your Name","Weathering with You",
                  "Parasite","Oldboy","Train to Busan","The Handmaiden",
                  "Amélie","Cinema Paradiso","Life Is Beautiful","City of God",
                  "Pan's Labyrinth","The Intouchables","Crouching Tiger","Hero"]
        genres_list = ["Action","Comedy","Drama","Sci-Fi","Animation","Thriller","Romance","Horror"]
        n = len(titles)
        return pd.DataFrame({
            "movieId": range(1,n+1), "title": titles,
            "year": np.random.randint(1990,2024,n),
            "genres_string": ["|".join(np.random.choice(genres_list, np.random.randint(1,4), replace=False)) for _ in range(n)],
            "avg_rating": np.round(np.random.uniform(3.0,5.0,n),2),
            "rating_count": np.random.randint(100,50000,n),
            "weighted_score": np.round(np.random.uniform(3.0,4.8,n),2),
            "overall_rank": range(1,n+1),
        })
    elif key == "ratings":
        n = 50000
        return pd.DataFrame({
            "userId": np.random.randint(1,1000,n), "movieId": np.random.randint(1,50,n),
            "rating": np.random.choice([1.0,1.5,2.0,2.5,3.0,3.5,4.0,4.5,5.0],n),
            "rating_year": np.random.randint(2010,2024,n),
            "rating_month": np.random.randint(1,13,n),
            "rating_dayofweek": np.random.randint(1,8,n),
            "rating_category": np.random.choice(["positive","neutral","negative"],n,p=[0.5,0.3,0.2]),
            "source": np.random.choice(["movielens","netflix"],n,p=[0.7,0.3]),
        })
    elif key == "users":
        n = 1000
        return pd.DataFrame({
            "userId": range(1,n+1),
            "total_ratings": np.random.randint(1,800,n),
            "avg_rating": np.round(np.random.uniform(1.5,5.0,n),2),
            "unique_movies_rated": np.random.randint(1,500,n),
            "user_segment": np.random.choice(["power_user","active_user","regular_user","casual_user"],n,p=[0.05,0.15,0.35,0.45]),
            "active_days": np.random.randint(1,3000,n),
        })
    else:
        rows = []
        for uid in range(1,201):
            for rank, mid in enumerate(np.random.choice(range(1,51),10,replace=False),1):
                rows.append({"userId":uid,"rank":rank,"movieId":mid,"predicted_rating":round(np.random.uniform(3.5,5.0),2)})
        return pd.DataFrame(rows)

data = load_data()

# ── SIDEBAR ──
with st.sidebar:
    st.markdown("## 🎬 ระบบแนะนำภาพยนตร์")
    st.markdown("---")
    page = st.radio("📄 เลือกหน้า", [
        "🏠 ภาพรวม",
        "🏆 หนังยอดนิยม",
        "🎭 วิเคราะห์แนวหนัง",
        "👤 พฤติกรรมผู้ใช้",
        "🎯 แนะนำหนัง",
        "📊 Benchmark",
    ])
    st.markdown("---")
    st.caption("เทคโนโลยี: PySpark + Airflow + Streamlit")
    gold_exists = os.path.exists(str(DATA_DIR / "gold" / "dim_movies"))
    if gold_exists:
        st.success("✅ ใช้ข้อมูลจริง (Gold Layer)")
    else:
        st.warning("⚠️ ใช้ Demo Data")

# ══════════════════════════════════════
#  ภาพรวม
# ══════════════════════════════════════
if page == "🏠 ภาพรวม":
    st.markdown("# 🎬 ระบบแนะนำภาพยนตร์")
    st.markdown("### Big Data Pipeline — PySpark + ALS Collaborative Filtering")
    st.markdown("---")
    movies, ratings, users = data["movies"], data["ratings"], data["users"]

    c1,c2,c3,c4 = st.columns(4)
    for col,val,label in [
        (c1,f"{len(ratings):,}","📊 จำนวน Ratings"),
        (c2,f"{len(movies):,}","🎬 จำนวนหนัง"),
        (c3,f"{len(users):,}","👤 จำนวนผู้ใช้"),
        (c4,f"{ratings['rating'].mean():.2f}" if len(ratings)>0 else "N/A","⭐ คะแนนเฉลี่ย"),
    ]:
        col.markdown(f'<div class="kpi-card"><div class="kpi-value">{val}</div><div class="kpi-label">{label}</div></div>', unsafe_allow_html=True)

    st.markdown("---")
    st.markdown("### ✅ สถานะ Dataset และ Pipeline")
    s1,s2,s3 = st.columns(3)
    s1.metric("ขนาด Dataset","19.45 GB")
    s2.metric("ชั้นข้อมูล","Gold พร้อมใช้")
    s3.metric("การจัดการ","Airflow DAG")

    st.markdown("### 📋 สถาปัตยกรรม Pipeline")
    st.code("Kaggle CSV/TXT → Bronze (Raw) → Silver (Clean) → Gold (Analytics) → Streamlit\n                       ↑                                    ↓\n                  Airflow DAG                           ALS Model (MLlib)")

# ══════════════════════════════════════
#  หนังยอดนิยม
# ══════════════════════════════════════
elif page == "🏆 หนังยอดนิยม":
    st.markdown("# 🏆 หนังยอดนิยม")
    st.markdown("> จัดอันดับหนังที่ดีที่สุดโดยใช้ Weighted Score")
    st.markdown("---")
    movies = data["movies"].copy()

    # สร้างรายการ genre
    all_genres = set()
    gcol = "genres_string" if "genres_string" in movies.columns else ("genres" if "genres" in movies.columns else None)
    if gcol:
        for g in movies[gcol].dropna():
            if isinstance(g, list): all_genres.update(g)
            elif isinstance(g, str): all_genres.update(g.split("|"))
    all_genres = sorted([g.strip() for g in all_genres if g.strip() and g.strip() != "(no genres listed)"])

    # ตัวกรอง
    st.subheader("🔧 ตัวกรอง")
    c1,c2 = st.columns(2)
    top_n = c1.slider("📊 จำนวนหนังที่แสดง", 10, 100, 30)
    min_rat = c2.number_input("⭐ จำนวน Ratings ขั้นต่ำ", value=50, step=10)
    c3,c4 = st.columns(2)
    yr_min = int(movies["year"].min()) if movies["year"].notna().any() else 1900
    yr_max = int(movies["year"].max()) if movies["year"].notna().any() else 2024
    year_range = c3.slider("📅 ช่วงปี", yr_min, yr_max, (1990, yr_max))
    selected_genres = c4.multiselect("🎭 หมวดหมู่หนัง", all_genres, default=[], help="ไม่เลือก = แสดงทุกหมวด")

    # Filter
    filtered = movies[(movies["rating_count"]>=min_rat) & (movies["year"]>=year_range[0]) & (movies["year"]<=year_range[1])]
    if selected_genres and gcol:
        def has_g(row):
            v = row.get(gcol,"")
            if isinstance(v,list): return any(g in selected_genres for g in v)
            elif isinstance(v,str): return any(g.strip() in selected_genres for g in v.split("|"))
            return False
        filtered = filtered[filtered.apply(has_g, axis=1)]

    filtered = filtered.nlargest(top_n, "weighted_score")
    filtered = filtered.drop_duplicates(subset="title", keep="first")

    st.markdown("---")
    st.subheader(f"🏆 {len(filtered)} อันดับหนังคะแนนสูงสุด")

    if len(filtered) == 0:
        st.info("ไม่พบหนังที่ตรงเงื่อนไข ลองปรับตัวกรองใหม่")
    else:
        # เรียงจากมากไปน้อย (มากสุดอยู่บนสุดใน horizontal bar)
        plot_df = filtered.sort_values("weighted_score", ascending=True)
        fig = px.bar(plot_df, x="weighted_score", y="title", orientation="h",
                     color="weighted_score", color_continuous_scale=GRAD,
                     title=f"Top {len(filtered)} หนังคะแนนสูงสุด")
        fig.update_layout(**LAYOUT, height=max(500, len(filtered)*22), yaxis_title="",
                          xaxis_title="Weighted Score", bargap=0.15)
        fig.update_traces(hovertemplate="%{y}: %{x:.2f}<extra></extra>")
        st.plotly_chart(fig, use_container_width=True)

        # ตาราง
        st.subheader("📋 ตารางอันดับ")
        show = [c for c in ["overall_rank","title","year","weighted_score","avg_rating","rating_count"] if c in filtered.columns]
        st.dataframe(filtered[show].sort_values("weighted_score", ascending=False).reset_index(drop=True),
                     use_container_width=True, height=400)

# ══════════════════════════════════════
#  วิเคราะห์แนวหนัง
# ══════════════════════════════════════
elif page == "🎭 วิเคราะห์แนวหนัง":
    st.markdown("# 🎭 วิเคราะห์แนวหนัง")
    st.markdown("> สำรวจว่าแนวหนังไหนได้รับความนิยมมากที่สุด")
    st.markdown("---")
    movies = data["movies"].copy()

    # Explode genres — แยกหมวดหมู่ที่ติดกัน (เช่น "Action|Comedy") ออกเป็นแถวละหมวด
    gcol = "genres" if "genres" in movies.columns else ("genres_string" if "genres_string" in movies.columns else None)
    if gcol:
        # แปลงทุกค่าเป็น string ก่อน แล้ว split ด้วย |
        def split_genres(val):
            if isinstance(val, list):
                # ถ้าเป็น list อยู่แล้ว ก็ split แต่ละ element อีกรอบ
                result = []
                for item in val:
                    result.extend(str(item).split("|"))
                return result
            elif isinstance(val, str):
                return val.split("|")
            return []
        movies["genre_list"] = movies[gcol].apply(split_genres)
        exploded = movies.explode("genre_list").rename(columns={"genre_list": "genre"})
        exploded["genre"] = exploded["genre"].str.strip()
        exploded = exploded[exploded["genre"] != ""]
        exploded = exploded[exploded["genre"] != "(no genres listed)"]

        # จำนวนหนังตามแนว — เรียงมากไปน้อย
        genre_counts = exploded["genre"].value_counts().reset_index()
        genre_counts.columns = ["genre","count"]
        genre_counts = genre_counts.head(15)

        c1,c2 = st.columns(2)
        with c1:
            st.subheader("📊 จำนวนหนังตามแนว")
            fig = px.bar(genre_counts.sort_values("count", ascending=True), x="count", y="genre",
                         orientation="h", color="count", color_continuous_scale=GRAD,
                         text="count")
            fig.update_layout(**LAYOUT, height=450, yaxis_title="")
            fig.update_traces(textposition="outside")
            st.plotly_chart(fig, use_container_width=True)

        with c2:
            st.subheader("🍩 สัดส่วนแนวหนัง")
            fig = px.pie(genre_counts, names="genre", values="count", hole=0.5,
                         color_discrete_sequence=COLORS)
            fig.update_layout(paper_bgcolor="rgba(0,0,0,0)", font=dict(color="#fff"))
            fig.update_traces(textposition="inside", textinfo="percent+label", textfont_size=11)
            st.plotly_chart(fig, use_container_width=True)

        # คะแนนเฉลี่ยตามแนว — เรียงมากไปน้อย
        st.markdown("---")
        st.subheader("⭐ คะแนนเฉลี่ยตามแนวหนัง")
        st.caption("เรียงจากคะแนนสูงสุดอยู่บนสุด")
        if "avg_rating" in exploded.columns:
            genre_avg = exploded.groupby("genre")["avg_rating"].mean().reset_index()
            genre_avg = genre_avg.sort_values("avg_rating", ascending=True).tail(15)
            fig = px.bar(genre_avg, x="avg_rating", y="genre", orientation="h",
                         color="avg_rating", color_continuous_scale=GRAD, text="avg_rating")
            fig.update_layout(**LAYOUT, height=450, yaxis_title="", xaxis_title="คะแนนเฉลี่ย")
            fig.update_traces(texttemplate="%{text:.2f}", textposition="outside")
            st.plotly_chart(fig, use_container_width=True)

        # เปรียบเทียบหมวดหมู่หนังตามปี
        if "year" in exploded.columns:
            st.markdown("---")
            st.subheader("📅 เปรียบเทียบจำนวนหนังแต่ละหมวดหมู่ตามปี")
            st.caption("เลือกปีจาก dropdown แล้วดูว่าปีนั้นมีหนังหมวดไหนเยอะสุด")

            all_years = sorted(exploded["year"].dropna().unique().astype(int))
            selected_year = st.selectbox("🗓️ เลือกปี", all_years, index=len(all_years)-1)

            trend = exploded[exploded["year"] == selected_year]
            trend_counts = trend["genre"].value_counts().reset_index()
            trend_counts.columns = ["หมวดหมู่", "จำนวนหนัง"]
            trend_counts = trend_counts.sort_values("จำนวนหนัง", ascending=True)

            fig = px.bar(trend_counts, x="จำนวนหนัง", y="หมวดหมู่",
                         orientation="h", color="จำนวนหนัง", color_continuous_scale=GRAD,
                         title=f"จำนวนหนังแต่ละหมวดหมู่ ปี {selected_year}")
            fig.update_layout(**LAYOUT, height=max(350, len(trend_counts)*28),
                              yaxis_title="", xaxis_title="จำนวนหนัง")
            fig.update_traces(hovertemplate="%{y}: %{x} เรื่อง<extra></extra>")
            st.plotly_chart(fig, use_container_width=True)
    else:
        st.warning("ไม่พบข้อมูลแนวหนัง")

# ══════════════════════════════════════
#  พฤติกรรมผู้ใช้
# ══════════════════════════════════════
elif page == "👤 พฤติกรรมผู้ใช้":
    st.markdown("# 👤 วิเคราะห์พฤติกรรมผู้ใช้")
    st.markdown("> สำรวจรูปแบบการให้คะแนนและกลุ่มผู้ใช้")
    st.markdown("---")
    users, ratings = data["users"], data["ratings"]

    # KPIs
    segs = users["user_segment"].value_counts()
    c1,c2,c3,c4 = st.columns(4)
    c1.metric("⚡ ผู้ใช้ขั้นเทพ", f"{segs.get('power_user',0):,}")
    c2.metric("🔥 กระตือรือร้น", f"{segs.get('active_user',0):,}")
    c3.metric("👤 ทั่วไป", f"{segs.get('regular_user',0):,}")
    c4.metric("👻 ขาจร", f"{segs.get('casual_user',0):,}")

    st.markdown("---")
    c1,c2 = st.columns(2)

    # สัดส่วนกลุ่มผู้ใช้ (Donut)
    with c1:
        st.subheader("📊 สัดส่วนกลุ่มผู้ใช้")
        seg_df = segs.reset_index(); seg_df.columns = ["segment","count"]
        fig = px.pie(seg_df, names="segment", values="count", hole=0.5,
                     color_discrete_sequence=COLORS, title="สัดส่วนกลุ่มผู้ใช้")
        fig.update_layout(paper_bgcolor="rgba(0,0,0,0)", font=dict(color="#fff"))
        fig.update_traces(textposition="inside", textinfo="percent+label")
        st.plotly_chart(fig, use_container_width=True)

    # คะแนนเฉลี่ยแยกตามกลุ่ม (Bar Chart แทน Box Plot)
    with c2:
        st.subheader("⭐ คะแนนเฉลี่ยแยกตามกลุ่ม")
        st.caption("แต่ละแท่ง = คะแนนเฉลี่ยของกลุ่มนั้น")
        seg_avg = users.groupby("user_segment")["avg_rating"].mean().reset_index()
        seg_avg.columns = ["กลุ่ม","คะแนนเฉลี่ย"]
        seg_avg = seg_avg.sort_values("คะแนนเฉลี่ย", ascending=True)
        fig = px.bar(seg_avg, x="คะแนนเฉลี่ย", y="กลุ่ม", orientation="h",
                     color="คะแนนเฉลี่ย", color_continuous_scale=GRAD, text="คะแนนเฉลี่ย")
        fig.update_layout(**LAYOUT, height=300, yaxis_title="")
        fig.update_traces(texttemplate="%{text:.2f}", textposition="outside")
        st.plotly_chart(fig, use_container_width=True)

    # กิจกรรมตามวันในสัปดาห์ (Bar Chart + value labels แทน Radar)
    if len(ratings) > 0 and "rating_dayofweek" in ratings.columns:
        st.markdown("---")
        st.subheader("📅 กิจกรรมการให้คะแนนตามวันในสัปดาห์")
        st.caption("แท่งสูง = มีคนให้คะแนนเยอะในวันนั้น")
        day_map = {1:"อาทิตย์",2:"จันทร์",3:"อังคาร",4:"พุธ",5:"พฤหัสบดี",6:"ศุกร์",7:"เสาร์"}
        dow = ratings["rating_dayofweek"].value_counts().sort_index().reset_index()
        dow.columns = ["day","count"]
        dow["day_name"] = dow["day"].map(day_map)
        fig = px.bar(dow, x="day_name", y="count", color="count", color_continuous_scale=GRAD,
                     text="count", title="จำนวน Ratings ตามวัน")
        fig.update_layout(**LAYOUT, height=400, xaxis_title="วัน", yaxis_title="จำนวน")
        fig.update_traces(textposition="outside")
        st.plotly_chart(fig, use_container_width=True)

    # Top users
    st.markdown("---")
    st.subheader("🏆 20 อันดับผู้ใช้ที่ให้คะแนนมากที่สุด")
    top = users.nlargest(20, "total_ratings")
    cols = [c for c in ["userId","total_ratings","avg_rating","unique_movies_rated","user_segment"] if c in top.columns]
    st.dataframe(top[cols].reset_index(drop=True), use_container_width=True)

# ══════════════════════════════════════
#  แนะนำหนัง
# ══════════════════════════════════════
elif page == "🎯 แนะนำหนัง":
    st.markdown("# 🎯 ระบบแนะนำหนัง")
    st.markdown("> เลือก User เพื่อดูหนังที่ระบบแนะนำ (ALS Collaborative Filtering)")
    st.markdown("---")
    recs, movies, users = data["recs"], data["movies"], data["users"]

    user_ids = sorted(recs["userId"].unique())
    c1,c2 = st.columns([1,2])
    sel_user = c1.selectbox("🔍 เลือก User ID", user_ids)
    uinfo = users[users["userId"]==sel_user]
    if len(uinfo) > 0:
        u = uinfo.iloc[0]
        c2.markdown(f"**User #{sel_user}** — 🎬 {u.get('unique_movies_rated','?')} เรื่อง | ⭐ {u.get('avg_rating','?')} | 🏷️ {u.get('user_segment','?')}")

    st.markdown("---")
    user_recs = recs[recs["userId"]==sel_user].sort_values("rank")
    merge_cols = [c for c in ["movieId","title","year","avg_rating","rating_count","genres_string"] if c in movies.columns]
    user_recs = user_recs.merge(movies[merge_cols], on="movieId", how="left")
    user_recs = user_recs[user_recs["title"].notna()]

    st.subheader(f"🎬 Top {len(user_recs)} หนังแนะนำสำหรับ User #{sel_user}")

    # แสดงเป็นการ์ดสวยๆ
    for _, r in user_recs.iterrows():
        title = r.get("title","?")
        pred = r.get("predicted_rating",0) or 0
        genres = r.get("genres_string","") or ""
        avg = r.get("avg_rating",0) or 0
        cnt = int(r.get("rating_count",0) or 0)
        year = r.get("year","")
        rank = int(r["rank"])
        st.markdown(f"""
        <div style="background:rgba(108,99,255,0.1); border:1px solid rgba(108,99,255,0.3);
                    border-radius:12px; padding:14px; margin:8px 0; display:flex; align-items:center;">
            <div style="font-size:1.6rem; font-weight:700; color:#6c63ff; min-width:50px; text-align:center;">#{rank}</div>
            <div style="flex:1; margin-left:14px;">
                <div style="font-size:1.05rem; font-weight:600; color:#fff;">{title} ({year})</div>
                <div style="font-size:0.8rem; color:rgba(255,255,255,0.5); margin-top:2px;">
                    🎭 {genres} &nbsp;|&nbsp; ⭐ เฉลี่ย: {avg:.1f} &nbsp;|&nbsp; 📊 {cnt:,} ratings
                </div>
            </div>
            <div style="font-size:1.2rem; font-weight:600; color:#f857a6; min-width:80px; text-align:right;">
                ⭐ {pred:.1f}
            </div>
        </div>""", unsafe_allow_html=True)

    if len(user_recs) > 0:
        st.markdown("---")
        st.subheader("📊 คะแนนทำนาย")
        plot_recs = user_recs.sort_values("predicted_rating", ascending=True)
        fig = px.bar(plot_recs, x="predicted_rating", y="title", orientation="h",
                     color="predicted_rating", color_continuous_scale=GRAD)
        fig.update_layout(**LAYOUT, height=max(300, len(user_recs)*40), yaxis_title="",
                          bargap=0.3)
        fig.update_traces(texttemplate="%{x:.2f}", textposition="inside", textfont_size=11)
        st.plotly_chart(fig, use_container_width=True)

# ══════════════════════════════════════
#  Benchmark
# ══════════════════════════════════════
elif page == "📊 Benchmark":
    import json
    from pathlib import Path
    PROJECT_ROOT = Path(__file__).resolve().parents[1]
    REPORTS_DIR = PROJECT_ROOT / "reports"
    BENCHMARK_PATH = REPORTS_DIR / "benchmark_results.csv"
    METADATA_PATH = REPORTS_DIR / "pipeline_metadata.json"

    st.markdown("# 📊 ผลทดสอบ Pipeline Benchmark")
    st.markdown("> แสดงขนาดข้อมูลจริง + benchmark แบบ sample")
    st.markdown("---")

    if not BENCHMARK_PATH.exists():
        st.warning("ยังไม่พบผล benchmark กรุณารัน Airflow DAG หรือ `python src/benchmark.py`")
        st.stop()

    bdf = pd.read_csv(BENCHMARK_PATH)
    if "source_size_mb" not in bdf.columns:
        bdf["source_size_mb"] = bdf.get("csv_size_mb", 0)
    if "sample_rows" not in bdf.columns:
        bdf["sample_rows"] = bdf.get("rows", 0)
    if "source_format" not in bdf.columns:
        bdf["source_format"] = "csv"

    def fmt_size(mb):
        return f"{mb/1024:,.2f} GB" if mb >= 1024 else f"{mb:,.2f} MB"
    def safe_sp(a, b):
        return a / b if b > 0 else 0

    bdf["read_speedup"] = bdf.apply(lambda r: safe_sp(float(r["csv_read_seconds"]), float(r["parquet_read_seconds"])), axis=1)
    bdf["analysis_speedup"] = bdf.apply(lambda r: safe_sp(float(r["csv_groupby_seconds"]), float(r["parquet_groupby_seconds"])), axis=1)
    bdf["dataset_label"] = bdf["dataset"].str.replace("_"," ").str.replace("-"," ").str.title()

    total_src = float(bdf["source_size_mb"].sum())
    total_rows = int(bdf["sample_rows"].sum())
    total_pq = float(bdf["parquet_size_mb"].sum())
    r_sp = safe_sp(float(bdf["csv_read_seconds"].sum()), float(bdf["parquet_read_seconds"].sum()))
    a_sp = safe_sp(float(bdf["csv_groupby_seconds"].sum()), float(bdf["parquet_groupby_seconds"].sum()))

    m1,m2,m3,m4 = st.columns(4)
    m1.metric("ขนาดข้อมูลต้นทาง", fmt_size(total_src))
    m2.metric("จำนวน Dataset", f"{len(bdf):,}")
    m3.metric("จำนวนแถว Benchmark", f"{total_rows:,}")
    m4.metric("ความเร็วอ่าน", f"{r_sp:,.2f}x")

    meta = {}
    if METADATA_PATH.exists():
        meta = json.loads(METADATA_PATH.read_text(encoding="utf-8"))
    sample_per = int(meta.get("sample_rows_per_large_file", bdf["sample_rows"].max()))

    st.info(f"โปรเจคนี้มีข้อมูลจริงประมาณ {fmt_size(total_src)}. Pipeline ใช้ sample ไม่เกิน {sample_per:,} rows ต่อ dataset แล้วสร้าง Parquet sample สำหรับเปรียบเทียบ")

    tab1, tab2, tab3 = st.tabs(["สรุปสำหรับพรีเซนต์", "กราฟเปรียบเทียบ", "ตารางละเอียด"])

    with tab1:
        st.subheader("คำตอบสั้นสำหรับอาจารย์")
        l,r = st.columns(2)
        l.metric("ขนาดข้อมูลจริง", fmt_size(total_src))
        l.metric("ขนาด Parquet sample", fmt_size(total_pq))
        l.metric("จำนวน dataset", f"{len(bdf):,}")
        r.metric("sample rows ที่ benchmark", f"{total_rows:,}")
        r.metric("อ่านเร็วขึ้น", f"{r_sp:,.2f}x")
        r.metric("วิเคราะห์เร็วขึ้น", f"{a_sp:,.2f}x")

    with tab2:
        chart_df = bdf.sort_values("source_size_mb", ascending=True).tail(15)
        st.subheader("ขนาดข้อมูลจริง Top 15")
        fig = px.bar(chart_df, x="source_size_mb", y="dataset_label", orientation="h",
                     color="source_size_mb", color_continuous_scale=GRAD, text="source_size_mb")
        fig.update_layout(**LAYOUT, height=450, yaxis_title="", xaxis_title="MB")
        fig.update_traces(texttemplate="%{text:,.1f}", textposition="outside")
        st.plotly_chart(fig, use_container_width=True)

        cl,cr = st.columns(2)
        with cl:
            st.subheader("เวลาอ่าน sample")
            fig = px.bar(chart_df, x="dataset_label", y=["csv_read_seconds","parquet_read_seconds"],
                         barmode="group", color_discrete_sequence=["#f857a6","#6c63ff"])
            fig.update_layout(**LAYOUT, height=350, xaxis_title="", legend_title="")
            st.plotly_chart(fig, use_container_width=True)
        with cr:
            st.subheader("เวลาวิเคราะห์ sample")
            fig = px.bar(chart_df, x="dataset_label", y=["csv_groupby_seconds","parquet_groupby_seconds"],
                         barmode="group", color_discrete_sequence=["#f857a6","#6c63ff"])
            fig.update_layout(**LAYOUT, height=350, xaxis_title="", legend_title="")
            st.plotly_chart(fig, use_container_width=True)

    with tab3:
        st.subheader("ตารางละเอียด")
        vis = [c for c in ["dataset","source_format","source_size_mb","sample_rows","columns",
               "parquet_size_mb","csv_read_seconds","parquet_read_seconds",
               "csv_groupby_seconds","parquet_groupby_seconds"] if c in bdf.columns]
        st.dataframe(bdf[vis], use_container_width=True, hide_index=True)
