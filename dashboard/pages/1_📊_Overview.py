"""
📊 Overview Page — ภาพรวม Dataset
แสดง KPI metrics, rating distribution, dataset stats
"""
import streamlit as st
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from dashboard.utils.data_loader import load_fact_ratings, load_dim_movies, load_users, get_data_status
from dashboard.utils.charts import histogram, donut_chart, bar_chart, COLORS

st.set_page_config(page_title="📊 ภาพรวมข้อมูล", page_icon="📊", layout="wide")

st.markdown("# 📊 ภาพรวมระบบ")
st.markdown("""
> 🎬 **หน้านี้แสดงภาพรวมของข้อมูลทั้งหมด** ในระบบแนะนำหนัง
> เช่น จำนวนหนัง, จำนวนผู้ใช้, การกระจายของคะแนน ฯลฯ
""")
st.markdown("---")

# ตรวจสอบว่ามีข้อมูลหรือยัง
status = get_data_status()
if not any(status.values()):
    st.warning("⚠️ ยังไม่มีข้อมูลใน Gold Layer — กรุณารัน Pipeline ก่อน!")
    st.info("```bash\npython src/pipeline.py\n```")
    st.stop()

# Load data
ratings = load_fact_ratings()
movies = load_dim_movies()
users = load_users()

# ──── KPI Cards ────
st.subheader("📌 ตัวเลขสำคัญ")
col1, col2, col3, col4, col5 = st.columns(5)
col1.metric("📊 จำนวน Ratings", f"{len(ratings):,}")
col2.metric("🎬 จำนวนหนัง", f"{len(movies):,}")
col3.metric("👤 จำนวนผู้ใช้", f"{len(users):,}")
col4.metric("⭐ คะแนนเฉลี่ย", f"{ratings['rating'].mean():.2f}" if len(ratings) > 0 else "N/A")
col5.metric("📅 ช่วงเวลา",
    f"{ratings['rating_date'].min()}" if len(ratings) > 0 else "N/A"
)

st.markdown("---")

# ──── Charts ────
col_left, col_right = st.columns(2)

with col_left:
    st.subheader("📈 การกระจายของคะแนน")
    st.caption("แสดงว่าผู้ใช้มักให้คะแนนเท่าไหร่มากที่สุด")
    if len(ratings) > 0:
        fig = histogram(ratings, "rating", "จำนวน Ratings ตามคะแนน", nbins=10)
        st.plotly_chart(fig, use_container_width=True)

with col_right:
    st.subheader("👥 กลุ่มผู้ใช้")
    st.caption("แบ่งผู้ใช้เป็น 4 กลุ่มตามจำนวนหนังที่ดู: Power, Active, Regular, Casual")
    if len(users) > 0:
        segment_counts = users["user_segment"].value_counts().reset_index()
        segment_counts.columns = ["segment", "count"]
        fig = donut_chart(segment_counts, "segment", "count", "สัดส่วน User Segments")
        st.plotly_chart(fig, use_container_width=True)

# ──── Data Source Summary ────
st.markdown("---")
st.subheader("📦 แหล่งข้อมูล")
st.caption("ข้อมูลมาจาก dataset ไหนบ้าง และมีจำนวนเท่าไหร่")

if len(ratings) > 0:
    source_counts = ratings["source"].value_counts().reset_index()
    source_counts.columns = ["source", "count"]
    fig = bar_chart(source_counts, "source", "count", "จำนวน Ratings ตาม Source")
    st.plotly_chart(fig, use_container_width=True)

# ──── Data Status ────
st.markdown("---")
st.subheader("🔍 สถานะ Pipeline")
st.caption("แสดงว่า Pipeline ประมวลผลข้อมูลครบทุกขั้นตอนหรือยัง")
for name, exists in status.items():
    icon = "✅" if exists else "❌"
    st.markdown(f"  {icon}  **{name}**")
