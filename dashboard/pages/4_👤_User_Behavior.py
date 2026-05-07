"""
👤 พฤติกรรมผู้ใช้ — User Behavior Page
แสดง user segments, activity patterns, rating behavior
ใช้ Radar Chart + Box Plot เพื่อให้อ่านค่าง่ายขึ้น
"""
import streamlit as st
import pandas as pd
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from dashboard.utils.data_loader import load_users, load_fact_ratings
from dashboard.utils.charts import donut_chart, histogram, bar_chart, radar_chart, box_chart

st.set_page_config(page_title="👤 พฤติกรรมผู้ใช้", page_icon="👤", layout="wide")

st.markdown("# 👤 วิเคราะห์พฤติกรรมผู้ใช้")
st.markdown("""
> 📊 **สำรวจรูปแบบการให้คะแนนของผู้ใช้** แบ่งกลุ่มตามความถี่ในการรีวิว
> และดูรูปแบบกิจกรรมตามวันในสัปดาห์
""")
st.markdown("---")

users = load_users()
ratings = load_fact_ratings()

if len(users) == 0:
    st.warning("⚠️ ยังไม่มีข้อมูลผู้ใช้ — กรุณารัน Pipeline ก่อน!")
    st.stop()

# ──── ตัวเลขกลุ่มผู้ใช้ ────
segments = users["user_segment"].value_counts()

SEGMENT_NAMES = {
    "power_user": "⚡ ผู้ใช้ขั้นเทพ",
    "active_user": "🔥 ผู้ใช้กระตือรือร้น",
    "regular_user": "👤 ผู้ใช้ทั่วไป",
    "casual_user": "👻 ผู้ใช้ขาจร",
}

col1, col2, col3, col4 = st.columns(4)
col1.metric(SEGMENT_NAMES.get("power_user", "⚡ Power"), f"{segments.get('power_user', 0):,}")
col2.metric(SEGMENT_NAMES.get("active_user", "🔥 Active"), f"{segments.get('active_user', 0):,}")
col3.metric(SEGMENT_NAMES.get("regular_user", "👤 Regular"), f"{segments.get('regular_user', 0):,}")
col4.metric(SEGMENT_NAMES.get("casual_user", "👻 Casual"), f"{segments.get('casual_user', 0):,}")

st.markdown("---")

# ──── กราฟกลุ่มผู้ใช้ + Box Plot ────
col_left, col_right = st.columns(2)

with col_left:
    st.subheader("📊 สัดส่วนกลุ่มผู้ใช้")
    st.caption("แบ่งผู้ใช้เป็น 4 กลุ่มตามจำนวนหนังที่ดู: ขั้นเทพ, กระตือรือร้น, ทั่วไป, ขาจร")
    seg_df = segments.reset_index()
    seg_df.columns = ["segment", "count"]
    fig = donut_chart(seg_df, "segment", "count", "สัดส่วนกลุ่มผู้ใช้")
    st.plotly_chart(fig, use_container_width=True)

with col_right:
    st.subheader("📦 การกระจายคะแนนเฉลี่ยแยกตามกลุ่ม")
    st.caption("Box Plot แสดงการกระจายของคะแนนเฉลี่ยในแต่ละกลุ่มผู้ใช้ — เปรียบเทียบง่ายกว่า histogram")
    fig = box_chart(users, "user_segment", "avg_rating", "คะแนนเฉลี่ยตามกลุ่มผู้ใช้")
    st.plotly_chart(fig, use_container_width=True)

st.markdown("---")

# ──── Histogram: การกระจายจำนวนรีวิวต่อผู้ใช้ ────
st.subheader("📈 การกระจายจำนวนรีวิวต่อผู้ใช้")
st.caption("ดูว่าผู้ใช้ส่วนใหญ่ให้คะแนนกี่เรื่อง — ค่าสูง = ผู้ใช้ที่ Active มาก")
fig = histogram(users, "total_ratings", "จำนวน Ratings ต่อผู้ใช้", nbins=50)
st.plotly_chart(fig, use_container_width=True)

# ──── Radar Chart: กิจกรรมตามวันในสัปดาห์ ────
if len(ratings) > 0 and "rating_dayofweek" in ratings.columns:
    st.markdown("---")
    st.subheader("📅 รูปแบบกิจกรรมตามวันในสัปดาห์")
    st.caption("Radar Chart แสดงรูปแบบการให้คะแนนในแต่ละวัน — ดูรูปทรงเพื่อเข้าใจ pattern ได้ง่ายกว่ากราฟแท่ง")

    day_names_map = {1: "อาทิตย์", 2: "จันทร์", 3: "อังคาร", 4: "พุธ", 5: "พฤหัสบดี", 6: "ศุกร์", 7: "เสาร์"}
    day_activity = ratings["rating_dayofweek"].value_counts().sort_index()

    categories = [day_names_map.get(d, str(d)) for d in day_activity.index]
    values = day_activity.values.tolist()

    fig = radar_chart(categories, values, "จำนวน Ratings ตามวันในสัปดาห์")
    st.plotly_chart(fig, use_container_width=True)

# ──── ตาราง: ผู้ใช้ที่ Active ที่สุด ────
st.markdown("---")
st.subheader("🏆 20 อันดับผู้ใช้ที่ให้คะแนนมากที่สุด")
st.caption("แสดงผู้ใช้ที่มีกิจกรรมมากที่สุดในระบบ")
top_users = users.nlargest(20, "total_ratings")
display_cols = ["userId", "total_ratings", "avg_rating", "unique_movies_rated", "user_segment", "active_days"]
available = [c for c in display_cols if c in top_users.columns]
st.dataframe(top_users[available].reset_index(drop=True), use_container_width=True)
