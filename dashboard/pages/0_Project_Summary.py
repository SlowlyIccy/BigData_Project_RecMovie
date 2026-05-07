from __future__ import annotations

from pathlib import Path

import pandas as pd
import streamlit as st


PROJECT_ROOT = Path(__file__).resolve().parents[2]
REPORTS_DIR = PROJECT_ROOT / "reports"
BENCHMARK_PATH = REPORTS_DIR / "benchmark_results.csv"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"


st.set_page_config(page_title="สรุปโปรเจค", page_icon="📌", layout="wide")


def format_mb(value: float) -> str:
    return f"{value:,.2f} MB"


st.title("📌 สรุปโปรเจค Final Project")
st.caption("หน้าเริ่มต้นสำหรับอธิบายภาพรวมโปรเจค, pipeline, dashboard และ benchmark")

pipeline_done = BENCHMARK_PATH.exists()
parquet_files = sorted(PROCESSED_DIR.glob("*.parquet"))

if pipeline_done:
    benchmark_df = pd.read_csv(BENCHMARK_PATH)
    total_rows = int(benchmark_df.get("sample_rows", benchmark_df["rows"]).sum())
    source_size = float(benchmark_df.get("source_size_mb", benchmark_df["csv_size_mb"]).sum())
    parquet_size = float(benchmark_df["parquet_size_mb"].sum())
    saved_percent = ((source_size - parquet_size) / source_size * 100) if source_size else 0
else:
    benchmark_df = pd.DataFrame()
    total_rows = 0
    source_size = 0
    parquet_size = 0
    saved_percent = 0

col1, col2, col3, col4 = st.columns(4)
col1.metric("สถานะ Pipeline", "พร้อม" if pipeline_done else "ยังไม่รัน")
col2.metric("จำนวนแถว Benchmark", f"{total_rows:,}")
col3.metric("ไฟล์ Parquet", f"{len(parquet_files):,}")
col4.metric("ขนาดข้อมูลต้นทาง", format_mb(source_size) if source_size < 1024 else f"{source_size / 1024:,.2f} GB")

st.info(
    "ใช้หน้านี้ตอนเริ่ม demo: อธิบายว่าโปรเจคมี Airflow สำหรับ pipeline, Streamlit สำหรับ dashboard, "
    "และมี benchmark เพื่อพิสูจน์ว่า Parquet เหมาะกับงานวิเคราะห์มากกว่า CSV"
)

tab1, tab2, tab3, tab4 = st.tabs(["ภาพรวม", "Pipeline", "Dashboard", "Checklist ส่งงาน"])

with tab1:
    st.subheader("เป้าหมายของโปรเจค")
    st.markdown(
        """
        โปรเจคนี้สร้างระบบวิเคราะห์ข้อมูลภาพยนตร์/รีวิวและพฤติกรรมผู้ใช้ ตั้งแต่การเตรียมข้อมูล
        ไปจนถึง dashboard และระบบแนะนำหนัง โดยมีข้อมูล raw ขนาดใหญ่ระดับหลายสิบ GB,
        workflow ที่รันซ้ำได้ผ่าน Airflow และ benchmark แบบ sample เพื่อเปรียบเทียบ source format กับ Parquet
        """
    )

    left, right = st.columns(2)
    with left:
        st.subheader("สิ่งที่ผู้ใช้ดูได้")
        st.markdown(
            """
            - ภาพรวมข้อมูลและจำนวน record
            - หนังยอดนิยมและแนวหนังที่เด่น
            - พฤติกรรมการให้คะแนนของผู้ใช้
            - หนังแนะนำราย user
            - ผล benchmark ของ data pipeline
            """
        )
    with right:
        st.subheader("สิ่งที่อาจารย์ประเมินได้")
        st.markdown(
            """
            - pipeline มีขั้นตอนชัดเจน
            - dashboard ตอบคำถามจากข้อมูลได้
            - มีหลักฐาน benchmark
            - มีไฟล์ Parquet/รายงานที่สร้างจาก pipeline
            - มีเอกสารและโครงสร้างโปรเจค
            """
        )

with tab2:
    st.subheader("Data Pipeline")
    st.markdown(
        """
        ลำดับการทำงาน:

        `CSV Raw Data → Ingest → Clean → Export Parquet → Analyze → Benchmark → Dashboard`
        """
    )

    pipeline_steps = pd.DataFrame(
        [
        {"Step": "Ingest", "Output": "อ่าน CSV/TSV/Parquet assets จาก data/", "Status": "Airflow task"},
            {"Step": "Clean", "Output": "ลบ duplicate, normalize column, จัดการ missing value", "Status": "Airflow task"},
            {"Step": "Parquet", "Output": "data/processed/*.parquet", "Status": "Airflow task"},
            {"Step": "Analyze", "Output": "reports/*_analysis.json", "Status": "Airflow task"},
            {"Step": "Benchmark", "Output": "reports/benchmark_results.csv", "Status": "Airflow task"},
        ]
    )
    st.dataframe(pipeline_steps, use_container_width=True, hide_index=True)

    if pipeline_done:
        st.success("Airflow pipeline เคยรันสำเร็จแล้ว และมี benchmark output พร้อมใช้งาน")
    else:
        st.warning("ยังไม่พบ benchmark output ให้ trigger DAG `final_project_data_pipeline` ใน Airflow")

with tab3:
    st.subheader("วิธีอ่าน Dashboard")
    dashboard_pages = pd.DataFrame(
        [
            {"Page": "Overview", "Purpose": "ดูภาพรวม dataset และ key metrics"},
            {"Page": "Top Movies", "Purpose": "ดูหนังที่ได้รับความนิยม/คะแนนสูง"},
            {"Page": "Genre Analysis", "Purpose": "เปรียบเทียบแนวหนังและความนิยม"},
            {"Page": "User Behavior", "Purpose": "ดูพฤติกรรมการให้คะแนนของผู้ใช้"},
            {"Page": "Recommendations", "Purpose": "เลือก User ID แล้วดูหนังที่ระบบแนะนำ"},
            {"Page": "Benchmark", "Purpose": "ดูผล CSV vs Parquet สำหรับ performance rubric"},
        ]
    )
    st.dataframe(dashboard_pages, use_container_width=True, hide_index=True)

    st.subheader("ลำดับ demo ที่แนะนำ")
    st.markdown(
        """
        1. เปิด Project Summary เพื่อเล่าภาพรวม
        2. เปิด Airflow ให้ดู DAG `final_project_data_pipeline`
        3. เปิด Benchmark เพื่อโชว์ผล CSV vs Parquet
        4. เปิด Overview/Top Movies/Genre Analysis เพื่อโชว์ insight
        5. เปิด Recommendations เพื่อโชว์ AI/recommendation use case
        """
    )

with tab4:
    st.subheader("Checklist ตามคะแนน")
    checklist = pd.DataFrame(
        [
            {"Rubric": "Data pipeline", "Evidence": "Airflow DAG + Parquet + reports", "Ready": "Yes"},
            {"Rubric": "Dashboard/analysis", "Evidence": "Streamlit pages", "Ready": "Yes"},
            {"Rubric": "Benchmark", "Evidence": "Benchmark page + benchmark_results.csv", "Ready": "Yes" if pipeline_done else "Run DAG"},
            {"Rubric": "README/repo", "Evidence": "FINAL_PROJECT_README.md + airflow/README.md", "Ready": "Yes"},
            {"Rubric": "Presentation", "Evidence": "Project Summary page", "Ready": "Yes"},
        ]
    )
    st.dataframe(checklist, use_container_width=True, hide_index=True)
