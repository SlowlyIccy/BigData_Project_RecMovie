from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import streamlit as st


PROJECT_ROOT = Path(__file__).resolve().parents[2]
REPORTS_DIR = PROJECT_ROOT / "reports"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
BENCHMARK_PATH = REPORTS_DIR / "benchmark_results.csv"
METADATA_PATH = REPORTS_DIR / "pipeline_metadata.json"


st.set_page_config(page_title="ผล Benchmark", page_icon="📊", layout="wide")


def format_size(mb: float) -> str:
    if mb >= 1024:
        return f"{mb / 1024:,.2f} GB"
    return f"{mb:,.2f} MB"


def format_ratio(value: float) -> str:
    if pd.isna(value) or value == float("inf"):
        return "-"
    return f"{value:,.2f}x"


def safe_speedup(before: float, after: float) -> float:
    if after <= 0:
        return 0
    return before / after


def clean_dataset_name(value: str) -> str:
    return str(value).replace("_", " ").replace("-", " ").title()


st.title("📊 ผลทดสอบ Pipeline Benchmark")
st.caption("แสดงขนาดข้อมูลจริง + benchmark แบบ sample เพื่อให้รันได้ปลอดภัยกับ dataset ขนาดหลายสิบ GB")

if not BENCHMARK_PATH.exists():
    st.warning("ยังไม่พบผล benchmark กรุณารัน Airflow DAG `final_project_data_pipeline` ก่อน")
    st.code("python scripts/final_project_pipeline.py", language="bash")
    st.stop()

benchmark_df = pd.read_csv(BENCHMARK_PATH)
if "source_size_mb" not in benchmark_df.columns:
    benchmark_df["source_size_mb"] = benchmark_df.get("csv_size_mb", 0)
if "sample_rows" not in benchmark_df.columns:
    benchmark_df["sample_rows"] = benchmark_df.get("rows", 0)
if "source_format" not in benchmark_df.columns:
    benchmark_df["source_format"] = "csv"

benchmark_df["dataset_label"] = benchmark_df["dataset"].map(clean_dataset_name)
benchmark_df["read_speedup"] = benchmark_df.apply(
    lambda row: safe_speedup(float(row["csv_read_seconds"]), float(row["parquet_read_seconds"])),
    axis=1,
)
benchmark_df["analysis_speedup"] = benchmark_df.apply(
    lambda row: safe_speedup(float(row["csv_groupby_seconds"]), float(row["parquet_groupby_seconds"])),
    axis=1,
)

total_source_size = float(benchmark_df["source_size_mb"].sum())
total_sample_rows = int(benchmark_df["sample_rows"].sum())
total_parquet_sample = float(benchmark_df["parquet_size_mb"].sum())
dataset_count = int(len(benchmark_df))
read_speedup = safe_speedup(
    float(benchmark_df["csv_read_seconds"].sum()),
    float(benchmark_df["parquet_read_seconds"].sum()),
)
analysis_speedup = safe_speedup(
    float(benchmark_df["csv_groupby_seconds"].sum()),
    float(benchmark_df["parquet_groupby_seconds"].sum()),
)

meta = {}
if METADATA_PATH.exists():
    meta = json.loads(METADATA_PATH.read_text(encoding="utf-8"))
sample_rows_per_file = int(meta.get("sample_rows_per_large_file", benchmark_df["sample_rows"].max()))

metric1, metric2, metric3, metric4 = st.columns(4)
metric1.metric("ขนาดข้อมูลต้นทาง", format_size(total_source_size), help="ขนาดข้อมูลจริงที่ pipeline ตรวจพบ")
metric2.metric("จำนวน Dataset", f"{dataset_count:,}", help="จำนวน dataset/file/folder ที่นำมา benchmark")
metric3.metric("จำนวนแถว Benchmark", f"{total_sample_rows:,}", help="จำนวน row ที่ใช้วัด benchmark แบบ sample")
metric4.metric("ความเร็วอ่าน", format_ratio(read_speedup), help="มากกว่า 1x แปลว่า Parquet sample อ่านเร็วกว่า source sample")

st.info(
    f"โปรเจคนี้มีข้อมูลจริงประมาณ {format_size(total_source_size)}. "
    f"เพื่อไม่ให้เครื่องค้าง pipeline ใช้วิธีอ่าน sample ไม่เกิน {sample_rows_per_file:,} rows ต่อ dataset "
    f"แล้วสร้าง Parquet sample สำหรับเทียบเวลาอ่านและเวลาวิเคราะห์."
)

overview_tab, chart_tab, detail_tab, artifact_tab = st.tabs(
    ["สรุปสำหรับพรีเซนต์", "กราฟเปรียบเทียบ", "ตารางละเอียด", "ไฟล์ที่สร้าง"]
)

with overview_tab:
    st.subheader("คำตอบสั้นสำหรับอาจารย์")
    left, right = st.columns(2)
    with left:
        st.metric("ขนาดข้อมูลจริง", format_size(total_source_size))
        st.metric("ขนาด Parquet sample", format_size(total_parquet_sample))
        st.metric("จำนวน dataset", f"{dataset_count:,}")
    with right:
        st.metric("sample rows ที่ benchmark", f"{total_sample_rows:,}")
        st.metric("อ่านเร็วขึ้น", format_ratio(read_speedup))
        st.metric("วิเคราะห์เร็วขึ้น", format_ratio(analysis_speedup))

    st.subheader("สรุปรายละเอียด Dataset")
    summary_df = benchmark_df[
        [
            "dataset_label",
            "source_format",
            "source_size_mb",
            "sample_rows",
            "columns",
            "parquet_size_mb",
            "read_speedup",
            "analysis_speedup",
        ]
    ].rename(
        columns={
            "dataset_label": "Dataset",
            "source_format": "Source",
            "source_size_mb": "Source Size MB",
            "sample_rows": "Benchmark Rows",
            "columns": "Columns",
            "parquet_size_mb": "Parquet Sample MB",
            "read_speedup": "Read Speedup",
            "analysis_speedup": "Analyze Speedup",
        }
    )
    st.dataframe(
        summary_df.style.format(
            {
                "Source Size MB": "{:,.2f}",
                "Benchmark Rows": "{:,.0f}",
                "Columns": "{:,.0f}",
                "Parquet Sample MB": "{:,.3f}",
                "Read Speedup": "{:,.2f}x",
                "Analyze Speedup": "{:,.2f}x",
            }
        ),
        use_container_width=True,
        hide_index=True,
    )

    st.subheader("ประโยคสำหรับนำเสนอ")
    st.markdown(
        f"""
        - Dataset จริงมีขนาดประมาณ **{format_size(total_source_size)}** ซึ่งใหญ่เกินกว่าจะโหลดทั้งหมดด้วย pandas ในครั้งเดียวบนเครื่องทั่วไป
        - Pipeline จึงใช้ Airflow ทำ workflow และใช้ benchmark แบบ sample เพื่อวัด read/analyze time อย่างปลอดภัย
        - ข้อมูลที่ผ่าน pipeline ถูก export เป็น Parquet sample ใน `data/processed/`
        - ผล benchmark ถูกเก็บใน `reports/benchmark_results.csv`
        """
    )

with chart_tab:
    chart_df = benchmark_df.sort_values("source_size_mb", ascending=False).head(15).set_index("dataset_label")

    st.subheader("ขนาดข้อมูลจริง Top 15")
    st.caption("แสดงว่าโปรเจคมีข้อมูลใหญ่จริง ไม่ใช่เฉพาะ dataset เล็กที่ใช้กับ recommendation")
    st.bar_chart(chart_df[["source_size_mb"]].rename(columns={"source_size_mb": "Source Size MB"}))

    left, right = st.columns(2)
    with left:
        st.subheader("เวลาอ่าน sample")
        st.bar_chart(
            chart_df[["csv_read_seconds", "parquet_read_seconds"]].rename(
                columns={"csv_read_seconds": "Source", "parquet_read_seconds": "Parquet"}
            )
        )
    with right:
        st.subheader("เวลาวิเคราะห์ sample")
        st.bar_chart(
            chart_df[["csv_groupby_seconds", "parquet_groupby_seconds"]].rename(
                columns={"csv_groupby_seconds": "Source", "parquet_groupby_seconds": "Parquet"}
            )
        )

with detail_tab:
    st.subheader("ตารางละเอียด")
    visible_cols = [
        "dataset",
        "source_format",
        "source_size_mb",
        "sample_rows",
        "columns",
        "parquet_size_mb",
        "csv_read_seconds",
        "parquet_read_seconds",
        "csv_groupby_seconds",
        "parquet_groupby_seconds",
        "benchmark_note",
    ]
    st.dataframe(
        benchmark_df[[col for col in visible_cols if col in benchmark_df.columns]],
        use_container_width=True,
        hide_index=True,
    )

    with st.expander("ดู path ไฟล์ source / Parquet / Analysis"):
        path_cols = [col for col in ["dataset_label", "source_path", "csv_path", "parquet_path", "analysis_path"] if col in benchmark_df.columns]
        st.dataframe(benchmark_df[path_cols], use_container_width=True, hide_index=True)

with artifact_tab:
    st.subheader("ไฟล์ Parquet sample ที่สร้างแล้ว")
    artifact_rows = []
    for parquet_file in sorted(PROCESSED_DIR.glob("*.parquet")):
        artifact_rows.append(
            {
                "File": parquet_file.name,
                "Size": format_size(parquet_file.stat().st_size / (1024 * 1024)),
                "Path": str(parquet_file),
            }
        )

    if artifact_rows:
        st.dataframe(pd.DataFrame(artifact_rows), use_container_width=True, hide_index=True)
    else:
        st.info("ยังไม่พบไฟล์ Parquet ใน data/processed")

    if meta:
        with st.expander("Pipeline metadata"):
            st.json(meta)
