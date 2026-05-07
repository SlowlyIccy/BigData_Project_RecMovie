# Big Data Movie Recommendation Dashboard

โปรเจคนี้เป็น final project สำหรับทำ data pipeline และ dashboard วิเคราะห์ข้อมูลภาพยนตร์/รีวิว พร้อมระบบแนะนำหนังและ benchmark ประสิทธิภาพข้อมูล

## What Is Included

- Streamlit dashboard สำหรับดู overview, top movies, genre analysis, user behavior, recommendations และ benchmark
- Airflow DAG `final_project_data_pipeline` สำหรับ ingest, clean, export Parquet, analyze และ benchmark
- Dataset subset หลัง cleanup ประมาณ 19.45 GB เพื่อให้ demo ได้เสถียรและยังคงขนาดระดับ big data
- Benchmark แบบ sample rows เพื่อเปรียบเทียบ source format กับ Parquet โดยไม่โหลดข้อมูลทั้ง 19.45 GB เข้า memory ในครั้งเดียว

## Run Dashboard

```bat
streamlit run dashboard\app.py
```

## Run Airflow

```bat
docker compose -f docker-compose.airflow.yml up
```

เปิด Airflow:

```text
http://localhost:8081
```

Trigger DAG:

```text
final_project_data_pipeline
```

## Data Cleanup

ตรวจขนาดที่จะเหลือก่อนลบจริง:

```bat
powershell -ExecutionPolicy Bypass -File scripts\cleanup_data_under_30gb.ps1 -DryRun
```

ลบไฟล์ซ้ำ/ไฟล์ใหญ่ที่ไม่ใช้ demo:

```bat
powershell -ExecutionPolicy Bypass -File scripts\cleanup_data_under_30gb.ps1
```

หลัง cleanup ข้อมูลใน `data/` จะเหลือประมาณ 19.45 GB.

## Presentation Flow

1. Project Summary
2. Airflow DAG success
3. Benchmark
4. Overview / Top Movies / Genre Analysis
5. Recommendations

รายละเอียดเต็มอยู่ใน `FINAL_PROJECT_README.md`.
