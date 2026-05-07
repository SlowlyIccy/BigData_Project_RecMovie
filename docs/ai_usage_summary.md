# 📋 สรุปลำดับการใช้งาน AI ในการทำโปรเจค

**โปรเจค:** Movie Recommendation System (Big Data)
**เครื่องมือ AI:** AI Coding Assistant

---

## Step 1: ออกแบบโปรเจค

### Prompt ที่ใช้:
> ช่วยออกแบบโปรเจค Big Data สำหรับทำ Movie Recommendation System โดยใช้ dataset จาก Kaggle ขนาด 10-15GB ใช้ PySpark, Airflow, มี dashboard, มี pipeline ingest → clean → transform → Parquet → analyze
> ต้องตอบ: เลือก dataset, ออกแบบ architecture, project structure, data flow

### AI ช่วยอะไร:
- แนะนำ dataset ที่เหมาะสม (MovieLens 25M + TMDB + Netflix Prize)
- ออกแบบ Medallion Architecture (Bronze → Silver → Gold)
- วาง project structure ทั้งโฟลเดอร์และไฟล์
- อธิบาย data flow ตั้งแต่ต้นจนจบ

### สิ่งที่ตัดสินใจเอง:
- เลือกรันแบบ local (ไม่ขึ้น cloud)
- เลือกใช้ Streamlit สำหรับ dashboard

---

## Step 2: เขียน PySpark Pipeline

### Prompt ที่ใช้:
> จาก architecture ที่ออกแบบไว้ ช่วยเขียนโค้ด PySpark สำหรับ ingestion, cleaning, transformation, save เป็น Parquet แยกไฟล์เป็น module ใส่ comment อธิบายทุกส่วน ใช้ PySpark เป็นหลัก

### AI ช่วยอะไร:
- เขียน `ingestion.py` — อ่าน CSV/TXT จาก 3 sources, กำหนด schema, parse Netflix format
- เขียน `cleaning.py` — ลบ null/duplicate, normalize rating, parse genres, สร้าง user dimension
- เขียน `transformation.py` — สร้าง fact/dim tables, IMDb weighted score, train ALS model
- เขียน `pipeline.py` — main runner รันทั้ง pipeline หรือทีละขั้น

### สิ่งที่ปรับเอง:
- ปรับ Spark config ให้เหมาะกับ RAM ของเครื่อง
- เลือก ALS parameters (rank=50, maxIter=10)

---

## Step 3: สร้าง Airflow DAG

### Prompt ที่ใช้:
> ช่วยเขียน Airflow DAG สำหรับ pipeline นี้ flow: ingest → clean → transform → train → export, run แบบ local ได้, มี retry และ schedule, อธิบายแต่ละ task

### AI ช่วยอะไร:
- เขียน DAG พร้อม dependency ที่ถูกต้อง (ingest parallel → clean → transform → train → export)
- ตั้ง schedule (`@weekly`), retry (2 ครั้ง, 5 นาที), timeout
- เพิ่ม XCom สำหรับส่ง row count ระหว่าง tasks
- เขียน doc_md ให้ทุก task (แสดงใน Airflow UI)

### สิ่งที่ปรับเอง:
- เปลี่ยน schedule ตามความเหมาะสม
- กำหนด trigger_rule สำหรับ milestone tasks

---

## Step 4: ทำ Dashboard (Streamlit)

### Prompt ที่ใช้:
> ช่วยสร้าง dashboard ใช้ Streamlit ต้องมี Top Movies, Recommendation demo, Rating distribution, User behavior ขอทั้งโค้ด วิธีรัน และอธิบาย logic

### AI ช่วยอะไร:
- สร้าง dashboard 5 หน้า (Overview, Top Movies, Rating Distribution, User Behavior, Recommendations)
- ทำ dark theme + glassmorphism CSS
- สร้าง demo data fallback (ใช้ได้แม้ยังไม่รัน pipeline)
- เขียน recommendation cards แบบ styled

### สิ่งที่ปรับเอง:
- ออกแบบ layout ของแต่ละหน้า
- เลือก chart types ที่เหมาะกับข้อมูล

---

## Step 5: ทำ Benchmark (CSV vs Parquet)

### Prompt ที่ใช้:
> ช่วยทำส่วนวิเคราะห์โปรเจค ต้องมี Benchmark CSV vs Parquet (ขนาด + เวลาโหลด), วิเคราะห์ performance ของ PySpark, Code Review จุดอ่อนและวิธีปรับปรุง เขียนเป็น report ภาษาไทย

### AI ช่วยอะไร:
- เขียน `benchmark.py` — ทดสอบ 5 metrics (write, read, query, file size, column pruning)
- เขียน report วิเคราะห์ performance ของ PySpark (bottlenecks, config tuning)
- ทำ code review — ชี้ 4 จุดอ่อน พร้อมวิธีแก้
- วิเคราะห์ scalability issues + roadmap

### สิ่งที่ทำเอง:
- รัน benchmark บนเครื่องจริงเพื่อเก็บตัวเลข
- เลือก sample size สำหรับ benchmark (5M rows)

---

## Step 6: Review Code

### Prompt ที่ใช้:
> ตรวจว่าโปรเจคครบตามเกณฑ์หรือไม่ ตาม rubric: Data Pipeline (15%), Dashboard (15%), Benchmark (10%), Documentation (10%), Presentation (10%) ตรวจแบบ checklist, ชี้จุดที่ขาด, แนะนำวิธีแก้, ให้คะแนน, บอกความเสี่ยงที่อาจถูกถาม

### AI ช่วยอะไร:
- ตรวจ checklist ทุกข้อ (ได้ 55/60 = 92%)
- ชี้ 4 จุดที่ต้องเพิ่ม (unit tests, insight สรุป, ผล benchmark จริง, slide)
- เตรียมคำตอบ 10 คำถามที่อาจโดนถาม
- แนะนำ "วิธีแก้แบบเร็ว" เรียงตามเวลาที่ใช้

### สิ่งที่ทำเอง:
- อ่าน review แล้วเลือกว่าจะแก้อะไรก่อน
- เตรียมตอบคำถามอาจารย์ด้วยตัวเอง

---

## Step 7: สรุป Process (ขั้นตอนนี้)

### Prompt ที่ใช้:
> สรุป prompt ที่ใช้ในการสั่ง AI เพื่อทำโปรเจค เรียงตามลำดับจริง สำหรับแต่ละขั้นแสดง prompt และสรุปสิ่งที่ AI ช่วย

### AI ช่วยอะไร:
- สรุปลำดับการทำงาน 7 ขั้นตอน
- จัดรูปแบบให้ส่งอาจารย์ได้

---

## 📊 สรุปภาพรวม

| ขั้นตอน | AI ช่วย | ตัดสินใจเอง |
|---|---|---|
| ออกแบบ | Architecture, Structure | เลือก local/cloud, เลือก dashboard |
| Pipeline | เขียนโค้ด PySpark ทั้งหมด | ปรับ config, เลือก parameters |
| Airflow | เขียน DAG + dependencies | ปรับ schedule |
| Dashboard | เขียน Streamlit + theme | ออกแบบ layout |
| Benchmark | เขียน script + report | รัน benchmark จริง |
| Review | ตรวจ + ให้คะแนน + เตรียมคำถาม | เลือกจุดที่จะแก้ไข |

**บทบาทของ AI:** เป็นตัวช่วยเขียนโค้ดและ report ตาม requirement ที่กำหนด
**บทบาทของนักศึกษา:** ออกแบบ requirement, ตัดสินใจเชิงเทคนิค, รัน/ทดสอบจริง, เตรียม present
