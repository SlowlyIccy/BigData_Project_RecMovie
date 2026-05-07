@echo off
echo ============================================================
echo  🎬 Movie Recommendation System - Run Pipeline
echo ============================================================
echo.
echo  จะรัน Ingestion → Cleaning → Transformation → ALS Training
echo  ใช้เวลาประมาณ 15-30 นาที
echo.
echo  กด Enter เพื่อเริ่ม หรือ Ctrl+C เพื่อยกเลิก
pause

cd /d C:\Users\zapph\Downloads\Bigdata
python src/pipeline.py

echo.
echo ============================================================
echo  Pipeline เสร็จแล้ว!
echo  รัน Dashboard: ดับเบิลคลิก START_DASHBOARD.bat
echo ============================================================
pause
