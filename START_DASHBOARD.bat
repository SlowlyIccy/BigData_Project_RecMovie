@echo off
echo ============================================================
echo  🎬 Movie Recommendation System - Quick Start
echo ============================================================
echo.

cd /d C:\Users\zapph\Downloads\Bigdata

echo [1/2] Starting Streamlit Dashboard...
echo      Open: http://localhost:8501
echo.
echo      กด Ctrl+C เพื่อปิด Dashboard
echo ============================================================

streamlit run dashboard/app.py

pause
