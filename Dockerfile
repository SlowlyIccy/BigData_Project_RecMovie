FROM python:3.11-slim

# Install Java (required for PySpark)
# ใช้ default-jre แทน openjdk-17 เพราะ slim image อาจไม่มี openjdk-17
RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jre-headless && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

WORKDIR /app

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy project files
COPY . .

# Create data directories
RUN python config/paths.py

# Expose Streamlit port
EXPOSE 8501

# Default command: run Streamlit dashboard
CMD ["streamlit", "run", "dashboard/app.py", "--server.address", "0.0.0.0"]
