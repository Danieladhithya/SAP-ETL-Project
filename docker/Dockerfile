# ─────────────────────────────────────────────────────────────
# SAP ETL Pipeline – Dockerfile
# Containerizes the ETL pipeline with Airflow and PostgreSQL
# ─────────────────────────────────────────────────────────────
FROM apache/airflow:2.9.1-python3.11

LABEL maintainer="data-engineering-team"
LABEL project="sap-etl-pipeline"
LABEL version="1.0.0"

USER root

# Install system dependencies for psycopg2
RUN apt-get update && apt-get install -y \
    gcc \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

USER airflow

WORKDIR /opt/airflow

# Copy requirements first for Docker layer caching
COPY requirements.txt /opt/airflow/requirements.txt
RUN pip install --no-cache-dir -r /opt/airflow/requirements.txt

# Copy project files
COPY . /opt/airflow/sap-etl-pipeline/

# Create necessary directories
RUN mkdir -p \
    /opt/airflow/sap-etl-pipeline/logs \
    /opt/airflow/sap-etl-pipeline/data/raw \
    /opt/airflow/sap-etl-pipeline/data/processed \
    /opt/airflow/sap-etl-pipeline/data/failed

# Set environment variables
ENV SAP_ETL_PROJECT_DIR=/opt/airflow/sap-etl-pipeline
ENV PYTHONPATH=/opt/airflow/sap-etl-pipeline:$PYTHONPATH

# Expose Airflow webserver port
EXPOSE 8080

# Default: start Airflow scheduler (override in docker-compose)
CMD ["airflow", "scheduler"]
