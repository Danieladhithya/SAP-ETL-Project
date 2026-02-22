#!/bin/bash
# docker/init_db.sh
# Runs at PostgreSQL container startup to create ETL user and database

set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE USER etl_user WITH PASSWORD 'etl_pass';
    CREATE DATABASE sap_etl_db OWNER etl_user;
    GRANT ALL PRIVILEGES ON DATABASE sap_etl_db TO etl_user;
    CREATE DATABASE airflow OWNER etl_user;
    GRANT ALL PRIVILEGES ON DATABASE airflow TO etl_user;
EOSQL

echo "[INIT] Databases and users created successfully."
