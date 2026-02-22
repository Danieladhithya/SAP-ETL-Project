"""
SAP Data Migration & ETL Pipeline
====================================
Monitoring Script  |  monitoring/job_monitor.py

Queries etl_job_log and etl_failed_records for real-time status.
Can be run standalone or imported as a module.
"""

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv()
DB_URL = os.getenv("DATABASE_URL", "postgresql+psycopg2://etl_user:etl_pass@localhost:5432/sap_etl_db")


def get_engine():
    return create_engine(DB_URL, pool_pre_ping=True)


def print_separator(char="─", width=70):
    print(char * width)


def show_recent_jobs(limit: int = 10):
    """Display recent ETL job runs (SAP SM37 equivalent)."""
    engine = get_engine()
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT
                job_id,
                job_name,
                status,
                records_extracted,
                records_loaded,
                records_failed,
                ROUND(duration_seconds, 1) AS duration_s,
                started_at,
                completed_at
            FROM etl_job_log
            ORDER BY started_at DESC
            LIMIT :limit
        """), {"limit": limit}).mappings().all()

    print_separator("=")
    print(f"  SAP ETL PIPELINE – JOB MONITOR (Last {limit} Jobs)")
    print_separator("=")
    if not rows:
        print("  No job records found.")
        return

    print(f"{'ID':<6} {'Status':<10} {'Extracted':>10} {'Loaded':>8} {'Failed':>8} {'Duration':>10}  Started At")
    print_separator()
    for r in rows:
        status_icon = {"SUCCESS": "✅", "FAILED": "❌", "PARTIAL": "⚠️", "RUNNING": "🔄"}.get(r["status"], "?")
        print(
            f"{r['job_id']:<6} {status_icon} {r['status']:<8} "
            f"{r['records_extracted']:>10} {r['records_loaded']:>8} {r['records_failed']:>8} "
            f"{str(r['duration_s']) + 's':>10}  {r['started_at'].strftime('%Y-%m-%d %H:%M:%S')}"
        )
    print_separator()


def show_failed_records(job_id: int = None, limit: int = 20):
    """Show quarantined failed records."""
    engine = get_engine()
    q = """
        SELECT fr.record_id, fr.job_id, fr.source_table, fr.failure_reason, fr.failed_at
        FROM etl_failed_records fr
        WHERE (:jid IS NULL OR fr.job_id = :jid)
        ORDER BY fr.failed_at DESC
        LIMIT :limit
    """
    with engine.connect() as conn:
        rows = conn.execute(text(q), {"jid": job_id, "limit": limit}).mappings().all()

    print_separator("=")
    print("  FAILED RECORDS QUARANTINE")
    print_separator("=")
    if not rows:
        print("  No failed records.")
        return
    for r in rows:
        print(f"  [{r['record_id']}] Job:{r['job_id']} | Table:{r['source_table']} | {r['failed_at'].strftime('%H:%M:%S')} | {r['failure_reason'][:80]}")
    print_separator()


def show_daily_summary():
    """Show aggregated daily pipeline health metrics."""
    engine = get_engine()
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT
                DATE(started_at) AS run_date,
                COUNT(*) AS total_runs,
                SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) AS successes,
                SUM(CASE WHEN status = 'FAILED'  THEN 1 ELSE 0 END) AS failures,
                SUM(CASE WHEN status = 'PARTIAL' THEN 1 ELSE 0 END) AS partials,
                SUM(records_loaded) AS total_records_loaded,
                SUM(records_failed) AS total_records_failed,
                ROUND(AVG(duration_seconds), 1) AS avg_duration_s
            FROM etl_job_log
            WHERE started_at >= NOW() - INTERVAL '30 days'
            GROUP BY DATE(started_at)
            ORDER BY run_date DESC
        """)).mappings().all()

    print_separator("=")
    print("  DAILY PIPELINE HEALTH (Last 30 Days)")
    print_separator("=")
    print(f"{'Date':<12} {'Runs':>5} {'OK':>5} {'ERR':>5} {'Part':>5} {'Loaded':>10} {'Failed':>8} {'Avg(s)':>8}")
    print_separator()
    for r in rows:
        print(
            f"{str(r['run_date']):<12} {r['total_runs']:>5} {r['successes']:>5} "
            f"{r['failures']:>5} {r['partials']:>5} "
            f"{r['total_records_loaded']:>10} {r['total_records_failed']:>8} {r['avg_duration_s']:>8}"
        )
    print_separator()


if __name__ == "__main__":
    print("\n")
    show_recent_jobs(10)
    show_daily_summary()
    show_failed_records(limit=10)
