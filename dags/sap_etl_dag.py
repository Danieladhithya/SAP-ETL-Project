"""
SAP Data Migration & ETL Pipeline
===================================
Apache Airflow DAG  |  dags/sap_etl_dag.py

Schedule  : Daily at 02:00 UTC (off-peak batch window)
Retries   : 2 retries, 5-minute delay (mirrors SAP SM37 retry behavior)
SLA       : 3 hours maximum runtime
Tasks     :
  1. generate_raw_data   – Produce fresh CSV source files
  2. run_etl_pipeline    – Execute full Extract → Validate → Transform → Load
  3. validate_load_counts – Assert minimum record thresholds
  4. cleanup_old_logs    – Purge logs older than 30 days
  5. notify_on_failure   – Send Slack/email alert on pipeline failure
"""

from datetime import datetime, timedelta
import os
import subprocess
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.models import Variable

# ─────────────────────────────────────────────
# DAG DEFAULT ARGS
# ─────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner":             "data-engineering-team",
    "depends_on_past":   False,
    "email":             ["data-alerts@yourcompany.com"],
    "email_on_failure":  True,
    "email_on_retry":    False,
    "retries":           2,
    "retry_delay":       timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay":   timedelta(minutes=30),
    "execution_timeout": timedelta(hours=3),
    "sla":               timedelta(hours=3),
}

PROJECT_DIR = os.getenv("SAP_ETL_PROJECT_DIR", "/opt/airflow/sap-etl-pipeline")
PYTHON_BIN  = os.getenv("ETL_PYTHON_BIN", "python3")
MIN_RECORDS_THRESHOLD = int(os.getenv("MIN_RECORDS_THRESHOLD", "50"))

# ─────────────────────────────────────────────
# DAG DEFINITION
# ─────────────────────────────────────────────
with DAG(
    dag_id="sap_etl_batch_pipeline",
    description="SAP-style automated ETL batch pipeline for customer and order data migration",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 2 * * *",      # Daily at 02:00 UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,                   # Prevent overlapping runs (SAP-like serialization)
    tags=["sap", "etl", "batch", "migration", "enterprise"],
    doc_md="""
## SAP ETL Batch Pipeline

This DAG simulates an SAP Background Job (SM36/SM37) processing workflow.

### Schedule
- Runs daily at **02:00 UTC** during low-traffic batch window

### Pipeline Steps
1. **Generate Raw Data** – Creates fresh source CSVs with realistic dirty data
2. **Run ETL Pipeline** – Extract → Validate → Transform → Load
3. **Validate Load Counts** – Ensures minimum record thresholds are met
4. **Cleanup Old Logs** – Prunes log files older than 30 days
5. **Notify on Failure** – Sends alerts if any task fails

### Monitoring
- Job metrics are stored in `etl_job_log` table (SAP SM37 equivalent)
- Failed records land in `etl_failed_records` quarantine table
    """,
) as dag:

    # ── Task 0: Start marker ──────────────────────────────────────
    start = DummyOperator(task_id="pipeline_start")

    # ── Task 1: Generate raw source data ─────────────────────────
    def _generate_raw_data(**context):
        """Python-callable: generate fresh dirty CSV data."""
        import sys
        sys.path.insert(0, PROJECT_DIR)
        script = os.path.join(PROJECT_DIR, "data", "raw", "generate_raw_data.py")
        result = subprocess.run(
            [PYTHON_BIN, script],
            capture_output=True, text=True, cwd=PROJECT_DIR
        )
        if result.returncode != 0:
            raise RuntimeError(f"Data generation failed:\n{result.stderr}")
        logging.info(result.stdout)
        context["ti"].xcom_push(key="data_generated", value=True)

    generate_data = PythonOperator(
        task_id="generate_raw_data",
        python_callable=_generate_raw_data,
        doc_md="Generates realistic enterprise CSV data with injected data quality issues.",
    )

    # ── Task 2: Run full ETL pipeline ────────────────────────────
    def _run_etl(**context):
        """Python-callable: execute the full ETL pipeline script."""
        import sys
        sys.path.insert(0, os.path.join(PROJECT_DIR, "etl"))
        from etl_pipeline import run_pipeline
        counts, status = run_pipeline()

        # Push metrics to XCom for downstream validation
        context["ti"].xcom_push(key="etl_counts", value=counts)
        context["ti"].xcom_push(key="etl_status", value=status)

        if status == "FAILED":
            raise RuntimeError(f"ETL pipeline returned FAILED status. Counts: {counts}")

        logging.info(f"ETL Complete | Status: {status} | Counts: {counts}")

    run_etl = PythonOperator(
        task_id="run_etl_pipeline",
        python_callable=_run_etl,
        doc_md="Executes the full SAP ETL batch: Extract → Validate → Transform → Load.",
    )

    # ── Task 3: Validate load counts ─────────────────────────────
    def _validate_counts(**context):
        """Assert that minimum record counts were loaded."""
        counts = context["ti"].xcom_pull(task_ids="run_etl_pipeline", key="etl_counts") or {}
        loaded = counts.get("loaded", 0)

        if loaded < MIN_RECORDS_THRESHOLD:
            raise ValueError(
                f"Load validation FAILED: only {loaded} records loaded, "
                f"minimum threshold is {MIN_RECORDS_THRESHOLD}"
            )
        logging.info(f"Load validation PASSED: {loaded} records loaded (threshold: {MIN_RECORDS_THRESHOLD})")

    validate_counts = PythonOperator(
        task_id="validate_load_counts",
        python_callable=_validate_counts,
        doc_md="Asserts minimum record count thresholds after load.",
    )

    # ── Task 4: Cleanup old logs ──────────────────────────────────
    cleanup_logs = BashOperator(
        task_id="cleanup_old_logs",
        bash_command=f"find {PROJECT_DIR}/logs -name '*.log' -mtime +30 -delete && echo 'Log cleanup complete'",
        trigger_rule=TriggerRule.ALL_DONE,   # Run even if upstream partially failed
        doc_md="Removes log files older than 30 days.",
    )

    # ── Task 5: Notify failure ────────────────────────────────────
    def _notify_failure(**context):
        """Send failure notification (Slack / email stub)."""
        dag_run = context.get("dag_run")
        failed_tasks = [t.task_id for t in dag_run.get_task_instances() if t.state == "failed"]
        msg = (
            f"🚨 SAP ETL Pipeline FAILURE\n"
            f"DAG: {context['dag'].dag_id}\n"
            f"Run: {context['run_id']}\n"
            f"Failed Tasks: {', '.join(failed_tasks)}\n"
            f"Time: {datetime.utcnow().isoformat()}Z"
        )
        logging.error(msg)
        # TODO: Integrate with Slack webhook or PagerDuty
        # slack_webhook_url = Variable.get("slack_webhook_url", default_var=None)
        # if slack_webhook_url:
        #     requests.post(slack_webhook_url, json={"text": msg})

    notify_failure = PythonOperator(
        task_id="notify_on_failure",
        python_callable=_notify_failure,
        trigger_rule=TriggerRule.ONE_FAILED,
        doc_md="Sends Slack/email alert when any upstream task fails.",
    )

    # ── End marker ───────────────────────────────────────────────
    end_success = DummyOperator(
        task_id="pipeline_success",
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # ─────────────────────────────────────────
    # TASK DEPENDENCIES (DAG Graph)
    # ─────────────────────────────────────────
    start >> generate_data >> run_etl >> validate_counts >> [cleanup_logs, end_success]
    [run_etl, validate_counts] >> notify_failure
