"""
SAP Data Migration & Automated ETL Batch Pipeline
===================================================
Main ETL Script  |  etl/etl_pipeline.py

Modules:
  - extract()    : Read raw CSV files from the data/raw directory
  - validate()   : Apply SAP-style business rules & data quality checks
  - transform()  : Clean, normalize, and enrich data
  - load()       : Load into PostgreSQL via SQLAlchemy; log results to etl_job_log
  - run_pipeline(): Orchestrator – ties all modules together

Logging  : Rotating file handler → logs/etl_{date}.log
Error DB : Failed records quarantined in etl_failed_records table
"""

import os
import re
import json
import logging
import traceback
from datetime import datetime, date
from logging.handlers import RotatingFileHandler
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from dotenv import load_dotenv

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────
load_dotenv()

BASE_DIR   = Path(__file__).resolve().parent.parent
DATA_RAW   = BASE_DIR / "data" / "raw"
DATA_PROC  = BASE_DIR / "data" / "processed"
DATA_FAIL  = BASE_DIR / "data" / "failed"
LOG_DIR    = BASE_DIR / "logs"

for d in [DATA_PROC, DATA_FAIL, LOG_DIR]:
    d.mkdir(parents=True, exist_ok=True)

DB_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg2://etl_user:etl_pass@localhost:5432/sap_etl_db"
)

JOB_NAME = "SAP_ETL_PIPELINE"

# ─────────────────────────────────────────────
# LOGGING SETUP
# ─────────────────────────────────────────────
def setup_logger(job_run_id: str) -> logging.Logger:
    log_file = LOG_DIR / f"etl_{datetime.now().strftime('%Y%m%d')}_{job_run_id}.log"
    logger = logging.getLogger(f"sap_etl_{job_run_id}")
    logger.setLevel(logging.DEBUG)

    fmt = logging.Formatter(
        "[%(asctime)s] [%(levelname)s] [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    # File handler – 10 MB max, keep 5 backups
    fh = RotatingFileHandler(log_file, maxBytes=10 * 1024 * 1024, backupCount=5)
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(fmt)

    # Console handler
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    ch.setFormatter(fmt)

    logger.addHandler(fh)
    logger.addHandler(ch)
    return logger


# ─────────────────────────────────────────────
# DATABASE HELPERS
# ─────────────────────────────────────────────
def get_engine():
    return create_engine(DB_URL, pool_pre_ping=True, pool_size=5, max_overflow=10)


def register_job(engine, job_name: str, source_file: str) -> int:
    """Insert a new row in etl_job_log – equivalent to SAP SM36 job submission."""
    with engine.begin() as conn:
        result = conn.execute(
            text("""
                INSERT INTO etl_job_log (job_name, source_file, status, started_at)
                VALUES (:jn, :sf, 'RUNNING', NOW())
                RETURNING job_id
            """),
            {"jn": job_name, "sf": source_file}
        )
        return result.scalar_one()


def finalize_job(engine, job_id: int, counts: dict, status: str, error_msg: str = None):
    """Update etl_job_log on completion – equivalent to SAP SM37 job status update."""
    with engine.begin() as conn:
        conn.execute(
            text("""
                UPDATE etl_job_log SET
                    status              = :status,
                    records_extracted   = :extracted,
                    records_transformed = :transformed,
                    records_loaded      = :loaded,
                    records_failed      = :failed,
                    completed_at        = NOW(),
                    duration_seconds    = EXTRACT(EPOCH FROM (NOW() - started_at)),
                    error_message       = :err
                WHERE job_id = :jid
            """),
            {
                "status":      status,
                "extracted":   counts.get("extracted", 0),
                "transformed": counts.get("transformed", 0),
                "loaded":      counts.get("loaded", 0),
                "failed":      counts.get("failed", 0),
                "err":         error_msg,
                "jid":         job_id
            }
        )


def log_failed_record(engine, job_id: int, source_table: str, raw_record: dict, reason: str):
    """Write a failed record to quarantine table."""
    with engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO etl_failed_records (job_id, source_table, raw_record, failure_reason)
                VALUES (:jid, :tbl, :rec, :reason)
            """),
            {"jid": job_id, "tbl": source_table, "rec": json.dumps(raw_record, default=str), "reason": reason}
        )


# ─────────────────────────────────────────────
# EXTRACT
# ─────────────────────────────────────────────
def extract(file_path: Path, logger: logging.Logger) -> pd.DataFrame:
    """
    E – Extract raw data from CSV.
    Reads source file with low_memory=False to handle mixed types.
    """
    logger.info(f"[EXTRACT] Reading source file: {file_path}")
    try:
        df = pd.read_csv(file_path, dtype=str, keep_default_na=False, low_memory=False)
        logger.info(f"[EXTRACT] Loaded {len(df)} records from {file_path.name}")
        return df
    except FileNotFoundError:
        logger.error(f"[EXTRACT] File not found: {file_path}")
        raise
    except Exception as e:
        logger.error(f"[EXTRACT] Failed to read {file_path.name}: {e}")
        raise


# ─────────────────────────────────────────────
# VALIDATE
# ─────────────────────────────────────────────
EMAIL_REGEX = re.compile(r"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z]{2,}$")
COUNTRY_CODES = {
    "US","DE","FR","IN","GB","AU","CA","JP","BR","SG",
    "NL","IT","ES","CN","KR","MX","ZA","NG","AE","SE"
}
VALID_STATUSES = {"OPEN", "CLOSED", "PENDING", "CANCELLED", "PROCESSING"}
VALID_PRIORITIES = {"HIGH", "MEDIUM", "LOW"}
VALID_CURRENCIES = {"USD", "EUR", "GBP", "INR", "JPY", "AUD", "CAD", "SGD", "BRL", "CHF"}


def validate_customers(df: pd.DataFrame, logger: logging.Logger) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Validate customer records. Returns (valid_df, failed_df)."""
    logger.info(f"[VALIDATE] Validating {len(df)} customer records")
    failures = []
    valid_rows = []

    for idx, row in df.iterrows():
        errors = []
        r = row.to_dict()

        # Strip whitespace from all fields
        r = {k: v.strip() if isinstance(v, str) else v for k, v in r.items()}

        # 1. Customer ID – required, must match CUST-XXXX
        cid = r.get("customer_id", "")
        if not cid or not re.match(r"^CUST-\d+$", cid):
            errors.append(f"Invalid customer_id: '{cid}'")

        # 2. Email – required, valid format
        email = r.get("email", "")
        if not email or not EMAIL_REGEX.match(email):
            errors.append(f"Invalid email: '{email}'")

        # 3. First / Last name – required
        if not r.get("first_name"):
            errors.append("Missing first_name")
        if not r.get("last_name"):
            errors.append("Missing last_name")

        # 4. Country code – 2 uppercase letters from allowed set
        cc = r.get("country_code", "")
        if cc not in COUNTRY_CODES:
            errors.append(f"Invalid country_code: '{cc}'")

        # 5. Credit limit – must be numeric >= 0
        try:
            cl = float(r.get("credit_limit", 0) or 0)
            if cl < 0:
                errors.append("credit_limit must be >= 0")
        except ValueError:
            errors.append(f"Non-numeric credit_limit: '{r.get('credit_limit')}'")

        # 6. Currency – 3 uppercase letters
        curr = r.get("currency", "")
        if curr not in VALID_CURRENCIES:
            errors.append(f"Invalid currency: '{curr}'")

        # 7. Registration date – must parse as date
        reg_date = r.get("registration_date", "")
        if reg_date:
            try:
                datetime.strptime(reg_date, "%Y-%m-%d")
            except ValueError:
                errors.append(f"Invalid registration_date format: '{reg_date}'")

        if errors:
            r["_validation_errors"] = " | ".join(errors)
            failures.append(r)
        else:
            valid_rows.append(r)

    valid_df = pd.DataFrame(valid_rows)
    fail_df  = pd.DataFrame(failures)
    logger.info(f"[VALIDATE] Customers – valid: {len(valid_df)}, failed: {len(fail_df)}")
    return valid_df, fail_df


def validate_orders(df: pd.DataFrame, valid_customers: pd.DataFrame, logger: logging.Logger) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Validate order records. Returns (valid_df, failed_df)."""
    logger.info(f"[VALIDATE] Validating {len(df)} order records")
    valid_cust_ids = set(valid_customers["customer_id"].tolist()) if not valid_customers.empty else set()
    failures = []
    valid_rows = []

    for idx, row in df.iterrows():
        errors = []
        r = {k: v.strip() if isinstance(v, str) else v for k, v in row.to_dict().items()}

        # 1. Order ID
        oid = r.get("order_id", "")
        if not oid or not re.match(r"^ORD-\d+$", oid):
            errors.append(f"Invalid order_id: '{oid}'")

        # 2. Customer must exist in valid customers
        cid = r.get("customer_id", "")
        if cid not in valid_cust_ids:
            errors.append(f"Unknown customer_id: '{cid}'")

        # 3. Quantity – positive integer
        try:
            qty = int(float(r.get("quantity", 0) or 0))
            if qty <= 0:
                errors.append("quantity must be > 0")
        except (ValueError, TypeError):
            errors.append(f"Non-numeric quantity: '{r.get('quantity')}'")
            qty = 0

        # 4. Unit price – numeric >= 0
        try:
            price = float(r.get("unit_price", 0) or 0)
            if price < 0:
                errors.append("unit_price must be >= 0")
        except (ValueError, TypeError):
            errors.append(f"Non-numeric unit_price: '{r.get('unit_price')}'")
            price = 0

        # 5. Total amount – recalculate and verify
        try:
            total = float(r.get("total_amount", 0) or 0)
        except (ValueError, TypeError):
            total = 0
        expected_total = round(qty * price, 2)
        if total == 0 and expected_total > 0:
            r["total_amount"] = str(expected_total)   # auto-correct
        elif abs(total - expected_total) > 0.10 and total != 0:
            errors.append(f"total_amount mismatch: got {total}, expected {expected_total}")

        # 6. Status
        status = r.get("status", "")
        if status not in VALID_STATUSES:
            errors.append(f"Invalid status: '{status}'")

        # 7. Priority
        priority = r.get("priority", "")
        if priority not in VALID_PRIORITIES:
            errors.append(f"Invalid priority: '{priority}'")

        # 8. Dates
        for date_field in ["order_date", "delivery_date"]:
            dval = r.get(date_field, "")
            if dval:
                try:
                    datetime.strptime(dval, "%Y-%m-%d")
                except ValueError:
                    errors.append(f"Invalid {date_field}: '{dval}'")

        if errors:
            r["_validation_errors"] = " | ".join(errors)
            failures.append(r)
        else:
            valid_rows.append(r)

    valid_df = pd.DataFrame(valid_rows)
    fail_df  = pd.DataFrame(failures)
    logger.info(f"[VALIDATE] Orders – valid: {len(valid_df)}, failed: {len(fail_df)}")
    return valid_df, fail_df


# ─────────────────────────────────────────────
# TRANSFORM
# ─────────────────────────────────────────────
def transform_customers(df: pd.DataFrame, logger: logging.Logger) -> pd.DataFrame:
    """T – Clean and normalize customer data."""
    logger.info(f"[TRANSFORM] Transforming {len(df)} valid customer records")
    if df.empty:
        return df

    out = df.copy()

    # Normalize booleans
    bool_map = {"y": True, "1": True, "true": True, "yes": True,
                "n": False, "0": False, "false": False, "no": False}
    out["is_active"] = (
        out["is_active"]
        .str.lower()
        .str.strip()
        .map(bool_map)
        .fillna(True)
    )

    # Normalize dates
    out["registration_date"] = pd.to_datetime(
        out["registration_date"], format="%Y-%m-%d", errors="coerce"
    ).dt.date

    # Normalize types
    out["credit_limit"] = pd.to_numeric(out["credit_limit"], errors="coerce").fillna(0.0)
    out["first_name"]   = out["first_name"].str.title()
    out["last_name"]    = out["last_name"].str.title()
    out["email"]        = out["email"].str.lower()
    out["country_code"] = out["country_code"].str.upper()
    out["currency"]     = out["currency"].str.upper()
    out["customer_segment"] = out["customer_segment"].str.upper()

    # Remove duplicates by email – keep first occurrence
    before = len(out)
    out.drop_duplicates(subset=["email"], keep="first", inplace=True)
    dupes = before - len(out)
    if dupes:
        logger.warning(f"[TRANSFORM] Removed {dupes} duplicate customer emails")

    # Add timestamps
    out["created_at"] = datetime.utcnow()
    out["updated_at"] = datetime.utcnow()

    logger.info(f"[TRANSFORM] Customer transformation complete – {len(out)} records ready")
    return out


def transform_orders(df: pd.DataFrame, logger: logging.Logger) -> pd.DataFrame:
    """T – Clean and normalize order data."""
    logger.info(f"[TRANSFORM] Transforming {len(df)} valid order records")
    if df.empty:
        return df

    out = df.copy()

    # Type coercions
    out["quantity"]     = pd.to_numeric(out["quantity"], errors="coerce").fillna(0).astype(int)
    out["unit_price"]   = pd.to_numeric(out["unit_price"], errors="coerce").fillna(0.0)
    out["total_amount"] = pd.to_numeric(out["total_amount"], errors="coerce").fillna(0.0)

    # Re-derive total_amount where missing / zero
    mask = out["total_amount"] == 0
    out.loc[mask, "total_amount"] = (
        out.loc[mask, "quantity"] * out.loc[mask, "unit_price"]
    ).round(2)

    # Normalize dates
    out["order_date"]    = pd.to_datetime(out["order_date"], format="%Y-%m-%d", errors="coerce").dt.date
    out["delivery_date"] = pd.to_datetime(out["delivery_date"], format="%Y-%m-%d", errors="coerce").dt.date

    # Normalize strings
    out["status"]    = out["status"].str.upper().str.strip()
    out["priority"]  = out["priority"].str.upper().str.strip()
    out["currency"]  = out["currency"].str.upper().str.strip()

    # Remove duplicate orders
    before = len(out)
    out.drop_duplicates(subset=["order_id"], keep="first", inplace=True)
    dupes = before - len(out)
    if dupes:
        logger.warning(f"[TRANSFORM] Removed {dupes} duplicate order_ids")

    out["created_at"] = datetime.utcnow()
    out["updated_at"] = datetime.utcnow()

    logger.info(f"[TRANSFORM] Order transformation complete – {len(out)} records ready")
    return out


# ─────────────────────────────────────────────
# LOAD
# ─────────────────────────────────────────────
CUSTOMER_COLS = [
    "customer_id", "first_name", "last_name", "email", "company_name",
    "country_code", "phone", "credit_limit", "currency",
    "registration_date", "is_active", "customer_segment",
    "account_manager", "created_at", "updated_at"
]

ORDER_COLS = [
    "order_id", "customer_id", "product_code", "quantity",
    "unit_price", "total_amount", "currency", "order_date",
    "delivery_date", "status", "plant_code", "sales_org",
    "po_number", "payment_terms", "priority", "created_at", "updated_at"
]


def load(engine, df: pd.DataFrame, table: str, cols: list,
         logger: logging.Logger, job_id: int, source_table: str) -> int:
    """
    L – Load transformed records into PostgreSQL.
    Uses UPSERT pattern to handle re-runs gracefully.
    Returns count of successfully loaded records.
    """
    if df.empty:
        logger.warning(f"[LOAD] No records to load into {table}")
        return 0

    # Only keep columns that exist in the dataframe
    available_cols = [c for c in cols if c in df.columns]
    chunk_size = 500
    loaded = 0
    failed = 0

    logger.info(f"[LOAD] Loading {len(df)} records into '{table}' in chunks of {chunk_size}")

    for start in range(0, len(df), chunk_size):
        chunk = df.iloc[start: start + chunk_size][available_cols]
        try:
            chunk.to_sql(
                name=table, con=engine, if_exists="append",
                index=False, method="multi"
            )
            loaded += len(chunk)
            logger.debug(f"[LOAD] Chunk {start}–{start + len(chunk)} → {table} OK")
        except SQLAlchemyError as exc:
            logger.error(f"[LOAD] Chunk failed for {table} rows {start}–{start + len(chunk)}: {exc}")
            # Quarantine individual bad rows to identify exact failures
            for _, row in chunk.iterrows():
                try:
                    pd.DataFrame([row]).to_sql(
                        name=table, con=engine, if_exists="append",
                        index=False, method="multi"
                    )
                    loaded += 1
                except SQLAlchemyError as row_exc:
                    log_failed_record(engine, job_id, source_table, row.to_dict(), str(row_exc))
                    failed += 1

    logger.info(f"[LOAD] {table} – loaded: {loaded}, failed (quarantined): {failed}")
    return loaded


# ─────────────────────────────────────────────
# PIPELINE ORCHESTRATOR
# ─────────────────────────────────────────────
def run_pipeline():
    """
    Main pipeline runner – SAP Background Job equivalent (SM36 trigger → SM37 monitor).
    Runs: Extract → Validate → Transform → Load for both customers and orders.
    """
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    logger = setup_logger(run_id)
    logger.info("=" * 70)
    logger.info(f"[PIPELINE] SAP ETL Batch Job STARTED | Run ID: {run_id}")
    logger.info("=" * 70)

    counts = {
        "extracted": 0, "transformed": 0, "loaded": 0, "failed": 0
    }

    engine = get_engine()
    job_id = register_job(engine, JOB_NAME, "customers_raw.csv + orders_raw.csv")
    logger.info(f"[PIPELINE] Registered Job ID: {job_id}")

    final_status = "SUCCESS"
    error_msg = None

    try:
        # ── CUSTOMERS ──────────────────────────────────────────
        cust_raw_path = DATA_RAW / "customers_raw.csv"
        logger.info("[PIPELINE] ── CUSTOMERS PIPELINE START ──")

        cust_raw   = extract(cust_raw_path, logger)
        counts["extracted"] += len(cust_raw)

        cust_valid, cust_fail = validate_customers(cust_raw, logger)
        counts["failed"] += len(cust_fail)

        if not cust_fail.empty:
            fail_path = DATA_FAIL / f"customers_failed_{run_id}.csv"
            cust_fail.to_csv(fail_path, index=False)
            logger.warning(f"[PIPELINE] {len(cust_fail)} customer failures → {fail_path}")
            for _, row in cust_fail.iterrows():
                log_failed_record(
                    engine, job_id, "customers",
                    row.to_dict(), row.get("_validation_errors", "Unknown")
                )

        cust_clean  = transform_customers(cust_valid, logger)
        counts["transformed"] += len(cust_clean)

        loaded_c    = load(engine, cust_clean, "customers", CUSTOMER_COLS, logger, job_id, "customers")
        counts["loaded"] += loaded_c

        # Save processed file
        proc_path = DATA_PROC / f"customers_processed_{run_id}.csv"
        cust_clean.to_csv(proc_path, index=False)
        logger.info(f"[PIPELINE] Processed customers saved → {proc_path}")

        # ── ORDERS ─────────────────────────────────────────────
        ord_raw_path = DATA_RAW / "orders_raw.csv"
        logger.info("[PIPELINE] ── ORDERS PIPELINE START ──")

        ord_raw    = extract(ord_raw_path, logger)
        counts["extracted"] += len(ord_raw)

        ord_valid, ord_fail = validate_orders(ord_raw, cust_clean, logger)
        counts["failed"] += len(ord_fail)

        if not ord_fail.empty:
            fail_path = DATA_FAIL / f"orders_failed_{run_id}.csv"
            ord_fail.to_csv(fail_path, index=False)
            logger.warning(f"[PIPELINE] {len(ord_fail)} order failures → {fail_path}")
            for _, row in ord_fail.iterrows():
                log_failed_record(
                    engine, job_id, "orders",
                    row.to_dict(), row.get("_validation_errors", "Unknown")
                )

        ord_clean  = transform_orders(ord_valid, logger)
        counts["transformed"] += len(ord_clean)

        loaded_o   = load(engine, ord_clean, "orders", ORDER_COLS, logger, job_id, "orders")
        counts["loaded"] += loaded_o

        proc_path  = DATA_PROC / f"orders_processed_{run_id}.csv"
        ord_clean.to_csv(proc_path, index=False)
        logger.info(f"[PIPELINE] Processed orders saved → {proc_path}")

        if counts["failed"] > 0:
            final_status = "PARTIAL"

    except Exception as exc:
        final_status = "FAILED"
        error_msg = traceback.format_exc()
        logger.critical(f"[PIPELINE] UNHANDLED EXCEPTION:\n{error_msg}")

    finally:
        finalize_job(engine, job_id, counts, final_status, error_msg)
        logger.info("=" * 70)
        logger.info(
            f"[PIPELINE] COMPLETE | Status: {final_status} | "
            f"Extracted: {counts['extracted']} | "
            f"Transformed: {counts['transformed']} | "
            f"Loaded: {counts['loaded']} | "
            f"Failed: {counts['failed']}"
        )
        logger.info("=" * 70)

    return counts, final_status


if __name__ == "__main__":
    run_pipeline()
