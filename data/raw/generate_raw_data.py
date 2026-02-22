"""
SAP Data Migration & ETL Pipeline
----------------------------------
Raw Data Generator
Generates realistic, dirty enterprise customer and order data for ETL simulation.
"""

import csv
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)

COUNTRIES = ["US", "DE", "FR", "IN", "GB", "AU", "CA", "JP", "BR", "SG"]
CURRENCIES = ["USD", "EUR", "GBP", "INR", "JPY", "AUD"]
COMPANY_SUFFIXES = ["Inc.", "LLC", "GmbH", "Ltd.", "Corp.", "Pvt Ltd", "AG", "SA"]
FIRST_NAMES = ["James", "Maria", "Chen", "Priya", "Lucas", "Anna", "David", "Sophie", "Omar", "Emily"]
LAST_NAMES = ["Schmidt", "Johnson", "Wang", "Patel", "Silva", "Müller", "Smith", "Dubois", "Hassan", "Kim"]
DOMAINS = ["gmail.com", "company.com", "enterprise.net", "corp.org", "biz.io"]
PRODUCT_CODES = ["MAT-1001", "SVC-2002", "HW-3003", "SW-4004", "CNS-5005"]
STATUSES = ["OPEN", "CLOSED", "PENDING", "CANCELLED", "PROCESSING"]


def random_date(start_year=2022, end_year=2024):
    start = datetime(start_year, 1, 1)
    end = datetime(end_year, 12, 31)
    return (start + timedelta(days=random.randint(0, (end - start).days))).strftime("%Y-%m-%d")


def maybe_corrupt(value, corruption_rate=0.12):
    """Introduce realistic dirty data: nulls, bad formats, duplicates."""
    if random.random() < corruption_rate:
        corruption_type = random.choice(["null", "whitespace", "bad_format"])
        if corruption_type == "null":
            return ""
        elif corruption_type == "whitespace":
            return f"  {value}  "
        elif corruption_type == "bad_format":
            return str(value).replace("-", "/").replace("@", "AT")
    return value


def generate_customers(n=200):
    rows = []
    used_emails = set()
    for i in range(1, n + 1):
        cust_id = f"CUST-{1000 + i}"
        first = random.choice(FIRST_NAMES)
        last = random.choice(LAST_NAMES)
        company = f"{last} {random.choice(COMPANY_SUFFIXES)}"
        email = f"{first.lower()}.{last.lower()}{random.randint(1, 99)}@{random.choice(DOMAINS)}"

        # Inject ~5% duplicates
        if random.random() < 0.05 and used_emails:
            email = random.choice(list(used_emails))
        used_emails.add(email)

        row = {
            "customer_id": maybe_corrupt(cust_id, 0.03),
            "first_name": maybe_corrupt(first),
            "last_name": maybe_corrupt(last),
            "email": maybe_corrupt(email),
            "company_name": maybe_corrupt(company),
            "country_code": maybe_corrupt(random.choice(COUNTRIES)),
            "phone": maybe_corrupt(f"+1-{random.randint(200,999)}-{random.randint(1000000,9999999)}"),
            "credit_limit": maybe_corrupt(round(random.uniform(5000, 500000), 2)),
            "currency": maybe_corrupt(random.choice(CURRENCIES)),
            "registration_date": maybe_corrupt(random_date()),
            "is_active": maybe_corrupt(random.choice(["Y", "N", "1", "0", "true", "false"])),
            "customer_segment": maybe_corrupt(random.choice(["ENTERPRISE", "SMB", "STARTUP", "GOVERNMENT"])),
            "account_manager": maybe_corrupt(f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"),
        }
        rows.append(row)
    return rows


def generate_orders(customers, n=500):
    rows = []
    cust_ids = [c["customer_id"] for c in customers if c["customer_id"]]
    for i in range(1, n + 1):
        order_id = f"ORD-{20000 + i}"
        order_date = random_date()
        delivery_date_obj = datetime.strptime(order_date, "%Y-%m-%d") + timedelta(days=random.randint(3, 60))
        delivery_date = delivery_date_obj.strftime("%Y-%m-%d")
        qty = random.randint(1, 500)
        unit_price = round(random.uniform(10, 10000), 2)

        row = {
            "order_id": maybe_corrupt(order_id, 0.02),
            "customer_id": maybe_corrupt(random.choice(cust_ids)),
            "product_code": maybe_corrupt(random.choice(PRODUCT_CODES)),
            "quantity": maybe_corrupt(qty),
            "unit_price": maybe_corrupt(unit_price),
            "total_amount": maybe_corrupt(round(qty * unit_price, 2)) if random.random() > 0.08 else "",
            "currency": maybe_corrupt(random.choice(CURRENCIES)),
            "order_date": maybe_corrupt(order_date),
            "delivery_date": maybe_corrupt(delivery_date),
            "status": maybe_corrupt(random.choice(STATUSES)),
            "plant_code": maybe_corrupt(f"PLANT-{random.randint(1, 10):02d}"),
            "sales_org": maybe_corrupt(random.choice(["1000", "2000", "3000", "4000"])),
            "po_number": maybe_corrupt(f"PO-{uuid.uuid4().hex[:8].upper()}"),
            "payment_terms": maybe_corrupt(random.choice(["NET30", "NET60", "NET90", "IMMEDIATE"])),
            "priority": maybe_corrupt(random.choice(["HIGH", "MEDIUM", "LOW"])),
        }
        rows.append(row)
    return rows


def write_csv(filename, rows):
    if not rows:
        return
    with open(filename, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    print(f"[DATA GEN] Written {len(rows)} rows → {filename}")


if __name__ == "__main__":
    # Output to this script's directory (data/raw/) regardless of cwd
    out_dir = Path(__file__).resolve().parent
    customers = generate_customers(200)
    orders = generate_orders(customers, 500)
    write_csv(out_dir / "customers_raw.csv", customers)
    write_csv(out_dir / "orders_raw.csv", orders)
    print("[DATA GEN] Sample data generation complete.")
