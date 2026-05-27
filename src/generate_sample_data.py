"""
Generate sample CSVs so the pipeline runs without downloading anything.

I emit ~5000 orders plus related items, customers, products, and payments —
enough to exercise every join and DQ path. For full scale, drop the real Olist
CSVs in data/raw/ (see SOURCE_TABLES in config.py); run via python -m src.generate_sample_data.
"""
import csv
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from src.config import RAW_DIR, SOURCE_TABLES

random.seed(42)  # reproducible

NUM_CUSTOMERS = 1500
NUM_PRODUCTS = 200
NUM_ORDERS = 5000

CITIES = ["sao paulo", "rio de janeiro", "belo horizonte", "brasilia", "salvador",
          "curitiba", "fortaleza", "porto alegre", "recife", "manaus"]
STATES = ["SP", "RJ", "MG", "DF", "BA", "PR", "CE", "RS", "PE", "AM"]
CATEGORIES = ["electronics", "home_garden", "fashion", "sports", "books",
              "health_beauty", "toys", "automotive", "office", "food_drink"]
PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card"]
ORDER_STATUSES = ["delivered", "shipped", "canceled", "processing"]

START_DATE = datetime(2023, 1, 1)
END_DATE = datetime(2024, 12, 31)


def random_date(start: datetime, end: datetime) -> datetime:
    delta = end - start
    return start + timedelta(seconds=random.randint(0, int(delta.total_seconds())))


def write_csv(path: Path, header: list, rows: list):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print(f"  wrote {len(rows):,} rows → {path}")


def generate():
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    print(f"Generating sample data → {RAW_DIR}")

    # ── customers ──────────────────────────────────────────────────
    customers = []
    customer_ids = []
    for _ in range(NUM_CUSTOMERS):
        cid = str(uuid.uuid4())
        unique_id = str(uuid.uuid4())
        zip_code = f"{random.randint(1000, 99999):05d}"
        idx = random.randint(0, len(CITIES) - 1)
        customers.append([cid, unique_id, zip_code, CITIES[idx], STATES[idx]])
        customer_ids.append((cid, unique_id))

    # Inject some duplicates to test silver dedup
    for _ in range(20):
        customers.append(random.choice(customers))

    write_csv(
        RAW_DIR / SOURCE_TABLES["customers"],
        ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
         "customer_city", "customer_state"],
        customers,
    )

    # ── products ───────────────────────────────────────────────────
    products = []
    product_ids = []
    for _ in range(NUM_PRODUCTS):
        pid = str(uuid.uuid4())
        category = random.choice(CATEGORIES) if random.random() > 0.05 else ""  # 5% null categories
        products.append([
            pid, category,
            random.randint(20, 80), random.randint(100, 800),
            random.randint(1, 6), random.randint(100, 5000),
            random.randint(10, 50), random.randint(5, 30), random.randint(5, 30),
        ])
        product_ids.append(pid)

    write_csv(
        RAW_DIR / SOURCE_TABLES["products"],
        ["product_id", "product_category_name", "product_name_length",
         "product_description_length", "product_photos_qty", "product_weight_g",
         "product_length_cm", "product_height_cm", "product_width_cm"],
        products,
    )

    # ── orders + order_items + payments ───────────────────────────
    orders = []
    order_items = []
    payments = []

    for _ in range(NUM_ORDERS):
        oid = str(uuid.uuid4())
        cid, _ = random.choice(customer_ids)
        purchase_ts = random_date(START_DATE, END_DATE)
        approved_at = purchase_ts + timedelta(hours=random.randint(1, 24))
        carrier_date = approved_at + timedelta(days=random.randint(1, 3))
        delivered_date = carrier_date + timedelta(days=random.randint(2, 14))
        estimated_date = approved_at + timedelta(days=random.randint(7, 20))
        status = random.choices(ORDER_STATUSES, weights=[0.85, 0.05, 0.05, 0.05])[0]

        # Some delivered dates should be null if not delivered
        delivered_str = delivered_date.strftime("%Y-%m-%d %H:%M:%S") if status == "delivered" else ""

        orders.append([
            oid, cid, status,
            purchase_ts.strftime("%Y-%m-%d %H:%M:%S"),
            approved_at.strftime("%Y-%m-%d %H:%M:%S"),
            carrier_date.strftime("%Y-%m-%d %H:%M:%S"),
            delivered_str,
            estimated_date.strftime("%Y-%m-%d %H:%M:%S"),
        ])

        # 1-4 items per order
        num_items = random.choices([1, 2, 3, 4], weights=[0.6, 0.25, 0.1, 0.05])[0]
        for i in range(1, num_items + 1):
            pid = random.choice(product_ids)
            price = round(random.uniform(10, 500), 2)
            freight = round(random.uniform(5, 50), 2)
            shipping_limit = approved_at + timedelta(days=random.randint(1, 7))
            order_items.append([
                oid, i, pid, str(uuid.uuid4()),
                shipping_limit.strftime("%Y-%m-%d %H:%M:%S"),
                price, freight,
            ])

        # 1-2 payment records per order
        num_payments = random.choices([1, 2], weights=[0.9, 0.1])[0]
        # Compute total order value to split across payments
        order_items_for_this = [item for item in order_items if item[0] == oid]
        total_order_value = sum(item[5] + item[6] for item in order_items_for_this)
        for p in range(1, num_payments + 1):
            ptype = random.choice(PAYMENT_TYPES)
            installments = random.randint(1, 10) if ptype == "credit_card" else 1
            pvalue = round(total_order_value / num_payments, 2)
            payments.append([oid, p, ptype, installments, pvalue])

    # Inject some bad rows for DQ to catch
    orders.append([str(uuid.uuid4()), random.choice(customer_ids)[0], "delivered",
                   "", "", "", "", ""])  # null purchase ts - should be dropped

    write_csv(
        RAW_DIR / SOURCE_TABLES["orders"],
        ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
         "order_approved_at", "order_delivered_carrier_date",
         "order_delivered_customer_date", "order_estimated_delivery_date"],
        orders,
    )
    write_csv(
        RAW_DIR / SOURCE_TABLES["order_items"],
        ["order_id", "order_item_id", "product_id", "seller_id",
         "shipping_limit_date", "price", "freight_value"],
        order_items,
    )
    write_csv(
        RAW_DIR / SOURCE_TABLES["payments"],
        ["order_id", "payment_sequential", "payment_type",
         "payment_installments", "payment_value"],
        payments,
    )

    print("\nDone. Now run: python -m src.pipeline")


if __name__ == "__main__":
    generate()
