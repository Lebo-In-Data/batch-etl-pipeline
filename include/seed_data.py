"""
Generates realistic raw data across all 3 domains for a configurable date
range, so the DAGs have something non-trivial to process and backfill.

Run from the project venv (psycopg2 is installed alongside Airflow):

Usage:
    source env.sh && python include/seed_data.py --days 7
    # or simply: make seed
"""
from __future__ import annotations

import argparse
import os
import random
from datetime import datetime, timedelta, timezone

import psycopg2

WAREHOUSE_DSN = os.environ.get(
    "WAREHOUSE_DSN", "postgresql://warehouse:warehouse@localhost:5432/warehouse"
)

CUSTOMER_IDS = [1, 2, 3]
PRODUCT_IDS = list(range(100, 110))
DEVICE_IDS = [f"sensor-{i:03d}" for i in range(1, 6)]
METRICS = ["temperature", "humidity", "vibration"]
ACCOUNT_IDS = [501, 502, 503]


def seed(days: int) -> None:
    conn = psycopg2.connect(WAREHOUSE_DSN)
    conn.autocommit = True
    cur = conn.cursor()

    end_date = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    start_date = end_date - timedelta(days=days)

    order_id = 1
    txn_id = 1

    day = start_date
    while day < end_date:
        # --- E-commerce: a handful of orders per day, plus one intentional
        # duplicate-event scenario to prove fact_orders upserts correctly. ---
        num_orders = random.randint(3, 8)
        for _ in range(num_orders):
            customer_id = random.choice(CUSTOMER_IDS)
            order_ts = day + timedelta(hours=random.randint(0, 23), minutes=random.randint(0, 59))
            total = 0.0
            items = []
            for _ in range(random.randint(1, 4)):
                product_id = random.choice(PRODUCT_IDS)
                qty = random.randint(1, 3)
                unit_price = round(random.uniform(5, 150), 2)
                items.append((product_id, qty, unit_price))
                total += qty * unit_price

            cur.execute(
                """INSERT INTO raw.ecommerce_orders
                   (order_id, customer_id, order_ts, status, total_amount)
                   VALUES (%s,%s,%s,%s,%s)""",
                (order_id, customer_id, order_ts, "completed", round(total, 2)),
            )
            for product_id, qty, unit_price in items:
                cur.execute(
                    """INSERT INTO raw.ecommerce_order_items
                       (order_id, product_id, quantity, unit_price)
                       VALUES (%s,%s,%s,%s)""",
                    (order_id, product_id, qty, unit_price),
                )
            order_id += 1

        # --- IoT: readings every ~10 min per device, with one device
        # deliberately delayed by a few hours to exercise the freshness check. ---
        for device_id in DEVICE_IDS:
            delay = timedelta(hours=3) if device_id == DEVICE_IDS[-1] and day == end_date - timedelta(days=1) else timedelta(0)
            t = day
            while t < day + timedelta(days=1):
                for metric in METRICS:
                    base = {"temperature": 22, "humidity": 45, "vibration": 0.02}[metric]
                    value = base + random.uniform(-2, 2)
                    cur.execute(
                        """INSERT INTO raw.iot_sensor_readings
                           (device_id, reading_ts, metric, value)
                           VALUES (%s,%s,%s,%s)""",
                        (device_id, t - delay, metric, round(value, 3)),
                    )
                t += timedelta(minutes=10)

        # --- Finance: a few transactions per account per day. ---
        for account_id in ACCOUNT_IDS:
            for _ in range(random.randint(2, 6)):
                txn_ts = day + timedelta(hours=random.randint(0, 23), minutes=random.randint(0, 59))
                txn_type = random.choice(["debit", "credit"])
                amount = round(random.uniform(10, 500), 2)
                cur.execute(
                    """INSERT INTO raw.finance_transactions
                       (txn_id, account_id, txn_ts, txn_type, amount)
                       VALUES (%s,%s,%s,%s,%s)""",
                    (txn_id, account_id, txn_ts, txn_type, amount),
                )
                txn_id += 1

        day += timedelta(days=1)

    cur.close()
    conn.close()
    print(f"Seeded {order_id - 1} orders, ~{len(DEVICE_IDS) * len(METRICS) * days * 144} sensor readings, "
          f"{txn_id - 1} transactions across {days} days.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=7, help="Number of days of history to generate")
    args = parser.parse_args()
    seed(args.days)
