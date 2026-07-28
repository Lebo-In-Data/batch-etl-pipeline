"""
DAG: ecommerce_orders_etl
Domain: E-commerce orders -> dimensional warehouse (dim_customer, fact_orders)

Pattern demonstrated: classic dimensional batch load.
  - dim_customer is loaded as a simple upsert (slowly changing, type-1)
  - fact_orders is loaded incrementally using a watermark on order_ts,
    joining order_items to compute item_count, so re-running a batch date
    is idempotent (upsert on order_id) rather than append-only.

Backfill story: trigger with a specific logical date (or use
`airflow dags backfill`) and the DAG will reprocess exactly that day's
orders without double-counting, because fact_orders upserts on order_id.

Data quality: validate_ecommerce_orders runs after the load, checking
fact_orders for that batch date against great_expectations/expectations/
ecommerce_orders_suite.py. Hard-tier failures (null/duplicate order_id,
missing customer FK, negative totals) fail the task like any other;
soft-tier failures (status drift, row-count/mean anomalies) are logged to
etl_control.validation_results but don't block the DAG.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

import os
import sys
sys.path.append(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "include"))
sys.path.append(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "great_expectations", "expectations"))
from etl_common import DEFAULT_ARGS, get_warehouse_hook, start_run, finish_run, on_failure_alert
from ge_common import validate_and_record, HardExpectationFailure
from ecommerce_orders_suite import SUITE_NAME, VALIDATION_SQL, EXPECTATIONS

logger = logging.getLogger(__name__)

PIPELINE_NAME = "ecommerce_orders_etl"


def load_dim_customer(**context):
    audit_id = start_run(PIPELINE_NAME, context["run_id"], "load_dim_customer")
    hook = get_warehouse_hook()
    try:
        rows = hook.run(
            """
            INSERT INTO warehouse.dim_customer (customer_id, customer_name, region, signup_date, updated_at)
            SELECT DISTINCT ON (customer_id)
                customer_id, customer_name, region, signup_date, now()
            FROM raw.ecommerce_customers
            ORDER BY customer_id, ingested_at DESC
            ON CONFLICT (customer_id) DO UPDATE
                SET customer_name = EXCLUDED.customer_name,
                    region = EXCLUDED.region,
                    signup_date = EXCLUDED.signup_date,
                    updated_at = now();
            """,
            handler=lambda cur: cur.rowcount,
        )
        finish_run(audit_id, "success", rows_loaded=rows)
    except Exception as e:
        finish_run(audit_id, "failed", error_message=str(e))
        raise


def extract_transform_load_orders(**context):
    """
    Incremental, watermark-driven, idempotent load of fact_orders for the DAG's
    logical (batch) date. Using the Airflow logical date -- not "now()" -- is
    what makes `airflow dags backfill -s 2026-01-01 -e 2026-01-31` correct:
    each backfilled run processes its own date's slice of raw data, not
    whatever happens to be new at the time you run the backfill.
    """
    batch_date = context["ds"]  # YYYY-MM-DD, the DAG's logical date
    audit_id = start_run(PIPELINE_NAME, context["run_id"], "etl_orders", batch_date=batch_date)
    hook = get_warehouse_hook()
    try:
        extracted = hook.get_first(
            "SELECT count(*) FROM raw.ecommerce_orders WHERE order_ts::date = %s;",
            parameters=(batch_date,),
        )[0]

        loaded = hook.run(
            """
            INSERT INTO warehouse.fact_orders (order_id, customer_id, order_date, status, item_count, total_amount, loaded_at)
            SELECT
                o.order_id,
                o.customer_id,
                o.order_ts::date AS order_date,
                o.status,
                COALESCE(i.item_count, 0) AS item_count,
                o.total_amount,
                now()
            FROM raw.ecommerce_orders o
            LEFT JOIN (
                SELECT order_id, SUM(quantity) AS item_count
                FROM raw.ecommerce_order_items
                GROUP BY order_id
            ) i ON i.order_id = o.order_id
            WHERE o.order_ts::date = %s
            ON CONFLICT (order_id) DO UPDATE
                SET status = EXCLUDED.status,
                    item_count = EXCLUDED.item_count,
                    total_amount = EXCLUDED.total_amount,
                    loaded_at = now();
            """,
            parameters=(batch_date,),
            handler=lambda cur: cur.rowcount,
        )
        finish_run(audit_id, "success", rows_extracted=extracted, rows_loaded=loaded)
        logger.info("Loaded %s orders for %s (extracted %s)", loaded, batch_date, extracted)
    except Exception as e:
        finish_run(audit_id, "failed", error_message=str(e))
        raise


def validate_ecommerce_orders(**context):
    """
    Runs the ecommerce_orders_suite against fact_orders for this batch date.
    Opens/closes its own run_audit row (task_id="validate_ecommerce_orders"),
    same convention as the load/transform tasks above. Raises
    HardExpectationFailure -- and only that -- on hard-tier expectation
    failures, so the existing retry policy and on_failure_alert apply
    exactly as they do for any other task in this DAG.
    """
    batch_date = context["ds"]
    validate_and_record(
        sql=VALIDATION_SQL,
        sql_params=(batch_date,),
        suite_name=SUITE_NAME,
        specs=EXPECTATIONS,
        pipeline_name=PIPELINE_NAME,
        task_id="validate_ecommerce_orders",
        context=context,
    )


with DAG(
    dag_id="ecommerce_orders_etl",
    description="E-commerce orders -> dimensional warehouse (dim_customer, fact_orders)",
    default_args={**DEFAULT_ARGS, "on_failure_callback": on_failure_alert},
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "batch-etl", "dimensional", "data-quality"],
) as dag:

    dim_customer_task = PythonOperator(
        task_id="load_dim_customer",
        python_callable=load_dim_customer,
    )

    fact_orders_task = PythonOperator(
        task_id="etl_orders",
        python_callable=extract_transform_load_orders,
    )

    validate_orders_task = PythonOperator(
        task_id="validate_ecommerce_orders",
        python_callable=validate_ecommerce_orders,
    )

    dim_customer_task >> fact_orders_task >> validate_orders_task
