"""
DAG: iot_sensor_aggregation
Domain: IoT sensor telemetry -> hourly aggregates (agg_sensor_hourly)

Pattern demonstrated: windowed batch aggregation over high-volume raw events.
Runs hourly rather than daily -- a deliberately different cadence from the
other two DAGs to show the project isn't just one schedule copy-pasted three
times. Each run aggregates exactly its own [window_start, window_start + 1h)
slice, computed from the DAG's data interval, so backfilling any hour is
safe and produces the same result regardless of when it's actually run.

Data quality: validate_iot_aggregates runs after the aggregation, checking
agg_sensor_hourly for that window against great_expectations/expectations/
iot_sensor_hourly_suite.py. Hard-tier failures (nulls in grouping keys,
min_value > max_value, an unrecognized metric) fail the task; soft-tier
failures (row-count/reading-count sanity) are logged but don't block the
DAG. check_late_arriving_data already covers freshness separately.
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
from iot_sensor_hourly_suite import SUITE_NAME, VALIDATION_SQL, EXPECTATIONS

logger = logging.getLogger(__name__)

PIPELINE_NAME = "iot_sensor_aggregation"


def aggregate_hourly_window(**context):
    window_start = context["data_interval_start"]
    window_end = context["data_interval_end"]
    audit_id = start_run(
        PIPELINE_NAME, context["run_id"], "aggregate_hourly_window", batch_date=window_start.date()
    )
    hook = get_warehouse_hook()
    try:
        extracted = hook.get_first(
            """
            SELECT count(*) FROM raw.iot_sensor_readings
            WHERE reading_ts >= %s AND reading_ts < %s;
            """,
            parameters=(window_start, window_end),
        )[0]

        loaded = hook.run(
            """
            INSERT INTO warehouse.agg_sensor_hourly
                (device_id, metric, window_start, avg_value, min_value, max_value, reading_count, loaded_at)
            SELECT
                device_id,
                metric,
                %s AS window_start,
                AVG(value) AS avg_value,
                MIN(value) AS min_value,
                MAX(value) AS max_value,
                COUNT(*) AS reading_count,
                now()
            FROM raw.iot_sensor_readings
            WHERE reading_ts >= %s AND reading_ts < %s
            GROUP BY device_id, metric
            ON CONFLICT (device_id, metric, window_start) DO UPDATE
                SET avg_value = EXCLUDED.avg_value,
                    min_value = EXCLUDED.min_value,
                    max_value = EXCLUDED.max_value,
                    reading_count = EXCLUDED.reading_count,
                    loaded_at = now();
            """,
            parameters=(window_start, window_start, window_end),
            handler=lambda cur: cur.rowcount,
        )
        finish_run(audit_id, "success", rows_extracted=extracted, rows_loaded=loaded)
        logger.info(
            "Aggregated %s readings into %s device/metric buckets for window %s-%s",
            extracted, loaded, window_start, window_end,
        )
    except Exception as e:
        finish_run(audit_id, "failed", error_message=str(e))
        raise


def check_late_arriving_data(**context):
    """
    A lightweight data-freshness guard: warns (does not fail the DAG) if raw
    readings are still arriving with timestamps well behind the current
    window, which would indicate an upstream device/ingest delay worth a
    look before it silently skews aggregates.
    """
    hook = get_warehouse_hook()
    max_ts = hook.get_first("SELECT max(reading_ts) FROM raw.iot_sensor_readings;")[0]
    window_end = context["data_interval_end"]
    if max_ts is None:
        logger.warning("No IoT readings found in raw.iot_sensor_readings yet.")
        return
    lag = window_end - max_ts
    if lag > timedelta(hours=2):
        logger.warning("Sensor data is lagging by %s (max_ts=%s, window_end=%s)", lag, max_ts, window_end)


def validate_iot_aggregates(**context):
    """
    Runs iot_sensor_hourly_suite against agg_sensor_hourly for this window.
    batch_date is passed explicitly as data_interval_start.date() (not
    context["ds"]) to match how aggregate_hourly_window itself keys its
    run_audit row -- this DAG's batch unit is an hour, not a day.
    """
    window_start = context["data_interval_start"]
    validate_and_record(
        sql=VALIDATION_SQL,
        sql_params=(window_start,),
        suite_name=SUITE_NAME,
        specs=EXPECTATIONS,
        pipeline_name=PIPELINE_NAME,
        task_id="validate_iot_aggregates",
        context=context,
        batch_date=window_start.date(),
    )


with DAG(
    dag_id="iot_sensor_aggregation",
    description="IoT sensor telemetry -> hourly windowed aggregates",
    default_args={**DEFAULT_ARGS, "on_failure_callback": on_failure_alert},
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=2,  # hourly cadence can tolerate some overlap during backfill
    tags=["iot", "batch-etl", "windowed-aggregation", "data-quality"],
) as dag:

    freshness_check = PythonOperator(
        task_id="check_late_arriving_data",
        python_callable=check_late_arriving_data,
    )

    aggregate_task = PythonOperator(
        task_id="aggregate_hourly_window",
        python_callable=aggregate_hourly_window,
    )

    validate_task = PythonOperator(
        task_id="validate_iot_aggregates",
        python_callable=validate_iot_aggregates,
    )

    freshness_check >> aggregate_task >> validate_task
