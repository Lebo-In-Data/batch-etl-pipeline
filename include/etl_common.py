"""
Shared utilities for reliability engineering across all DAGs in this project.

Centralizing this logic means every pipeline gets the same guarantees for free:
  - consistent retry/backoff behavior
  - a queryable audit trail of every task run (etl_control.run_audit)
  - watermark-based incremental processing that is safe to backfill
  - a single place to plug in real alerting (Slack/PagerDuty/email) later

Design note: this is intentionally framework-light (raw psycopg2 + Airflow
hooks) so it's easy to read end-to-end in a portfolio review, rather than
hiding behavior behind custom operators.
"""
from __future__ import annotations

import logging
from datetime import timedelta, datetime, timezone
from typing import Optional

from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

WAREHOUSE_CONN_ID = "warehouse_db"

# ---------------------------------------------------------------------------
# Standard reliability defaults applied to every DAG in this project.
# ---------------------------------------------------------------------------
DEFAULT_ARGS = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
    "execution_timeout": timedelta(minutes=30),
}


def get_warehouse_hook() -> PostgresHook:
    return PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)


# ---------------------------------------------------------------------------
# Run auditing — every extract/transform/load task writes a row here.
# This is what lets you answer "did last Tuesday's batch actually load 4,213
# rows, and did it retry?" without digging through Airflow log files.
# ---------------------------------------------------------------------------
def start_run(pipeline_name: str, dag_run_id: str, task_id: str, batch_date=None) -> int:
    hook = get_warehouse_hook()
    result = hook.get_first(
        """
        INSERT INTO etl_control.run_audit
            (pipeline_name, dag_run_id, task_id, batch_date, status, started_at)
        VALUES (%s, %s, %s, %s, 'running', now())
        RETURNING id;
        """,
        parameters=(pipeline_name, dag_run_id, task_id, batch_date),
    )
    return result[0]


def finish_run(
    audit_id: int,
    status: str,
    rows_extracted: Optional[int] = None,
    rows_loaded: Optional[int] = None,
    error_message: Optional[str] = None,
) -> None:
    hook = get_warehouse_hook()
    hook.run(
        """
        UPDATE etl_control.run_audit
        SET status = %s,
            rows_extracted = %s,
            rows_loaded = %s,
            error_message = %s,
            finished_at = now()
        WHERE id = %s;
        """,
        parameters=(status, rows_extracted, rows_loaded, error_message, audit_id),
    )


# ---------------------------------------------------------------------------
# Watermarks — enable both "process only what's new" incremental runs and
# safe backfills (an explicit batch_date on a manually triggered / backfilled
# DAG run always overrides the watermark).
# ---------------------------------------------------------------------------
def get_watermark(pipeline_name: str) -> Optional[datetime]:
    hook = get_warehouse_hook()
    result = hook.get_first(
        "SELECT last_run_ts FROM etl_control.watermarks WHERE pipeline_name = %s;",
        parameters=(pipeline_name,),
    )
    return result[0] if result else None


def set_watermark(pipeline_name: str, last_run_ts: datetime, batch_date=None) -> None:
    hook = get_warehouse_hook()
    hook.run(
        """
        INSERT INTO etl_control.watermarks (pipeline_name, last_run_ts, last_batch_date)
        VALUES (%s, %s, %s)
        ON CONFLICT (pipeline_name)
        DO UPDATE SET last_run_ts = EXCLUDED.last_run_ts,
                      last_batch_date = EXCLUDED.last_batch_date;
        """,
        parameters=(pipeline_name, last_run_ts, batch_date),
    )


# ---------------------------------------------------------------------------
# Alerting hook. In a real deployment this posts to Slack/PagerDuty/email.
# Kept as a structured log line here so it's zero-dependency and the
# integration point is obvious and swappable.
# ---------------------------------------------------------------------------
def on_failure_alert(context: dict) -> None:
    task_instance = context.get("task_instance")
    dag_id = context.get("dag").dag_id if context.get("dag") else "unknown_dag"
    exception = context.get("exception")
    logger.error(
        "ALERT: pipeline=%s task=%s try=%s/%s exception=%s",
        dag_id,
        task_instance.task_id if task_instance else "unknown_task",
        task_instance.try_number if task_instance else "?",
        task_instance.max_tries + 1 if task_instance else "?",
        exception,
    )
    # Plug real alerting here, e.g.:
    # SlackWebhookHook(slack_webhook_conn_id="slack_alerts").send(text=...)
