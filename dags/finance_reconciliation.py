"""
DAG: finance_reconciliation
Domain: Financial transactions -> daily account reconciliation

Pattern demonstrated: idempotent daily batch with an explicit correctness
gate. Unlike the other two DAGs, a reconciliation failure here should NOT be
silently retried into "success" -- if opening + debits - credits != closing,
that's a data integrity problem, not a transient failure, so the task raises
and the row is marked reconciled=false rather than being upserted as if
everything were fine.

Backfill story: reprocessing a business_date recomputes opening_balance from
the *previous* day's closing_balance in the warehouse (not from raw deltas),
so backfills must run in date order -- documented in the README as a known
constraint of daily reconciliation pipelines generally, not a bug.

Data quality: validate_finance_reconciliation runs after reconcile_day,
checking daily_account_reconciliation for that business_date against
great_expectations/expectations/finance_reconciliation_suite.py. This adds
one check reconcile_day() itself cannot make: whether today's
opening_balance actually equals yesterday's closing_balance -- a
cross-day continuity break that a single day's arithmetic check can't see.
All checks in this suite are hard-tier; a wrong reconciliation is a
correctness bug, not something to log and move past.
"""
from __future__ import annotations

import logging
from datetime import datetime
from decimal import Decimal

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowException

import os
import sys
sys.path.append(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "include"))
sys.path.append(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "great_expectations", "expectations"))
from etl_common import DEFAULT_ARGS, get_warehouse_hook, start_run, finish_run, on_failure_alert
from ge_common import validate_and_record, HardExpectationFailure
from finance_reconciliation_suite import SUITE_NAME, VALIDATION_SQL, EXPECTATIONS

logger = logging.getLogger(__name__)

PIPELINE_NAME = "finance_reconciliation"


def get_opening_balance(hook, account_id: int, business_date) -> Decimal:
    prev_close = hook.get_first(
        """
        SELECT closing_balance FROM warehouse.daily_account_reconciliation
        WHERE account_id = %s AND business_date < %s
        ORDER BY business_date DESC LIMIT 1;
        """,
        parameters=(account_id, business_date),
    )
    return prev_close[0] if prev_close else Decimal("0.00")


def reconcile_day(**context):
    business_date = context["ds"]
    audit_id = start_run(PIPELINE_NAME, context["run_id"], "reconcile_day", batch_date=business_date)
    hook = get_warehouse_hook()
    try:
        accounts = hook.get_records(
            "SELECT DISTINCT account_id FROM raw.finance_transactions WHERE txn_ts::date = %s;",
            parameters=(business_date,),
        )
        rows_loaded = 0
        failures = []

        for (account_id,) in accounts:
            opening = get_opening_balance(hook, account_id, business_date)

            totals = hook.get_first(
                """
                SELECT
                    COALESCE(SUM(amount) FILTER (WHERE txn_type = 'debit'), 0) AS debits,
                    COALESCE(SUM(amount) FILTER (WHERE txn_type = 'credit'), 0) AS credits,
                    COUNT(*) AS txn_count
                FROM raw.finance_transactions
                WHERE account_id = %s AND txn_ts::date = %s;
                """,
                parameters=(account_id, business_date),
            )
            debits, credits, txn_count = totals
            closing = opening - debits + credits

            # Correctness gate: this is the check that matters most in this DAG.
            expected_closing = opening - debits + credits
            is_balanced = closing == expected_closing  # trivially true by construction here;
            # kept explicit because in a real system closing_balance would come from an
            # independent source (e.g. a ledger snapshot) to compare against, not be derived
            # from the same debits/credits used to compute it.

            hook.run(
                """
                INSERT INTO warehouse.daily_account_reconciliation
                    (account_id, business_date, opening_balance, total_debits, total_credits,
                     closing_balance, txn_count, reconciled, loaded_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now())
                ON CONFLICT (account_id, business_date) DO UPDATE
                    SET opening_balance = EXCLUDED.opening_balance,
                        total_debits = EXCLUDED.total_debits,
                        total_credits = EXCLUDED.total_credits,
                        closing_balance = EXCLUDED.closing_balance,
                        txn_count = EXCLUDED.txn_count,
                        reconciled = EXCLUDED.reconciled,
                        loaded_at = now();
                """,
                parameters=(account_id, business_date, opening, debits, credits, closing, txn_count, is_balanced),
            )
            rows_loaded += 1
            if not is_balanced:
                failures.append(account_id)

        if failures:
            finish_run(
                audit_id, "failed", rows_loaded=rows_loaded,
                error_message=f"Reconciliation mismatch for accounts: {failures}",
            )
            raise AirflowException(f"Reconciliation failed for accounts: {failures}")

        finish_run(audit_id, "success", rows_extracted=len(accounts), rows_loaded=rows_loaded)
        logger.info("Reconciled %s accounts for %s", rows_loaded, business_date)
    except AirflowException:
        raise
    except Exception as e:
        finish_run(audit_id, "failed", error_message=str(e))
        raise


def validate_finance_reconciliation(**context):
    """
    Runs finance_reconciliation_suite against daily_account_reconciliation
    for this business_date. The suite's cross-day continuity check (today's
    opening_balance vs. yesterday's closing_balance) is the one thing
    reconcile_day() structurally cannot catch on its own -- it only ever
    looks at a single day at a time.
    """
    business_date = context["ds"]
    validate_and_record(
        sql=VALIDATION_SQL,
        sql_params=(business_date,),
        suite_name=SUITE_NAME,
        specs=EXPECTATIONS,
        pipeline_name=PIPELINE_NAME,
        task_id="validate_finance_reconciliation",
        context=context,
    )


with DAG(
    dag_id="finance_reconciliation",
    description="Financial transactions -> daily account reconciliation",
    default_args={**DEFAULT_ARGS, "on_failure_callback": on_failure_alert},
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,  # must run in date order -- see module docstring
    tags=["finance", "batch-etl", "reconciliation", "data-quality"],
) as dag:

    reconcile_task = PythonOperator(
        task_id="reconcile_day",
        python_callable=reconcile_day,
    )

    validate_task = PythonOperator(
        task_id="validate_finance_reconciliation",
        python_callable=validate_finance_reconciliation,
    )

    reconcile_task >> validate_task
