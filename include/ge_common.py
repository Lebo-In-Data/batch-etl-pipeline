"""
Shared Great Expectations runner, used by all three DAGs' validation tasks.

Mirrors etl_common.py's pattern exactly: one module, three DAGs consume it,
using the same PostgresHook (warehouse_db conn) and the same
start_run/finish_run audit convention as every other task in this project.
The validation task gets its own run_audit row (task_id =
"validate_<domain>"), just like load/transform tasks do -- so
validation_results.run_audit_id always points at a real, independently
queryable audit row rather than reusing another task's.

Suite definitions are plain Python (see great_expectations/expectations/*.py)
rather than raw GE JSON, so severity ('hard' | 'soft') can live alongside
each expectation instead of needing a second lookup table.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from typing import Any

import great_expectations as gx

from etl_common import get_warehouse_hook, start_run, finish_run

logger = logging.getLogger(__name__)


@dataclass
class ExpectationSpec:
    """One expectation, with the severity tier that decides whether a
    failure gates the DAG or is just recorded."""
    expectation_type: str            # e.g. "expect_column_values_to_not_be_null"
    kwargs: dict[str, Any] = field(default_factory=dict)
    severity: str = "soft"           # "hard" or "soft"


@dataclass
class SuiteResult:
    all_passed: bool
    hard_failures: list[dict]
    soft_failures: list[dict]
    rows: list[dict]                 # flattened rows ready for validation_results insert


class HardExpectationFailure(Exception):
    """Raised when one or more hard-tier expectations fail. Caught by the
    calling task to produce a clean Airflow failure message rather than a
    raw GE stack trace, and to route into finish_run(status='failed')."""


def run_suite(
    df,
    suite_name: str,
    specs: list[ExpectationSpec],
    dag_id: str,
    task_id: str,
    logical_date: str,
    run_audit_id: int,
) -> SuiteResult:
    """Validate df against specs, tagging each result with its severity.
    Pure function -- does not touch the DB or raise; see
    validate_and_record for the task-facing entrypoint.

    Written against GX 0.18.x's Fluent API: context.sources (not
    context.data_sources, which is the 1.x-only name), build_batch_request
    + get_validator, and calling each expectation as a method directly on
    the validator rather than batch.validate(expectation).
    """
    context = gx.get_context(mode="ephemeral")

    data_source = context.sources.add_pandas(f"{dag_id}_pandas_src")
    data_asset = data_source.add_dataframe_asset(name=f"{suite_name}_asset")
    batch_request = data_asset.build_batch_request(dataframe=df)

    context.add_or_update_expectation_suite(expectation_suite_name=suite_name)
    validator = context.get_validator(batch_request=batch_request, expectation_suite_name=suite_name)

    rows: list[dict] = []
    hard_failures: list[dict] = []
    soft_failures: list[dict] = []

    for spec in specs:
        expectation_method = getattr(validator, spec.expectation_type)
        result = expectation_method(**spec.kwargs, result_format="SUMMARY")
        result_dict = result.to_json_dict() if hasattr(result, "to_json_dict") else dict(result)

        success = bool(result_dict.get("success"))
        result_block = result_dict.get("result", {}) or {}
        column = spec.kwargs.get("column")

        row = {
            "run_audit_id": run_audit_id,
            "dag_id": dag_id,
            "task_id": task_id,
            "logical_date": logical_date,
            "suite_name": suite_name,
            "expectation_type": spec.expectation_type,
            "column_name": column,
            "severity": spec.severity,
            "success": success,
            "unexpected_count": result_block.get("unexpected_count"),
            "unexpected_percent": result_block.get("unexpected_percent"),
            "element_count": result_block.get("element_count"),
            "result_detail": json.dumps(result_dict),
        }
        rows.append(row)

        if not success:
            (hard_failures if spec.severity == "hard" else soft_failures).append(row)

    return SuiteResult(
        all_passed=not hard_failures and not soft_failures,
        hard_failures=hard_failures,
        soft_failures=soft_failures,
        rows=rows,
    )


def record_results(rows: list[dict]) -> None:
    if not rows:
        return
    hook = get_warehouse_hook()
    target_fields = [
        "run_audit_id", "dag_id", "task_id", "logical_date", "suite_name",
        "expectation_type", "column_name", "severity", "success",
        "unexpected_count", "unexpected_percent", "element_count", "result_detail",
    ]
    values = [tuple(row[f] for f in target_fields) for row in rows]
    hook.insert_rows(
        table="etl_control.validation_results",
        rows=values,
        target_fields=target_fields,
        commit_every=100,
    )


def validate_and_record(
    sql: str,
    sql_params: tuple,
    suite_name: str,
    specs: list[ExpectationSpec],
    pipeline_name: str,
    task_id: str,
    context: dict,
    batch_date=None,
) -> SuiteResult:
    """Task-facing entrypoint: opens its own run_audit row (same convention
    as every load/transform task), loads the dataframe, validates,
    records results, and closes the run_audit row -- raising only on
    hard-tier failures so Airflow's existing retry/alert policy applies.

    batch_date defaults to context["ds"] (the DAG's logical date), matching
    ecommerce_orders_etl and finance_reconciliation. Pass it explicitly for
    DAGs that key off something else -- e.g. iot_sensor_aggregation uses
    data_interval_start.date() as its batch_date, not "ds".
    """
    dag_id = context["dag"].dag_id
    logical_date = context["ds"]
    effective_batch_date = batch_date if batch_date is not None else logical_date
    run_audit_id = start_run(pipeline_name, context["run_id"], task_id, batch_date=effective_batch_date)

    hook = get_warehouse_hook()
    try:
        df = hook.get_pandas_df(sql, parameters=sql_params)
        result = run_suite(df, suite_name, specs, dag_id, task_id, logical_date, run_audit_id)
        record_results(result.rows)

        if result.soft_failures:
            logger.warning(
                "%s: %d soft-tier expectation(s) failed (logged, not gating): %s",
                suite_name,
                len(result.soft_failures),
                [f["expectation_type"] for f in result.soft_failures],
            )

        if result.hard_failures:
            summary = ", ".join(
                f"{f['expectation_type']}(column={f['column_name']})" for f in result.hard_failures
            )
            error_message = f"{len(result.hard_failures)} hard-tier expectation(s) failed: {summary}"
            finish_run(run_audit_id, "failed", rows_extracted=len(df), error_message=error_message)
            raise HardExpectationFailure(f"{suite_name}: {error_message}")

        finish_run(run_audit_id, "success", rows_extracted=len(df))
        return result

    except HardExpectationFailure:
        raise
    except Exception as e:
        finish_run(run_audit_id, "failed", error_message=str(e))
        raise
