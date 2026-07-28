"""
Expectation suite for ecommerce_orders_etl, run against
warehouse.fact_orders for the DAG's logical date.

Severity rationale:
  hard -> would corrupt the upsert if it passed silently (null/duplicate
          order_id, missing customer FK, negative amounts)
  soft -> informational / expected to fluctuate day to day
"""

from ge_common import ExpectationSpec

SUITE_NAME = "ecommerce_orders_suite"

VALIDATION_SQL = """
    SELECT *
    FROM warehouse.fact_orders
    WHERE order_date = %s
"""

EXPECTATIONS: list[ExpectationSpec] = [
    # --- hard: upsert-key integrity ---
    ExpectationSpec(
        expectation_type="expect_column_values_to_not_be_null",
        kwargs={"column": "order_id"},
        severity="hard",
    ),
    ExpectationSpec(
        expectation_type="expect_column_values_to_be_unique",
        kwargs={"column": "order_id"},
        severity="hard",
    ),
    ExpectationSpec(
        expectation_type="expect_column_values_to_not_be_null",
        kwargs={"column": "customer_id"},
        severity="hard",
    ),
    ExpectationSpec(
        expectation_type="expect_column_values_to_be_between",
        kwargs={"column": "total_amount", "min_value": 0, "max_value": None},
        severity="hard",
    ),

    # --- soft: informational, expected to fluctuate ---
    ExpectationSpec(
        expectation_type="expect_table_row_count_to_be_between",
        kwargs={"min_value": 1, "max_value": 100_000},
        severity="soft",
    ),
    ExpectationSpec(
        # include/seed_data.py currently only ever inserts "completed".
        # Widened slightly for forward-compatibility; tighten back to just
        # ["completed"] if that's genuinely the only status this domain emits,
        # or extend this list if/when the source starts sending others.
        expectation_type="expect_column_values_to_be_in_set",
        kwargs={"column": "status", "value_set": ["completed", "pending", "cancelled", "refunded"]},
        severity="soft",
    ),
    ExpectationSpec(
        expectation_type="expect_column_mean_to_be_between",
        kwargs={"column": "total_amount", "min_value": 1, "max_value": 10_000},
        severity="soft",
    ),
]
