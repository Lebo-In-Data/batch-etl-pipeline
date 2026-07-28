"""
Expectation suite for finance_reconciliation, run against
warehouse.daily_account_reconciliation for the DAG's business_date.

VALIDATION_SQL self-joins each account's row for this business_date against
its own row for business_date - 1, so the suite can check the continuity
constraint documented in the DAG itself: opening_balance for day D must
equal closing_balance from day D-1. reconcile_day() only checks
opening - debits + credits == closing_balance *within* a single day; it has
no way to catch a continuity break across days, which is exactly the kind
of thing a separate DQ layer is for.

Severity rationale:
  hard -> anything that means the reconciliation is wrong, not just unusual
          (reconciled=false, arithmetic mismatch, broken day-to-day
          continuity)
  soft -> volume sanity only
"""

from ge_common import ExpectationSpec

SUITE_NAME = "finance_reconciliation_suite"

VALIDATION_SQL = """
    SELECT
        cur.account_id,
        cur.business_date,
        cur.opening_balance,
        cur.total_debits,
        cur.total_credits,
        cur.closing_balance,
        cur.txn_count,
        cur.reconciled,
        (cur.opening_balance - cur.total_debits + cur.total_credits) AS expected_closing_balance,
        prev.closing_balance AS prev_closing_balance
    FROM warehouse.daily_account_reconciliation cur
    LEFT JOIN warehouse.daily_account_reconciliation prev
        ON prev.account_id = cur.account_id
        AND prev.business_date = cur.business_date - INTERVAL '1 day'
    WHERE cur.business_date = %s
"""

EXPECTATIONS: list[ExpectationSpec] = [
    # --- hard: the reconciliation must actually be correct ---
    ExpectationSpec(
        expectation_type="expect_column_values_to_not_be_null",
        kwargs={"column": "account_id"},
        severity="hard",
    ),
    ExpectationSpec(
        # reconcile_day() already raises AirflowException on a mismatch
        # before it would leave reconciled=false unaddressed, but this
        # asserts it independently rather than trusting the load task's
        # own judgment of itself.
        expectation_type="expect_column_values_to_be_in_set",
        kwargs={"column": "reconciled", "value_set": [True]},
        severity="hard",
    ),
    ExpectationSpec(
        # closing_balance must equal opening - debits + credits.
        expectation_type="expect_column_pair_values_to_be_equal",
        kwargs={"column_A": "closing_balance", "column_B": "expected_closing_balance"},
        severity="hard",
    ),
    ExpectationSpec(
        # Continuity: today's opening_balance must equal yesterday's
        # closing_balance. ignore_row_if handles an account's very first
        # business_date, where there is no previous row (prev_closing_balance
        # is NULL) -- that's an expected gap, not a break in continuity.
        expectation_type="expect_column_pair_values_to_be_equal",
        kwargs={
            "column_A": "opening_balance",
            "column_B": "prev_closing_balance",
            "ignore_row_if": "either_value_is_missing",
        },
        severity="hard",
    ),

    # --- soft: volume sanity only ---
    ExpectationSpec(
        expectation_type="expect_table_row_count_to_be_between",
        kwargs={"min_value": 1, "max_value": 100_000},
        severity="soft",
    ),
    ExpectationSpec(
        expectation_type="expect_column_values_to_be_between",
        kwargs={"column": "txn_count", "min_value": 0, "max_value": None},
        severity="soft",
    ),
]
