"""
Expectation suite for iot_sensor_aggregation, run against
warehouse.agg_sensor_hourly for the DAG's window_start.

Note: check_late_arriving_data (in the DAG itself) already covers
freshness/staleness, so this suite doesn't duplicate that -- it focuses on
aggregate-level integrity of what actually got written.

Severity rationale:
  hard -> the aggregate itself is internally inconsistent or malformed
          (nulls in grouping keys, min > max, an unrecognized metric)
  soft -> volume/count sanity, which can legitimately vary a lot hour to hour
"""

from ge_common import ExpectationSpec

SUITE_NAME = "iot_sensor_hourly_suite"

VALIDATION_SQL = """
    SELECT *
    FROM warehouse.agg_sensor_hourly
    WHERE window_start = %s
"""

EXPECTATIONS: list[ExpectationSpec] = [
    # --- hard: aggregate-level integrity ---
    ExpectationSpec(
        expectation_type="expect_column_values_to_not_be_null",
        kwargs={"column": "device_id"},
        severity="hard",
    ),
    ExpectationSpec(
        # raw.iot_sensor_readings.metric comment documents these 3 values;
        # an unrecognized metric here means either a new sensor type
        # shipped without updating this suite, or a corrupted read.
        expectation_type="expect_column_values_to_be_in_set",
        kwargs={"column": "metric", "value_set": ["temperature", "humidity", "vibration"]},
        severity="hard",
    ),
    ExpectationSpec(
        expectation_type="expect_column_values_to_not_be_null",
        kwargs={"column": "reading_count"},
        severity="hard",
    ),
    ExpectationSpec(
        # a window row only exists because readings were grouped into it,
        # so reading_count should never be <= 0 by construction -- if it is,
        # something upstream of the aggregation query is broken.
        expectation_type="expect_column_values_to_be_between",
        kwargs={"column": "reading_count", "min_value": 1, "max_value": None},
        severity="hard",
    ),
    ExpectationSpec(
        # min_value must never exceed max_value for the same window --
        # a violation here means the aggregation itself is wrong, not the
        # underlying sensor data.
        expectation_type="expect_column_pair_values_a_to_be_greater_than_b",
        kwargs={"column_A": "max_value", "column_B": "min_value", "or_equal": True},
        severity="hard",
    ),

    # --- soft: volume/count sanity, expected to vary hour to hour ---
    ExpectationSpec(
        expectation_type="expect_table_row_count_to_be_between",
        kwargs={"min_value": 1, "max_value": 10_000},
        severity="soft",
    ),
    ExpectationSpec(
        expectation_type="expect_column_values_to_be_between",
        kwargs={"column": "reading_count", "min_value": 1, "max_value": 50_000},
        severity="soft",
    ),
]
