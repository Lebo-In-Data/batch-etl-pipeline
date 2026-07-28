-- etl_control.validation_results
-- One row per Great Expectations expectation, per DAG run.
-- FK's back to etl_control.run_audit so validation history joins cleanly
-- against the existing run/timing/row-count audit trail.

CREATE TABLE IF NOT EXISTS etl_control.validation_results (
    validation_id       BIGSERIAL PRIMARY KEY,
    run_audit_id         BIGINT NOT NULL REFERENCES etl_control.run_audit(id),

    dag_id               TEXT NOT NULL,
    task_id              TEXT NOT NULL,
    logical_date          DATE NOT NULL,

    suite_name           TEXT NOT NULL,
    expectation_type      TEXT NOT NULL,       -- e.g. expect_column_values_to_not_be_null
    column_name          TEXT,                 -- nullable: table-level expectations have no single column
    severity             TEXT NOT NULL CHECK (severity IN ('hard', 'soft')),

    success               BOOLEAN NOT NULL,
    unexpected_count       INTEGER,
    unexpected_percent      NUMERIC(6,3),
    element_count          INTEGER,

    result_detail          JSONB,               -- raw GE result dict for drill-down in Grafana/psql
    checked_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_validation_results_dag_date
    ON etl_control.validation_results (dag_id, logical_date);

CREATE INDEX IF NOT EXISTS ix_validation_results_success
    ON etl_control.validation_results (success, severity);

-- Convenience view: one row per DAG run summarizing pass/fail counts,
-- this is what the Grafana "validation pass rate" panel queries directly.
CREATE OR REPLACE VIEW etl_control.validation_run_summary AS
SELECT
    dag_id,
    logical_date,
    run_audit_id,
    count(*)                                   AS total_checks,
    count(*) FILTER (WHERE success)             AS passed_checks,
    count(*) FILTER (WHERE NOT success)          AS failed_checks,
    count(*) FILTER (WHERE NOT success AND severity = 'hard') AS hard_failures,
    count(*) FILTER (WHERE NOT success AND severity = 'soft') AS soft_failures,
    round(100.0 * count(*) FILTER (WHERE success) / NULLIF(count(*), 0), 2) AS pass_rate_pct,
    max(checked_at)                             AS checked_at
FROM etl_control.validation_results
GROUP BY dag_id, logical_date, run_audit_id;

-- Matches the grant pattern in init_warehouse.sql: this script runs as
-- 'postgres', but the DAGs connect as 'warehouse'.
GRANT ALL PRIVILEGES ON etl_control.validation_results TO warehouse;
GRANT ALL PRIVILEGES ON SEQUENCE etl_control.validation_results_validation_id_seq TO warehouse;
GRANT SELECT ON etl_control.validation_run_summary TO warehouse;
