# Batch ETL Pipeline — Airflow + Postgres (native, no Docker)

A local Airflow project with three DAGs across three data domains
(e-commerce, IoT, finance), covering three distinct batch patterns:
dimensional loading, windowed aggregation, and sequential reconciliation.
Built with retries, run auditing, watermark-based backfilling, and
severity-tiered data quality validation as first-class concerns rather
than afterthoughts.

Runs natively inside WSL2 (no Docker required). A Docker Compose path is
also included under `docker/` for environments where Docker is available.

![Architecture](docs/architecture.svg)

The Airflow UI showing all 3 DAGs active with successful run history:

![Airflow UI — DAGs overview](docs/screenshot-airflow-ui.png)

## DAGs

| DAG | Domain | Pattern | Schedule |
|---|---|---|---|
| `ecommerce_orders_etl` | E-commerce orders | Dimensional load (dim + fact), idempotent upsert on `order_id` | `@daily` |
| `iot_sensor_aggregation` | IoT sensor telemetry | Windowed batch aggregation over high-volume raw events | `@hourly` |
| `finance_reconciliation` | Financial transactions | Sequential daily reconciliation with a correctness gate | `@daily` |

All three share one reliability layer (`include/etl_common.py`):

- **Retries**: 3 attempts, exponential backoff (2 min → up to 20 min), 30 min execution timeout per task
- **Failure alerting**: a structured `on_failure_callback` on every task (currently logs; the integration point for Slack/PagerDuty is a single function — see `on_failure_alert`)
- **Run auditing**: every task run is logged to `etl_control.run_audit` (rows extracted/loaded, status, timing, error message)
- **Watermarks + logical-date processing**: DAGs process their Airflow *logical date* (`context["ds"]` / `data_interval_start`), not wall-clock "now," which is what makes backfills safe
- **Data quality**: every DAG's load task is followed by a validation task (`include/ge_common.py`) running a severity-tiered Great Expectations suite — see [Data quality and observability](#data-quality-and-observability) below

## Project structure

```
batch-etl-pipeline/
├── dags/
│   ├── ecommerce_orders_etl.py
│   ├── iot_sensor_aggregation.py
│   └── finance_reconciliation.py
├── include/
│   ├── etl_common.py          # shared retry/audit/watermark utilities
│   ├── ge_common.py           # shared Great Expectations runner (severity tiers, result logging)
│   ├── seed_data.py           # generates realistic multi-day raw data
│   └── sql/
│       ├── init_warehouse.sql
│       └── init_validation_results.sql
├── great_expectations/
│   └── expectations/
│       ├── ecommerce_orders_suite.py
│       ├── iot_sensor_hourly_suite.py
│       └── finance_reconciliation_suite.py
├── tests/
│   └── test_dag_integrity.py  # DagBag-based DAG validation
├── docs/
│   ├── architecture.svg
│   ├── dq-architecture.svg     # data quality pipeline flow
│   ├── dq-schema.svg           # validation_results / run_audit schema
│   ├── engineering-notes.pdf  # design rationale, known constraints, verification log
│   ├── grafana-dashboard.json # exported dashboard model, importable as-is
│   └── screenshot-*.png
├── scripts/
│   └── setup_wsl2.sh          # one-time native install
├── docker/                    # optional alternate path if Docker is available
├── env.sh                     # sourced by every Makefile target
└── Makefile
```

## Requirements

- Windows with WSL2 installed (Ubuntu recommended)
- All commands below run **inside your WSL2 Ubuntu shell**, not PowerShell/cmd

## Quickstart

```bash
git clone <your-repo-url> && cd batch-etl-pipeline
make setup      # one-time: installs Postgres + Python venv + Airflow natively
source .venv/bin/activate
make start      # starts webserver + scheduler as background daemons
```

- Airflow UI: http://localhost:8080 (`admin` / `admin`)
- Warehouse Postgres: `localhost:5432`, database `warehouse` (`warehouse`/`warehouse`) — `make psql-warehouse` or connect with DBeaver, etc.

Seed realistic data (7 days by default):

```bash
make seed
```

Unpause the 3 DAGs in the UI (or `source env.sh && airflow dags unpause <dag_id>`) and let them run on schedule, or trigger manually.

Run the test suite:

```bash
make test
```

Stop the daemons when done:

```bash
make stop
```

`make status` shows whether webserver/scheduler are currently running;
`make logs` tails both log files.

## What `make setup` does

`scripts/setup_wsl2.sh` is idempotent and, in order:

1. Installs Postgres and build dependencies via `apt-get`
2. Creates two Postgres roles/databases on the same local Postgres server: `airflow_meta` (Airflow's own metadata, kept separate from application data) and `warehouse` (the data being pipelined)
3. Applies `include/sql/init_warehouse.sql` to the `warehouse` database (raw/warehouse/etl_control schemas, plus grants for the `warehouse` role)
4. Creates a `.venv` and installs Airflow 2.9.3 pinned against the upstream constraints file for Python 3.12
5. Runs `airflow db migrate` and creates the `admin`/`admin` user

`env.sh` (sourced automatically by every `make` target) sets `AIRFLOW_HOME` to the repo root — Airflow's default layout already expects `dags/`, `plugins/`, `logs/` there, and this repo's structure matches it.

## Retries and backfills

Every task retries 3 times with exponential backoff on transient failures.
`etl_control.run_audit` records the outcome of every task run, including
failures and their error messages, so pipeline history is a SQL query
rather than a log-file search.

Because every DAG keys off its logical date rather than `now()`, backfills
are safe and idempotent:

```bash
make backfill-orders    # airflow dags backfill ecommerce_orders_etl -s 2026-01-01 -e 2026-01-05
make backfill-finance   # airflow dags backfill finance_reconciliation -s 2026-01-01 -e 2026-01-05
```

Running either command twice in a row does not duplicate rows in
`warehouse.fact_orders` / `warehouse.daily_account_reconciliation`, since
both DAGs upsert on their natural keys rather than appending.

`finance_reconciliation` has one constraint worth knowing before backfilling
it: it computes each day's `opening_balance` from the *previous* day's
`closing_balance` already in the warehouse, not recomputed from raw deltas.
Backfills for this DAG must therefore run in ascending date order —
reflected in `max_active_runs=1` and documented in the DAG's own docstring.

See `docs/engineering-notes.pdf` for the fuller design rationale, a known
scheduler-supervision gap identified during testing, and a verification log
from the initial deployment.

## Data quality and observability

Each DAG's load task is followed by a validation task that runs a Great
Expectations suite against the table it just wrote, for that DAG's logical
date. Results are written to `etl_control.validation_results`, and a
Grafana dashboard reads directly from Postgres — no separate metrics
pipeline.

![Data quality architecture](docs/dq-architecture.svg)

### Severity tiers

Every expectation in a suite is tagged `hard` or `soft`. This distinction
is deliberate rather than uniform pass/fail, because a single validation
mode doesn't fit every kind of check:

| Tier | Behavior | Used for |
|---|---|---|
| `hard` | Raises `HardExpectationFailure`; the task fails and the DAG's existing retry/alert policy applies | Anything that would corrupt correctness if it passed silently — null/duplicate keys, negative amounts, broken cross-day continuity |
| `soft` | Logged to `validation_results`; the task and DAG continue normally | Informational checks expected to fluctuate — row-count ranges, status-value drift, mean sanity bounds |

`finance_reconciliation`'s suite is the one place every expectation is
hard-tier: a wrong reconciliation is a correctness bug, not something to
log and move past. Its suite also adds a check the DAG's own arithmetic
gate cannot make on its own — that a given day's `opening_balance`
actually equals the *previous* day's `closing_balance` — by self-joining
each account's row against the prior business date.

`iot_sensor_aggregation`'s suite checks the aggregate's internal
consistency (e.g. `min_value <= max_value` within the same window) rather
than duplicating the DAG's own `check_late_arriving_data` freshness guard.

### Schema

`etl_control.validation_results` holds one row per expectation per run,
foreign-keyed to the existing `run_audit` table so validation history
joins directly against the timing/row-count audit trail already in place.
`validation_run_summary` is a view over it that pre-aggregates pass rate
and hard/soft failure counts — the query every Grafana panel runs against.

![Schema](docs/dq-schema.svg)

```sql
SELECT expectation_type, severity, success
FROM etl_control.validation_results
WHERE dag_id = 'finance_reconciliation'
ORDER BY checked_at DESC;
```

![Validation query result](docs/screenshot-validation-results.png)

Each DAG's Grid view shows the validation task as a normal third step
after load, using the same color coding as any other task:

![Validation task in the Airflow Grid view](docs/screenshot-dag-validation-task.png)

### Grafana dashboard

A Grafana instance (native install, `apt.grafana.com`) connects directly
to the `warehouse` Postgres database as a data source. Five panels cover
both pipeline reliability and data quality in one place:

| Panel | Source | Shows |
|---|---|---|
| DAG Success Rate (7 days) | `run_audit` | Bar gauge, % successful runs per pipeline |
| Task Duration Trend (7 days) | `run_audit` | Time series, `finished_at - started_at` per pipeline |
| Validation Pass Rate (7 days) | `validation_run_summary` | Bar gauge, % expectations passed per DAG |
| Hard vs Soft Failures (30 days) | `validation_run_summary` | Bar chart, failure counts per DAG per day |
| Rows Processed Trend (30 days) | `run_audit` | Time series, `rows_loaded` per pipeline |

![Grafana dashboard](docs/screenshot-grafana-dashboard.png)

The dashboard itself is exported as `docs/grafana-dashboard.json` — all 5
panels, their queries, thresholds, and layout, as actual config rather
than just a screenshot. To reproduce it on a fresh Grafana instance:
**Dashboards → New → Import**, upload the JSON, and point it at the
`warehouse` PostgreSQL data source set up in the step below.

### Setup

Great Expectations is already in the venv from `make setup`. To add the
validation schema to an existing install:

```bash
make psql-warehouse < include/sql/init_validation_results.sql
```

Grafana is a separate native install (not managed by this repo's
Makefile):

```bash
sudo apt-get install -y apt-transport-https software-properties-common wget
sudo mkdir -p /etc/apt/keyrings
sudo wget -O /etc/apt/keyrings/grafana.asc https://apt.grafana.com/gpg-full.key
sudo chmod 644 /etc/apt/keyrings/grafana.asc
echo "deb [signed-by=/etc/apt/keyrings/grafana.asc] https://apt.grafana.com stable main" | sudo tee /etc/apt/sources.list.d/grafana.list
sudo apt-get update && sudo apt-get install -y grafana
sudo service grafana-server start
```

Grafana UI: `http://localhost:3000` (`admin`/`admin` on first login).
Add a PostgreSQL data source pointing at `localhost:5432`, database
`warehouse`, same credentials as the DAGs use.

Great Expectations version in this repo is 0.18.19, which uses the
`context.sources` / `get_validator()` API rather than the newer 1.x
`context.data_sources` API — worth checking before assuming any GE code
found elsewhere online will match this version's method names.
