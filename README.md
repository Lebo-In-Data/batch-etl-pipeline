# Batch ETL Pipeline — Airflow + Postgres (native, no Docker)

A local Airflow project with three DAGs across three data domains
(e-commerce, IoT, finance), covering three distinct batch patterns:
dimensional loading, windowed aggregation, and sequential reconciliation.
Built with retries, run auditing, and watermark-based backfilling as
first-class concerns rather than afterthoughts.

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

## Project structure

```
batch-etl-pipeline/
├── dags/
│   ├── ecommerce_orders_etl.py
│   ├── iot_sensor_aggregation.py
│   └── finance_reconciliation.py
├── include/
│   ├── etl_common.py          # shared retry/audit/watermark utilities
│   ├── seed_data.py           # generates realistic multi-day raw data
│   └── sql/init_warehouse.sql
├── tests/
│   └── test_dag_integrity.py  # DagBag-based DAG validation
├── docs/
│   ├── architecture.svg
│   └── engineering-notes.pdf  # design rationale, known constraints, verification log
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

## Data quality

Great Expectations is installed in the venv but not yet wired into these 3
DAGs. That integration is the next project in this series (Data Quality &
Observability Framework), which extends these DAGs directly.
