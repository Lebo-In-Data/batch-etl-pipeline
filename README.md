# Batch ETL Pipeline — Airflow + Postgres (native, no Docker)

A local Airflow project with three DAGs across three data domains
(e-commerce, IoT, finance), built to demonstrate reliability engineering —
not just "extract, transform, load" as a happy-path demo.

Runs natively inside WSL2 (no Docker required). A Docker Compose path is
also included under `docker/` for later if you get Docker set up, but
everything below assumes native install.

![Architecture](docs/architecture.svg)

## Why three domains in one project

Rather than one DAG copy-pasted three times, each DAG models a genuinely
different batch pattern:

| DAG | Domain | Pattern | Schedule |
|---|---|---|---|
| `ecommerce_orders_etl` | E-commerce orders | Dimensional load (dim + fact), idempotent upsert on `order_id` | `@daily` |
| `iot_sensor_aggregation` | IoT sensor telemetry | Windowed batch aggregation over high-volume raw events | `@hourly` |
| `finance_reconciliation` | Financial transactions | Sequential daily reconciliation with a hard correctness gate | `@daily` |

All three share one reliability layer (`include/etl_common.py`):

- **Retries**: 3 attempts, exponential backoff (2 min → up to 20 min), 30 min execution timeout per task
- **Failure alerting**: a structured `on_failure_callback` on every task (logs today; the integration point for Slack/PagerDuty is a single function — see `on_failure_alert`)
- **Run auditing**: every task run is logged to `etl_control.run_audit` (rows extracted/loaded, status, timing, error message) — queryable without digging through Airflow log files
- **Watermarks + logical-date processing**: DAGs process their Airflow *logical date* (`context["ds"]` / `data_interval_start`), not wall-clock "now" — this is what makes backfills correct rather than a footgun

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
│   └── architecture.svg
├── scripts/
│   └── setup_wsl2.sh          # one-time native install
├── docker/                    # optional alternate path if Docker becomes available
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

Seed realistic data (7 days by default) so the DAGs have something to process:

```bash
make seed
```

Unpause the 3 DAGs in the UI (or `source env.sh && airflow dags unpause <dag_id>`) and let them run, or trigger manually.

Run the test suite:

```bash
make test
```

Stop the daemons when you're done:

```bash
make stop
```

`make status` shows whether webserver/scheduler are currently running;
`make logs` tails both log files.

## What `make setup` actually does

`scripts/setup_wsl2.sh` is idempotent and does, in order:

1. `apt-get install postgresql python3-venv libpq-dev ...`
2. Creates two Postgres roles/databases on the **same local Postgres server**: `airflow_meta` (Airflow's own metadata — separate from application data) and `warehouse` (the actual data being pipelined)
3. Applies `include/sql/init_warehouse.sql` to the `warehouse` database (raw/warehouse/etl_control schemas)
4. Creates a `.venv` and installs Airflow 2.9.3 pinned against the upstream constraints file for your Python version (avoids the classic Airflow dependency-hell install)
5. Runs `airflow db migrate` and creates the `admin`/`admin` user

`env.sh` (sourced automatically by every `make` target) sets `AIRFLOW_HOME` to the repo root itself — Airflow's default layout already expects `dags/`, `plugins/`, `logs/` there, and this repo's structure matches it, so no symlinking is needed.

## Testing retries & backfills (the part that actually matters)

**Retries — what's configured vs. what we actually observed live**: every task
has `retries=3` with exponential backoff (see `include/etl_common.py`), and
`etl_control.run_audit` is designed to capture a `failed` row followed by a
`success` row for the same pipeline/date when a transient failure like a
brief DB blip resolves mid-backoff.

In practice, testing this by stopping Postgres for an extended period (long
enough to observe in the UI) surfaced a more important finding than a clean
retry: **the scheduler process itself does not survive a full metadata-DB
outage.** When Postgres was down long enough, the scheduler daemon crashed
outright rather than retrying its own connection — its pidfile disappeared,
and it had to be manually restarted (`make stop && make start`) once
Postgres was back. Task-level retries only help once the scheduler itself
is alive to observe and re-queue them.

This is a real, common gap in local/manual Airflow deployments, not a bug in
this project's DAGs — in production this is normally solved by running the
scheduler under a process supervisor (systemd with `Restart=on-failure`,
Kubernetes' pod restart policy, etc.) so it comes back automatically rather
than needing a human to notice and restart it. Worth being able to speak to
this distinction directly: task retries handle *transient* failures within
a running scheduler; scheduler supervision handles the scheduler *itself*
going down.

To reproduce: stop Postgres (`sudo service postgresql stop`), wait, then
check `make status` — the scheduler pidfile will be gone. Restart both with
`make stop && make start`.

**Backfills**: because every DAG keys off its logical date rather than
`now()`, backfilling is safe and idempotent:

```bash
make backfill-orders    # airflow dags backfill ecommerce_orders_etl -s 2026-01-01 -e 2026-01-05
make backfill-finance   # airflow dags backfill finance_reconciliation -s 2026-01-01 -e 2026-01-05
```

Run either command twice in a row — row counts in `warehouse.fact_orders` /
`warehouse.daily_account_reconciliation` won't double, because both DAGs
upsert on their natural keys rather than blindly appending.

**Known constraint, not a bug**: `finance_reconciliation` computes each day's
`opening_balance` from the *previous* day's `closing_balance` already in the
warehouse (not recomputed from raw deltas). This means backfills for this
DAG must run in ascending date order — reflected in `max_active_runs=1` and
called out explicitly in the DAG's docstring. This mirrors how real
ledger-style reconciliation systems behave, not an oversight.

## Data quality note

Great Expectations is installed in the venv but not yet wired into these 3
DAGs — that's the scope of the next project in this portfolio series (Data
Quality & Observability Framework), which bolts directly onto these DAGs
while this context is still fresh.

## Design decisions worth calling out in an interview

- **LocalExecutor, not CeleryExecutor/KubernetesExecutor**: this project
  demonstrates DAG design and reliability patterns, not distributed task
  execution infrastructure — LocalExecutor still gives real parallelism
  across tasks/DAGs without the operational overhead of a broker.
- **Raw psycopg2/PostgresHook over custom operators**: keeps every task's
  logic readable top-to-bottom in one file rather than hidden behind
  abstractions, which matters more for a portfolio review than it would in
  a large production codebase.
- **Two logically separate databases on one Postgres server** (`airflow_meta`
  vs. `warehouse`): mirrors real deployments where Airflow's own state is
  never the same database as the data it's orchestrating, without needing
  two server processes for local dev.
- **`etl_control` schema as a first-class citizen**: watermarks and audit
  logs are modeled as real tables, not scattered across XComs or log
  parsing — so "what happened in last Tuesday's run" is a SQL query, not a
  spelunking exercise.
- **Native WSL2 over Docker**: Airflow doesn't officially support running on
  native Windows at all — WSL2 is doing the job a Linux container would do,
  just without the isolation/portability trade-offs of Docker. Worth being
  able to explain this distinction plainly if asked.
