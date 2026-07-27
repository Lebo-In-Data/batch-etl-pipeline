#!/usr/bin/env bash
# Source this before any airflow/psql command: `source env.sh`
# (Makefile targets already do this for you internally.)

# Repo root doubles as AIRFLOW_HOME -- Airflow's default layout expects
# dags/, plugins/, logs/ under AIRFLOW_HOME, and this repo already has
# dags/ and plugins/ at its root, so no symlinking needed.
export AIRFLOW_HOME="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Activate the venv explicitly rather than assuming the calling shell
# already has it active -- each `make` target runs in its own subshell.
if [ -f "${AIRFLOW_HOME}/.venv/bin/activate" ]; then
    source "${AIRFLOW_HOME}/.venv/bin/activate"
fi

export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__LOAD_EXAMPLES=false
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=false

# Airflow's own metadata DB (separate database from the application warehouse)
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:5432/airflow_meta"

# Registers a connection with conn_id="warehouse_db" (env var name maps to
# AIRFLOW_CONN_<CONN_ID UPPERCASED>) -- this is the DB the DAGs read/write.
export AIRFLOW_CONN_WAREHOUSE_DB="postgresql://warehouse:warehouse@localhost:5432/warehouse"

# Also used directly by include/seed_data.py when run outside Airflow.
export WAREHOUSE_DSN="postgresql://warehouse:warehouse@localhost:5432/warehouse"
