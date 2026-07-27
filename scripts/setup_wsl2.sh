#!/usr/bin/env bash
# One-time setup for running this project natively inside WSL2 (Ubuntu).
# Run once from the repo root: bash scripts/setup_wsl2.sh
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

echo "==> Installing Postgres + build deps (will prompt for sudo password)"
sudo apt-get update -qq
sudo apt-get install -y postgresql postgresql-contrib python3-venv python3-pip libpq-dev build-essential

echo "==> Starting Postgres"
sudo service postgresql start

echo "==> Creating Postgres roles + databases (airflow_meta, warehouse)"
# Idempotent: DO blocks skip creation if the role/db already exists.
sudo -u postgres psql -v ON_ERROR_STOP=1 <<'SQL'
DO $$
BEGIN
   IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'airflow') THEN
      CREATE ROLE airflow LOGIN PASSWORD 'airflow';
   END IF;
   IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'warehouse') THEN
      CREATE ROLE warehouse LOGIN PASSWORD 'warehouse';
   END IF;
END
$$;
SELECT 'CREATE DATABASE airflow_meta OWNER airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow_meta')\gexec
SELECT 'CREATE DATABASE warehouse OWNER warehouse'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'warehouse')\gexec
SQL

echo "==> Applying warehouse schema (raw / warehouse / etl_control)"
sudo -u postgres psql -d warehouse -v ON_ERROR_STOP=1 < "$REPO_ROOT/include/sql/init_warehouse.sql"

echo "==> Installing Python 3.12 (system Python may be newer than Airflow 2.9.3 supports)"
sudo apt-get install -y software-properties-common
sudo add-apt-repository -y ppa:deadsnakes/ppa
sudo apt-get update -qq
sudo apt-get install -y python3.12 python3.12-venv python3.12-dev

echo "==> Creating Python 3.12 virtualenv (.venv)"
rm -rf .venv  # avoid reusing a stale venv if a previous run created it under a different Python
python3.12 -m venv .venv
source .venv/bin/activate

PYTHON_VERSION="3.12"
AIRFLOW_VERSION="2.9.3"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

echo "==> Installing Airflow ${AIRFLOW_VERSION} for Python ${PYTHON_VERSION} (using upstream constraints file)"
pip install --upgrade pip -q
pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}" -q
pip install apache-airflow-providers-postgres==5.11.3 great-expectations==0.18.19 pandas==2.2.2 pytest psycopg2-binary -q

echo "==> Initializing Airflow metadata DB + admin user"
source "$REPO_ROOT/env.sh"
airflow db migrate
airflow users create \
  --username admin --password admin \
  --firstname Admin --lastname User \
  --role Admin --email admin@example.com || true

echo ""
echo "Setup complete. Next steps:"
echo "  source .venv/bin/activate"
echo "  make start   # starts webserver + scheduler as background daemons"
echo "  make seed    # once Airflow is up"
echo "  make stop    # stop both when you're done"
