SHELL := /bin/bash
.PHONY: setup start stop status logs seed test backfill-orders backfill-finance psql-warehouse psql-airflow

# One-time setup: installs Postgres, creates a venv, installs Airflow natively.
setup:
	bash scripts/setup_wsl2.sh

# Starts webserver + scheduler as background daemons (not `airflow standalone`,
# which would overwrite the admin/admin user with a random password).
start:
	@source env.sh && \
	sudo service postgresql start && \
	airflow webserver -D --pid /tmp/airflow-webserver.pid --log-file /tmp/airflow-webserver.log && \
	airflow scheduler -D --pid /tmp/airflow-scheduler.pid --log-file /tmp/airflow-scheduler.log && \
	echo "Airflow UI: http://localhost:8080 (admin/admin)"

stop:
	@for svc in webserver scheduler; do \
		pidfile=/tmp/airflow-$$svc.pid; \
		if [ -f "$$pidfile" ]; then \
			pid=$$(cat "$$pidfile"); \
			if kill -0 "$$pid" 2>/dev/null; then \
				kill "$$pid" 2>/dev/null; sleep 2; \
				kill -0 "$$pid" 2>/dev/null && kill -9 "$$pid" 2>/dev/null; \
				echo "Stopped airflow $$svc (pid $$pid)"; \
			fi; \
			rm -f "$$pidfile"; \
		fi; \
	done
	@pkill -9 -f "airflow webserver" 2>/dev/null || true
	@pkill -9 -f "airflow scheduler" 2>/dev/null || true
	@echo "Stopped webserver + scheduler."

status:
	@for svc in webserver scheduler; do \
		pidfile=/tmp/airflow-$$svc.pid; \
		if [ -f "$$pidfile" ] && kill -0 "$$(cat $$pidfile)" 2>/dev/null; then \
			echo "$$svc: running (pid $$(cat $$pidfile))"; \
		else \
			echo "$$svc: not running"; \
		fi; \
	done

logs:
	tail -f /tmp/airflow-webserver.log /tmp/airflow-scheduler.log

seed:
	@source env.sh && python include/seed_data.py --days 7

test:
	@source env.sh && pytest tests/ -v

backfill-orders:
	@source env.sh && airflow dags backfill ecommerce_orders_etl -s 2026-01-01 -e 2026-01-05

backfill-finance:
	@source env.sh && airflow dags backfill finance_reconciliation -s 2026-01-01 -e 2026-01-05

psql-warehouse:
	@source env.sh && psql "$$WAREHOUSE_DSN"

psql-airflow:
	sudo -u postgres psql -d airflow_meta
