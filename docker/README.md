# Optional: Docker path

This project's primary setup is native (WSL2, no Docker) — see the main
README. This `docker/` folder is kept as an alternate path for if/when
Docker becomes available:

```bash
cd docker
cp .env.example .env
docker compose up -d
```

Everything else (DAG logic, `include/etl_common.py`, tests) is identical
either way — only how Airflow and Postgres are launched differs.
