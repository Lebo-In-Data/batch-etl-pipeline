"""
DAG integrity tests. Run from the project venv:

    source env.sh && pytest tests/ -v
    # or simply: make test

These don't hit the warehouse database -- they validate the DAGs themselves
(import cleanly, no cycles, sane retry/timeout config, expected tasks
present). Catches the "typo broke the DAG file and the scheduler silently
stopped parsing it" class of failure before it reaches a real deployment.
"""
import os

import pytest
from airflow.models import DagBag
from airflow.utils.dag_cycle_tester import check_cycle

DAG_IDS = ["ecommerce_orders_etl", "iot_sensor_aggregation", "finance_reconciliation"]
DAGS_FOLDER = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "dags")


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=DAGS_FOLDER, include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, f"DAG import errors: {dagbag.import_errors}"


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dag_loaded(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    assert dag is not None, f"{dag_id} failed to load"


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dag_has_retries_configured(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    for task in dag.tasks:
        assert task.retries and task.retries >= 1, f"{task.task_id} in {dag_id} has no retries configured"


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dag_has_failure_callback(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    for task in dag.tasks:
        assert task.on_failure_callback is not None, f"{task.task_id} in {dag_id} has no failure alerting configured"


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dag_has_no_cycles(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    # DagBag.bag_dag already raises on cycles during collection, but assert
    # explicitly so a future refactor that bypasses DagBag still gets caught.
    # dag.test_cycle() was removed from newer Airflow versions;
    # check_cycle() is the same underlying check it used to call.
    check_cycle(dag)


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dag_has_tags(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    assert dag.tags, f"{dag_id} should have tags for discoverability in the Airflow UI"


def test_max_active_runs_prevents_overlap_where_order_matters():
    """finance_reconciliation and ecommerce_orders_etl both build on prior
    state (previous day's closing balance / customer dim), so they must not
    run concurrently across dates."""
    dagbag = DagBag(dag_folder=DAGS_FOLDER, include_examples=False)
    for dag_id in ["finance_reconciliation", "ecommerce_orders_etl"]:
        dag = dagbag.get_dag(dag_id)
        assert dag.max_active_runs == 1, f"{dag_id} must serialize runs (max_active_runs=1)"
