"""Retail ELT DAG: one Airflow task per pipeline step.

Each task shells out to `python -m elt <step> --run-id <id>`. The run id is the Airflow
logical timestamp, so retrying a task re-uses the same run and every step is safe to repeat.

Exit codes (see src/elt/cli.py):  0 ok | 1 error | 2 blocking data-quality failure | 99 nothing to load.
BashOperator treats 99 as "skip", so when no new landing file exists the whole run is skipped, not failed.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

RUN_ID = "{{ ts_nodash }}"


def cmd(step: str, extra: str = "") -> str:
    # plain concatenation (no str.format) so Airflow's {{ ts_nodash }} template survives intact
    return "cd /opt/elt && PYTHONPATH=src python -m elt " + step + " --run-id " + RUN_ID + extra


default_args = {
    "owner": "data-eng",
    "retries": 1,                      # covers transient failures (DB restart, Spark OOM); DQ failures need a human
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="retail_elt",
    description="Raw CSV -> PySpark clean/quarantine -> PostgreSQL star schema, with quality gates",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,                 # never two loads into the same warehouse at once
    default_args=default_args,
    tags=["retail", "elt"],
) as dag:
    start = BashOperator(task_id="start", bash_command=cmd("start"))
    validate_raw = BashOperator(task_id="validate_raw", bash_command=cmd("validate-raw"))
    transform = BashOperator(task_id="transform", bash_command=cmd("transform"))
    stage = BashOperator(task_id="stage", bash_command=cmd("stage"))
    merge = BashOperator(task_id="merge", bash_command=cmd("merge"))
    validate_wh = BashOperator(task_id="validate_warehouse", bash_command=cmd("validate-warehouse"))
    finish = BashOperator(task_id="finish", bash_command=cmd("finish", " --status success"))

    start >> validate_raw >> transform >> stage >> merge >> validate_wh >> finish
