import os

import exchange_calendars as xcals
import pandas as pd
import pendulum
import requests
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG

DBT_DIR = "/opt/airflow/dbt_project"

SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL")

def market_open_now():
    nyse = xcals.get_calendar("XNYS")
    ts_local = pd.Timestamp.now(tz="UTC").floor("min")
    return nyse.is_open_on_minute(ts_local)

def task_failure_alert(context):
    """Triggered when a task fails after all retries are exhausted."""

    if not SLACK_WEBHOOK_URL:
            print("SLACK_WEBHOOK_URL is not set, skipping alert")
            return

    ti = context["task_instance"]
    dag_id = ti.dag_id
    task_id = ti.task_id
    logical_date = context.get("logical_date")
    exception = context.get("exception")
    log_url = ti.log_url

    message = (
        f"Airflow Task Failed!\n"
        f"- DAG: {dag_id}\n"
        f"- Task: {task_id}\n"
        f"- Logical Date: {logical_date}\n"
        f"- Error: {exception}\n"
        f"- Logs: {log_url}"
    )

    response = requests.post(SLACK_WEBHOOK_URL, json={"text":message}, timeout=10)
    print(f"Slack responded: {response.status_code} {response.text}")

default_args = {
    "owner": "data_engineering",
    "retries": 0,
    # Applies to every task in the DAG unless overridden
    "on_failure_callback": task_failure_alert,
}

with DAG(
    dag_id="dbt_ant_candles",
    schedule="*/5 9-16 * * 1-5",
    start_date=pendulum.datetime(2026, 12, 1, tz="America/New_York"),
    catchup=False,
    default_args = default_args,
    max_active_runs=1,
) as dag:

    check_market_open = ShortCircuitOperator(
        task_id="check_market_open",
        python_callable=market_open_now,
    )

    dbt_deps = BashOperator(
        task_id ="dbt_deps",
        bash_command=f"cd {DBT_DIR} && ([ -d dbt_packages ] || /opt/airflow/dbt_venv/bin/dbt deps)",

    )
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && /opt/airflow/dbt_venv/bin/dbt run",
    )

    dbt_freshness = BashOperator(
        task_id = "dbt_freshness",
        bash_command=f"cd {DBT_DIR} && /opt/airflow/dbt_venv/bin/dbt source freshness",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && /opt/airflow/dbt_venv/bin/dbt test",
    )

    check_market_open >> dbt_deps >> dbt_freshness >> dbt_run >> dbt_test