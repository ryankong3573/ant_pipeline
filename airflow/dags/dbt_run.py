import pendulum
import exchange_calendars as xcals

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator

DBT_DIR = "/opt/airflow/dbt_project"


def market_open_today():
    nyse = xcals.get_calendar("XNYS")
    today = pendulum.now("America/New_York").date()
    return nyse.is_session(today.isoformat())


with DAG(
    dag_id="dbt_ant_candles",
    schedule="*/5 9-16 * * 1-5",
    start_date=pendulum.datetime(2026, 12, 1, tz="America/New_York"),
    catchup=False,
    max_active_runs=1,
) as dag:

    check_market_open = ShortCircuitOperator(
        task_id="check_market_open",
        python_callable=market_open_today,
    )

    dbt_deps = BashOperator(
        task_id ="dbt_deps",
        bash_command=f"cd {DBT_DIR} && ([ -d dbt_packages ] || /opt/airflow/dbt_venv/bin/dbt deps)",

    )
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && /opt/airflow/dbt_venv/bin/dbt run",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && /opt/airflow/dbt_venv/bin/dbt test",
    )

    check_market_open >> dbt_deps >>  dbt_run >> dbt_test