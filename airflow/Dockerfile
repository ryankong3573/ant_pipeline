FROM apache/airflow:3.1.0

RUN python -m venv /opt/airflow/dbt_venv && \
    /opt/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-snowflake

RUN pip install --no-cache-dir "apache-airflow==3.1.0" exchange_calendars \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.1.0/constraints-3.12.txt"