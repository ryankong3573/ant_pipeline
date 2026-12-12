# ANT Pipeline

A real-time market data pipeline for the `ANT` ticker. It streams live trades and quotes from Alpaca, processes them with Spark, shows live 1-minute candles on a Streamlit dashboard and loads data into Snowflake where Airflow runs dbt models on a schedule.

## Architecture

```
Alpaca WebSocket (IEX)
        │
        ▼
    producer ──▶ Kafka topic: raw_ant_data
                        │
                        ▼
              Spark Structured Streaming
                ├──▶ Kafka topic: trade  (cleaned trades) ──┐
                ├──▶ Kafka topic: quote  (cleaned quotes) ──┤
                │                                           ▼
                │                                     Kafka Connect
                │                                           │
                │                                           ▼
                │                                       Snowflake
                │                                           │
                │                                           ▼
                │                          dbt models (scheduled by Airflow)
                │
                └──▶ Redis (1-min candles) ──▶ Streamlit dashboard
```

## Components

| Folder / file | What it does |
|---|---|
| `producer/` | Connects to the Alpaca WebSocket, subscribes to `ANT` trades and quotes, and publishes raw messages to Kafka. |
| `spark/` | Parses and validates trades and quotes, writes them back to Kafka, and builds live 1-minute OHLCV candles in Redis. |
| `dashboard/` | Streamlit app that reads candles from Redis and draws a live candlestick chart of today's trading (refreshes every second). |
| `raw_connector.json`, `transformed_trades_connector.json` | Snowflake sink connector configs for Kafka Connect. |
| `jaffle_shop_1/` | dbt project that builds on the Snowflake data (see below). |
| `airflow/` | Airflow image with dbt installed, plus the `dbt_ant_candles` DAG. |
| `docker-compose.yml` | Runs Kafka, the producer, Spark, Kafka Connect, Redis, the dashboard and Airflow. |

## dbt models

- **Staging:** `trading_data`, `quote_data` select from `ANTHROPIC_DATA.RAW_DATA`.
- **`trade_with_sides`:** ASOF-joins each trade to the latest quote and labels it `BUY` / `SELL` (quote rule, then tick rule as a fallback).
- **`minute_candles`:** 1-minute OHLCV candles with a `BULL` / `BEAR` / `DOJI` direction.

## Airflow

The `dbt_ant_candles` DAG runs **every 5 minutes, 9am–4pm New York time, Mon–Fri**:

```
check_market_open ──► dbt_run ──► dbt_test
```

- `check_market_open` uses the NYSE calendar to skip holidays.
- dbt runs in its own virtualenv inside the container (`/opt/airflow/dbt_venv`).
- The dbt project is mounted at `/opt/airflow/dbt_project`, and your `~/.dbt` folder (profiles and key) is mounted at `/opt/airflow/.dbt`.

## Setup

### 1. Prerequisites

- Docker and Docker Compose
- An Alpaca account (API key and secret)
- A Snowflake account with key-pair users for the Kafka connector and dbt (only needed for the Snowflake part)

### 2. Create a `.env` file

In the repo root:

```env
ALPACA_KEY_ID=your_key_id
ALPACA_SECRET_KEY=your_secret_key
KAFKA_BOOTSTRAP=kafka-broker:29092

SNOWFLAKE_URL=your_account.snowflakecomputing.com
SNOWFLAKE_PRIVATE_KEY=your_private_key
```

`.env` and `*.p8` files are git-ignored. Never commit keys.

### 3. Start the stack

```bash
docker compose up -d --build
```

### 4. Register the Snowflake connectors

Kafka Connect's REST API is exposed on port `8084`:

```bash
curl -X POST -H "Content-Type: application/json" --data @raw_connector.json http://localhost:8084/connectors
```

```bash
curl -X POST -H "Content-Type: application/json" --data @transformed_trades_connector.json http://localhost:8084/connectors
```

### 5. Open the dashboard

Go to <http://localhost:8501>.

### 6. dbt and Airflow

Set up `~/.dbt/` on the host:

- `profiles.yml` with your Snowflake connection
- `dbt_key.p8`, the private key dbt uses (available in the container as `DBT_KEY_PATH`)

Airflow mounts this folder, so the DAG runs dbt automatically during market hours. Open the Airflow UI at <http://localhost:8090>. `airflow standalone` prints the admin password in the container logs:

```bash
docker logs airflow 2>&1 | grep -i password
```

To run dbt by hand instead:

```bash
cd jaffle_shop_1 && dbt build
```

## Ports

| Service | Port |
|---|---|
| Kafka (from host) | 9094 |
| Kafka Connect REST | 8084 |
| Redis | 6379 |
| Streamlit dashboard | 8501 |
| Airflow UI | 8090 |
