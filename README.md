# ANT Pipeline

A real-time market data pipeline for the `ANT` ticker. It streams live trades and quotes from Alpaca, processes them with Spark, shows live 1-minute candles on a Streamlit dashboard and loads data into Snowflake where Airflow runs dbt models on a schedule.

The pipeline checks its own data: invalid trades go to a dead-letter topic instead of being dropped, dbt tests and source freshness checks run on every DAG run, and failures are sent to Slack. GitHub Actions lints and parses the code on every pull request.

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
                ├──▶ Kafka topic: trade_rejected  (invalid) ┤
                │                                           ▼
                │                                     Kafka Connect
                │                                           │
                │                                           ▼
                │                                       Snowflake
                │                                           │
                │                                           ▼
                │                          dbt models (scheduled by Airflow)
                │                                           │
                │                                     failure? ──▶ Slack
                │
                └──▶ Redis (1-min candles) ──▶ Streamlit dashboard
```

## Components

| Folder / file | What it does |
|---|---|
| `producer/` | Connects to the Alpaca WebSocket, subscribes to `ANT` trades and quotes, and publishes raw messages to Kafka. |
| `spark/` | Parses and validates trades and quotes, writes them back to Kafka, and builds live 1-minute OHLCV candles in Redis. Invalid trades go to the `trade_rejected` topic. |
| `dashboard/` | Streamlit app that reads candles from Redis and draws a live candlestick chart of today's trading (refreshes every second). |
| `raw_connector_config.json` | Snowflake sink connector config: `trade`, `quote` and `trade_rejected` topics → `TRADING_DATA`, `QUOTES_DATA` and `REJECTED_TRADES`. |
| `jaffle_shop_1/` | dbt project that builds on the Snowflake data (see below). |
| `airflow/` | Airflow image with dbt installed, plus the `dbt_ant_candles` DAG. |
| `scripts/setup.sh`, `snowflake/setup.sql` | One-command setup for a new machine (see [Setup](#setup)). |
| `.github/workflows/ci.yml` | CI: `ruff` lint and `dbt parse` on every pull request to `main`. |
| `docker-compose.yml` | Runs Kafka, the producer, Spark, Kafka Connect, Redis, the dashboard and Airflow. |

## dbt models

- **Staging:** `trading_data`, `quote_data` select from `ANTHROPIC_DATA.RAW_DATA`.
- **`trade_with_sides`:** ASOF-joins each trade to the latest quote and labels it `BUY` / `SELL` (quote rule, then tick rule as a fallback).
- **`minute_candles`:** 1-minute OHLCV candles with a `BULL` / `BEAR` / `DOJI` direction.

## Data quality

| Check | Where | What it catches |
|---|---|---|
| Validation in Spark | `spark/spark_job.py` | Trades with a wrong symbol, price or size ≤ 0, or no timestamp. They are written to `trade_rejected` (→ `RAW_DATA.REJECTED_TRADES` in Snowflake) instead of being dropped, so they can be counted and inspected. |
| dbt source tests | `models/staging/sources.yml` | Nulls, non-positive prices and sizes, duplicate trades, unexpected symbols, crossed quotes (`BID_PRICE > ASK_PRICE`). |
| Source freshness | `models/staging/sources.yml` | No new trades or quotes for 10 min (warn) or 30 min (error) while the market is open. |
| Slack alerts | `airflow/dags/dbt_run.py` | Any failed Airflow task posts a message to Slack. |

## Airflow

The `dbt_ant_candles` DAG is scheduled **every 5 minutes, 9am–4pm New York time, Mon–Fri**:

```
check_market_open ──► dbt_deps ──► dbt_freshness ──► dbt_run ──► dbt_test
```

- `check_market_open` uses the NYSE calendar to check the market is open **right now**, so runs before 9:30am, after 4pm, on holidays and after early closes are skipped.
- `dbt_freshness` runs `dbt source freshness` first, so stale data fails the run before any models are built.
- `dbt_deps` installs dbt packages (`dbt_utils`) only if they are missing, so a fresh clone works.
- dbt runs in its own virtualenv inside the container (`/opt/airflow/dbt_venv`).
- The dbt project is mounted at `/opt/airflow/dbt_project`, and your `~/.dbt` folder (profiles and key) is mounted at `/opt/airflow/.dbt`.
- If any task fails, `task_failure_alert` posts the DAG, task and error to Slack. Set `SLACK_WEBHOOK_URL` in `.env` (create an app at <https://api.slack.com/apps> with **Incoming Webhooks**). Without it, alerts are skipped.

## Setup

### Prerequisites

- Docker. On Windows, use Docker Desktop with WSL 2 and see [Windows (WSL) setup](#windows-wsl-setup) first.
- An [Alpaca](https://alpaca.markets) account for API keys (paper account is fine)
- A [Snowflake](https://signup.snowflake.com) account (a free trial works)

### Quick start

```bash
git clone https://github.com/ryankong3573/ant_pipeline.git
cd ant_pipeline
bash scripts/setup.sh
```

The script is safe to re-run. It:

1. Asks for your Alpaca keys and Snowflake URL and saves them to `.env`
2. Creates two key pairs: `rsa_key.p8` (Kafka connector) and `~/.dbt/dbt_key.p8` (dbt)
3. Writes `snowflake/setup.generated.sql` and asks you to run it in a Snowsight worksheet. This creates the warehouse, database, schemas, roles and users ([template](snowflake/setup.sql)).
4. Creates `~/.dbt/profiles.yml`
5. Starts all containers and registers the Snowflake connector

Optional: add `SLACK_WEBHOOK_URL=...` to `.env` for failure alerts, then run `docker compose up -d airflow`.

Then open:

- Dashboard: <http://localhost:8501>
- Airflow: <http://localhost:8090> (user `admin`, password printed by the script). The `dbt_ant_candles` DAG starts paused, so turn it on.

`.env`, `*.p8` and the generated SQL are git-ignored. Never commit keys.

> [!NOTE]
> Data only flows while the US market is open (9:30am–4pm New York time, Mon–Fri). On weekends and holidays the dashboard stays empty, the Snowflake tables are not created yet, and the DAG skips dbt. That is expected.

### Windows (WSL) setup

Do this once, before running the script:

1. In Docker Desktop, go to **Settings → Resources → WSL integration** and turn on your distro (e.g. Ubuntu).
2. Let your user run Docker without `sudo`:

   ```bash
   sudo usermod -aG docker $USER
   ```

3. Restart WSL from **Windows PowerShell** (not the Linux terminal), then reopen your terminal:

   ```bash
   wsl --shutdown
   ```

4. Check it works:

   ```bash
   docker ps
   ```

### Snowflake layout

| Object | Purpose |
|---|---|
| `ANTHROPIC` warehouse | Compute for dbt |
| `ANTHROPIC_DATA.RAW_DATA` | Raw trades and quotes from Kafka Connect |
| `ANTHROPIC_DATA.ANALYTICS` | dbt models |
| `KAFKA_USER_ANT` / `KAFKA_CONNECTOR` | Writes to `RAW_DATA` only |
| `DBT_USER` / `DBT_ROLE` | Reads `RAW_DATA`, builds in `ANALYTICS` |

### Useful commands

Re-register the connector after editing `raw_connector_config.json`:

```bash
curl -X PUT -H "Content-Type: application/json" --data @raw_connector_config.json http://localhost:8084/connectors/raw_data/config
```

Check the connector:

```bash
curl http://localhost:8084/connectors/raw_data/status
```

Run dbt by hand:

```bash
cd jaffle_shop_1 && dbt build
```

## Troubleshooting

| Problem | Fix |
|---|---|
| `docker: command not found` in WSL | Turn on WSL integration in Docker Desktop (see above). |
| `permission denied ... docker.sock` | Add yourself to the `docker` group and run `wsl --shutdown` (see above). |
| `Can't open ~/.dbt/dbt_key.p8 ... Permission denied` | Docker created `~/.dbt` as root. Run `sudo chown -R $USER:$USER ~/.dbt`. |
| Connector: `Cannot connect to Snowflake` | Find the real reason with `docker logs kafka-connectors 2>&1 \| grep -iE "JWT\|not granted\|Error connecting" \| tail -3`. Then see the rows below. |
| `Role 'KAFKA_CONNECTOR' ... is not granted to this user` | `GRANT ROLE KAFKA_CONNECTOR TO USER KAFKA_USER_ANT;` (included in `snowflake/setup.sql`). |
| `snowflake.schema.name schema does not exist` | The role can't see the schema. Run the `GRANT USAGE ...` lines for `KAFKA_CONNECTOR` in `snowflake/setup.sql`. |
| `JWT token is invalid` | The public key in Snowflake doesn't match your private key. Compare fingerprints (below) and re-run `ALTER USER ... SET RSA_PUBLIC_KEY`. |
| `curl: Failed to connect to localhost port 8084` | Kafka Connect takes 1–2 min to start. Check `docker logs -f kafka-connectors`. |
| Airflow DAG never runs | New DAGs start paused. Turn it on in the UI. |
| `dbt_freshness` fails with `invalid identifier 'TIMESTAMP'` | The connector creates each table with only `RECORD_METADATA` until the first message arrives. It fixes itself once the market opens. |
| No `REJECTED_TRADES` table | Normal until the first trade is rejected. Also check `topics` in `raw_connector_config.json` includes `trade_rejected`. |
| Docker / WSL uses too much RAM | Cap it in `C:\Users\<you>\.wslconfig` (`[wsl2]` `memory=6GB`), then `wsl --shutdown`. |

Compare key fingerprints for a JWT error. In Snowflake, `DESC USER DBT_USER;` shows `RSA_PUBLIC_KEY_FP`. Locally:

```bash
openssl rsa -in ~/.dbt/dbt_key.p8 -pubout -outform DER 2>/dev/null | openssl dgst -sha256 -binary | openssl enc -base64
```

Both should show the same value (Snowflake adds a `SHA256:` prefix). Use `rsa_key.p8` and `DESC USER KAFKA_USER_ANT;` for the connector.

Always check the connector after registering it. A `PUT` that returns an error creates nothing:

```bash
curl http://localhost:8084/connectors/raw_data/status
```

Both the connector and its task should say `RUNNING`.

### Testing a fresh setup next to an existing one

Snowflake users have two key slots (`RSA_PUBLIC_KEY` and `RSA_PUBLIC_KEY_2`), and either key can log in. To test `setup.sh` in a fresh clone without breaking your working pipeline, don't run the generated SQL. Put the new key in the second slot instead, and remove it afterwards:

```sql
ALTER USER KAFKA_USER_ANT SET RSA_PUBLIC_KEY_2 = '<new public key>';
ALTER USER KAFKA_USER_ANT UNSET RSA_PUBLIC_KEY_2;
```

Container names are fixed, so stop one copy (`docker compose down`) before starting the other.

## Development workflow

`main` is protected: changes go through a pull request.

1. `git checkout main && git pull`
2. `git checkout -b <feature>`, commit, `git push -u origin <feature>`
3. Open a pull request into `main`. CI (`py_lint`, `dbt_lint`) runs on it.
4. Merge with **Create a merge commit** (squash and rebase create copies of your commits and cause conflicts if you keep using the branch).

## Ports

| Service | Port |
|---|---|
| Kafka (from host) | 9094 |
| Kafka Connect REST | 8084 |
| Redis | 6379 |
| Streamlit dashboard | 8501 |
| Airflow UI | 8090 |
