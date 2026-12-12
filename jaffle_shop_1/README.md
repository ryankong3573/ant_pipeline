# dbt project: ANT trades

Turns the raw `ANT` trades and quotes that Kafka Connect lands in Snowflake into analysis-ready tables.

The folder and profile are still named `jaffle_shop_1` because that's what `dbt init` created. `~/.dbt/profiles.yml` and `docker-compose.yml` refer to that name.

## Models

| Model | Type | What it does |
|---|---|---|
| `staging/trading_data` | view | Raw trades from `RAW_DATA.TRADING_DATA` |
| `staging/quote_data` | view | Raw quotes from `RAW_DATA.QUOTES_DATA` |
| `marts/trade_with_sides` | table | ASOF-joins each trade to the latest quote and labels it `BUY` / `SELL` (quote rule, then tick rule as a fallback) |
| `marts/minute_candles` | table | 1-minute OHLCV candles with a `BULL` / `BEAR` / `DOJI` direction |

```
RAW_DATA.TRADING_DATA ─► trading_data ─┐
                                       ├─► trade_with_sides ─► minute_candles
RAW_DATA.QUOTES_DATA  ─► quote_data  ──┘
```

Models are built in `ANTHROPIC_DATA.ANALYTICS`.

## Running

Airflow runs this every 5 minutes during market hours (see the main [README](../README.md)). To run it by hand:

```bash
dbt deps    # once, installs dbt_utils
dbt build   # run models and tests
```

Your connection comes from `~/.dbt/profiles.yml`, which `scripts/setup.sh` creates.
