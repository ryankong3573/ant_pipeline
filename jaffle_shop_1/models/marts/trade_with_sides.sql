WITH JOINED AS (
    SELECT 
    t.trade_id,
    t.symbol,
    t.price,
    t.size,
    q.bid_price,
    q.ask_price,
    t."TIMESTAMP"  AS trade_time,
    q."TIMESTAMP"    AS quote_time,

    (q.bid_price + q.ask_price) / 2 AS midpoint,
    LAG(t.price) OVER (PARTITION BY t.symbol ORDER BY t.TIMESTAMP, t.trade_id ASC) as prev_price

    FROM {{ref("trading_data")}} t
    ASOF JOIN {{ref("quote_data")}} q
        MATCH_CONDITION (t."TIMESTAMP" >= q."TIMESTAMP")
        on t.symbol = q.symbol
),

step_one AS (
    SELECT 
        *,
        CASE
            WHEN price > midpoint THEN 'BUY'
            WHEN price < midpoint THEN 'SELL'
        END AS tick_one
    FROM JOINED
),

step_two AS (
    SELECT
        *,
        LAST_VALUE(tick_one) IGNORE NULLS OVER (
            PARTITION BY symbol
            ORDER BY trade_time, trade_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS tick_two
    FROM step_one
)

SELECT
    * EXCLUDE(tick_two,tick_one,midpoint,prev_price),
    CASE 
        WHEN price > midpoint THEN 'BUY'
        WHEN price < midpoint THEN 'SELL'
        ELSE COALESCE(tick_two,'UNKNOWN')
    END AS side
FROM step_two
ORDER BY trade_time, trade_id 