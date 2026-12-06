SELECT 
    t.trade_id,
    t.symbol,
    t.price,
    t.size,
    q.bid_price,
    q.ask_price,
    t."TIMESTAMP"  AS trade_time,
    q."TIMESTAMP"    AS quote_time
FROM {{ref("trading_data")}} t
ASOF JOIN {{ref("quote_data")}} q
    MATCH_CONDITION (t."TIMESTAMP" >= q."TIMESTAMP")
    on t.symbol = q.symbol