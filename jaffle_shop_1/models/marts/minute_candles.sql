{{ config(materialized='incremental', unique_key='minute') }}

SELECT 
    DATE_TRUNC('minute', trade_time)  AS minute,
    MIN_BY(price, trade_time)         AS open,
    MAX(price)                        AS high,
    MIN(price)                        AS low,
    MAX_BY(price, trade_time)         AS close,
    SUM(size)                         AS volume,
    CASE 
        WHEN close > open THEN 'BULL'
        WHEN close < open THEN 'BEAR'
        ELSE 'DOJI'
    END AS direction
FROM {{ref('trade_with_sides')}}
{% if is_incremental() %}
  WHERE trade_time >= (SELECT DATEADD('minute', -5, MAX(minute)) FROM {{ this }})
{% endif %}
GROUP BY minute
