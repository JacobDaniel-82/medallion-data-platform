
{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='(symbol, `interval`, open_time)'
) }}

select
    toLowCardinality(symbol) as symbol,
    toLowCardinality(`interval`) as `interval`,
    open_time,
    close_time,
    open_price,
    high_price,
    low_price,
    close_price,
    volume,
    toUInt32(number_of_trades) as number_of_trades,
    toLowCardinality(source) as source,
    ingested_at
from {{ source('bronze', 'bronze_market_candles') }}
where is_final = 1
  and open_price > 0
  and close_price > 0
  and high_price >= low_price
  and volume >= 0
order by symbol, `interval`, open_time, ingested_at desc
limit 1 by symbol, `interval`, open_time
settings max_bytes_before_external_sort = 1500000000, max_memory_usage = 3500000000, max_threads = 2
