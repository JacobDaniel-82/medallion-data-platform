{{ config(
    materialized='table',
    engine='AggregatingMergeTree()',
    order_by='(month, hour_of_day)'
) }}

select
    toStartOfMonth(open_time) as month,
    toHour(open_time) as hour_of_day,
    quantilesTDigestState(0.5, 0.95, 0.99)(volume) as q
from {{ ref('silver_market_candles') }}
group by month, hour_of_day