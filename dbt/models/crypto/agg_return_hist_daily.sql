{{ config(
    materialized='table',
    engine='AggregatingMergeTree()',
    order_by='day'
) }}

select
    toDate(open_time) as day,
    histogramState(30)((close_price / open_price - 1) * 100) as h
from {{ ref('silver_market_candles') }}
group by day