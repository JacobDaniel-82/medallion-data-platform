select symbol, `interval`, trade_date, count() as c
from {{ ref('gold_daily_volatility') }}
group by symbol, `interval`, trade_date
having c > 1