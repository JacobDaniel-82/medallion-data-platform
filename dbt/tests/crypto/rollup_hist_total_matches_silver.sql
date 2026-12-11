select *
from (
    select
        (select sum(bin.3)
         from (select arrayJoin(histogramMerge(30)(h)) as bin from {{ ref('agg_return_hist_daily') }})) as hist_total,
        (select count() from {{ ref('silver_market_candles') }}) as silver_total
)
where abs(hist_total - silver_total) > silver_total * 0.001