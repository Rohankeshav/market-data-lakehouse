-- One-minute OHLCV bars per symbol.
-- Open is the first trade in the minute, close is the last. Ties on event time break by
-- trade_id, which increases within a symbol on this exchange.

with trades as (
    select
        symbol,
        date_trunc('minute', event_time) as bar_start,
        event_time,
        trade_id,
        price,
        qty,
        quote_qty
    from {{ ref("stg_trades") }}
),

ranked as (
    select
        *,
        row_number() over (
            partition by symbol, bar_start
            order by event_time, trade_id
        ) as open_rank,
        row_number() over (
            partition by symbol, bar_start
            order by event_time desc, trade_id desc
        ) as close_rank
    from trades
)

select
    symbol,
    bar_start,
    max(case when open_rank = 1 then price end) as open,
    max(price) as high,
    min(price) as low,
    max(case when close_rank = 1 then price end) as close,
    sum(qty) as volume,
    sum(quote_qty) as quote_volume,
    count(*) as trade_count
from ranked
group by symbol, bar_start
