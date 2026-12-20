-- Typed silver trades, with column names the gold models use.
-- The source is the Delta table; DuckDB reads it with delta_scan.

select
    symbol,
    trade_id,
    price,
    qty,
    quote_qty,
    event_time,
    event_time_ms,
    is_buyer_maker,
    replayed_at
from {{ source("silver", "trades") }}
