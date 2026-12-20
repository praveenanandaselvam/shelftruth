-- Till sales: one row per store, item and business day.
-- Spark removed duplicates inside each arrival day. If a day is ever re-sent in a
-- later arrival, the same row appears twice here, so the newest arrival wins.
select
    business_date,
    store_id,
    item_id,
    units_sold,
    unit_price,
    units_sold * unit_price as sales_amount,
    arrival_date,
    source_file
from {{ source('landing', 'pos_sales') }}
qualify row_number() over (
    partition by business_date, store_id, item_id
    order by arrival_date desc, source_file desc
) = 1
