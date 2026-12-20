-- One row per store, item and business day: everything ShelfTruth knows about one shelf on one day.
-- The on-hand snapshot has every store-item-day, so it is the spine; the other feeds are joined to it.
{{ config(
    partition_by={'field': 'business_date', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['store_id', 'item_id']
) }}

with onhand as (
    select business_date, store_id, item_id, system_on_hand
    from {{ ref('fct_onhand_daily') }}
),

sales as (
    select business_date, store_id, item_id, units_sold, unit_price
    from {{ ref('fct_sales_daily') }}
),

receipts as (
    select business_date, store_id, item_id, sum(qty_received) as units_received
    from {{ ref('fct_receipts') }}
    group by business_date, store_id, item_id
),

-- A pick counts as evidence when the picker came back empty-handed even though the
-- system still showed enough stock at close that day.
picks as (
    select
        p.business_date,
        p.store_id,
        p.item_id,
        count(*) as pick_lines,
        sum(case when p.pick_status != 'PICKED' then 1 else 0 end) as not_found_lines,
        sum(case when p.pick_status != 'PICKED' and o.system_on_hand >= p.quantity then 1 else 0 end)
            as not_found_with_stock
    from {{ ref('fct_pick_events') }} as p
    left join onhand as o
        on o.business_date = p.business_date
        and o.store_id = p.store_id
        and o.item_id = p.item_id
    group by p.business_date, p.store_id, p.item_id
)

select
    o.business_date,
    cast(substr(d.m5_day, 3) as int64) as day_index,   -- d_1852 -> 1852, so day gaps are simple subtraction
    o.store_id,
    o.item_id,
    o.system_on_hand,
    coalesce(s.units_sold, 0) as units_sold,
    s.unit_price,
    coalesce(r.units_received, 0) as units_received,
    coalesce(p.pick_lines, 0) as pick_lines,
    coalesce(p.not_found_lines, 0) as not_found_lines,
    coalesce(p.not_found_with_stock, 0) as not_found_with_stock
from onhand as o
inner join {{ ref('dim_date') }} as d on d.date_day = o.business_date
left join sales as s
    on s.business_date = o.business_date and s.store_id = o.store_id and s.item_id = o.item_id
left join receipts as r
    on r.business_date = o.business_date and r.store_id = o.store_id and r.item_id = o.item_id
left join picks as p
    on p.business_date = o.business_date and p.store_id = o.store_id and p.item_id = o.item_id
