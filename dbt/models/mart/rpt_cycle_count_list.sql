-- Store action list for the latest business day: items whose on-hand should not be trusted.
-- Count these first, costliest first, and correct the system count.
with latest as (
    select *
    from {{ ref('mart_inventory_trust') }}
    where business_date = (select max(business_date) from {{ ref('mart_inventory_trust') }})
)

select
    l.business_date,
    l.store_id,
    row_number() over (
        partition by l.store_id
        order by l.expected_units_per_day * l.days_silent * coalesce(l.last_unit_price, 0) desc, l.phantom_score desc
    ) as count_priority,
    l.item_id,
    i.dept_id,
    l.system_on_hand,
    l.days_silent,
    round(l.expected_units_per_day * l.days_silent, 1) as expected_sales_missed,
    l.nil_picks_since_quiet,
    l.phantom_score,
    round(l.expected_units_per_day * l.days_silent * l.last_unit_price, 2) as est_lost_sales_usd
from latest as l
inner join {{ ref('dim_item') }} as i on i.item_id = l.item_id
where l.trust_level = 'Do not trust'
