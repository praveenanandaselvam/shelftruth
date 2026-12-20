-- One row per store for the latest business day: the headline numbers for the store page.
{% set tune_stores = "'" ~ var('tune_stores') | join("', '") ~ "'" %}

with trust as (
    select
        store_id,
        count(*) as item_stores,
        sum(case when trust_level = 'Do not trust' then 1 else 0 end) as items_to_count,
        sum(case when trust_level = 'Watch' then 1 else 0 end) as items_on_watch,
        sum(case when trust_level = 'Do not trust' then system_on_hand else 0 end) as units_hidden_online
    from {{ ref('rpt_safe_to_sell') }}
    group by store_id
),

lost_sales as (
    select store_id, sum(est_lost_sales_usd) as est_lost_sales_usd
    from {{ ref('rpt_cycle_count_list') }}
    group by store_id
)

select
    s.store_id,
    s.state_name,
    case when s.store_id in ({{ tune_stores }}) then 'tune' else 'test' end as store_group,
    t.item_stores,
    t.items_to_count,
    t.items_on_watch,
    t.units_hidden_online,
    round(coalesce(l.est_lost_sales_usd, 0), 2) as est_lost_sales_usd
from {{ ref('dim_store') }} as s
left join trust as t on t.store_id = s.store_id
left join lost_sales as l on l.store_id = s.store_id
