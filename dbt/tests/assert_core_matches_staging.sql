-- Reconciliation: modelling must not lose or invent rows.
-- Each fact must have exactly as many rows as the staging view it is built from.
with counts as (
    select 'sales' as fact,
           (select count(*) from {{ ref('fct_sales_daily') }}) as fact_rows,
           (select count(*) from {{ ref('stg_pos_sales') }}) as staging_rows
    union all
    select 'onhand',
           (select count(*) from {{ ref('fct_onhand_daily') }}),
           (select count(*) from {{ ref('stg_onhand_snapshot') }})
    union all
    select 'receipts',
           (select count(*) from {{ ref('fct_receipts') }}),
           (select count(*) from {{ ref('stg_receipts') }})
    union all
    select 'picks',
           (select count(*) from {{ ref('fct_pick_events') }}),
           (select count(*) from {{ ref('stg_opd_picks') }})
)
select * from counts
where fact_rows != staging_rows
