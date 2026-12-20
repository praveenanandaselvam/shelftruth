-- Volume check: a feed that delivers far fewer rows than usual is probably a partial file.
-- Fails for any business day whose row count is below half the average of the 7 days before it.
-- Reconciliation tests cannot catch this: if a store sends half a file, every row it did send
-- still balances. Receipts are left out because deliveries are naturally lumpy.
with daily as (
    select 'sales' as feed, business_date, count(*) as row_count
    from {{ ref('fct_sales_daily') }}
    group by business_date
    union all
    select 'onhand', business_date, count(*)
    from {{ ref('fct_onhand_daily') }}
    group by business_date
    union all
    select 'picks', business_date, count(*)
    from {{ ref('fct_pick_events') }}
    group by business_date
),

compared as (
    select
        *,
        avg(row_count) over (
            partition by feed order by business_date
            rows between 7 preceding and 1 preceding
        ) as avg_previous_7_days
    from daily
)

select feed, business_date, row_count, round(avg_previous_7_days) as avg_previous_7_days
from compared
where avg_previous_7_days is not null
  and row_count < 0.5 * avg_previous_7_days
