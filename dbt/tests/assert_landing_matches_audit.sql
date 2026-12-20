-- Reconciliation: every row the Spark job says it wrote must be in BigQuery.
-- Returns one row per feed whose counts differ; any row returned fails the test.
with written_by_spark as (
    select feed, sum(rows_out) as rows_written
    from {{ source('ops', 'load_audit') }}
    group by feed
),

loaded_in_bigquery as (
    select 'pos_sales' as feed, count(*) as rows_loaded from {{ source('landing', 'pos_sales') }}
    union all
    select 'receipts', count(*) from {{ source('landing', 'receipts') }}
    union all
    select 'onhand_snapshot', count(*) from {{ source('landing', 'onhand_snapshot') }}
    union all
    select 'opd_picks', count(*) from {{ source('landing', 'opd_picks') }}
)

select feed, rows_written, rows_loaded
from written_by_spark
full outer join loaded_in_bigquery using (feed)
where rows_written is distinct from rows_loaded
