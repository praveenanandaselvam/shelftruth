#!/usr/bin/env bash
# ShelfTruth cost experiment: run the same 3 queries on the partitioned + clustered trust table
# and on an identical copy with no partitioning or clustering, then compare bytes scanned.
# On-demand BigQuery bills by bytes scanned, so bytes = cost. Results: ops.cost_report.
set -euo pipefail

PROJECT="shelftruth"
BQ="bq --project_id=${PROJECT} --format=none query --use_legacy_sql=false"

echo "== 1. Copy the trust table with no partitioning or clustering =="
$BQ "create or replace table ops.inventory_trust_unoptimized as select * from mart.mart_inventory_trust"

# {T} in each query is replaced by the table being tested
Q1="select item_id, phantom_score from {T} where business_date = '2016-05-22' and store_id = 'CA_1' and trust_level = 'Do not trust'"
Q2="select business_date, trust_level, count(*) as item_stores from {T} where business_date >= '2016-05-16' group by business_date, trust_level"
Q3="select business_date, system_on_hand, phantom_score from {T} where store_id = 'CA_3' and item_id = 'HOUSEHOLD_1_497'"

run() {  # run <query name> <table version> <table> <sql>
  local name="$1" version="$2" table="$3" sql="${4//\{T\}/$3}"
  echo "   ${name} on the ${version} table"
  # --nouse_cache: a cached result scans nothing and would hide the difference
  $BQ --nouse_cache --label="experiment:cost" --label="query:${name}" --label="table:${version}" "$sql"
}

echo "== 2. Run each query on both tables =="
for version in optimized unoptimized; do
  table="mart.mart_inventory_trust"
  if [ "$version" = "unoptimized" ]; then table="ops.inventory_trust_unoptimized"; fi
  run q1_cycle_count_one_store "$version" "$table" "$Q1"
  run q2_last_7_days_trend     "$version" "$table" "$Q2"
  run q3_one_item_history      "$version" "$table" "$Q3"
done

echo "== 3. Read the bytes from BigQuery's own job history =="
sleep 15   # job statistics take a few seconds to appear
$BQ "
create or replace table ops.cost_report as
with experiment_jobs as (
    select
        (select value from unnest(labels) where key = 'query') as query_name,
        (select value from unnest(labels) where key = 'table') as table_version,
        total_bytes_processed,
        total_bytes_billed,
        creation_time
    from \`region-us-central1\`.INFORMATION_SCHEMA.JOBS_BY_USER
    where creation_time > timestamp_sub(current_timestamp(), interval 2 hour)
      and statement_type = 'SELECT'
      and error_result is null
      and exists (select 1 from unnest(labels) as l where l.key = 'experiment' and l.value = 'cost')
),

latest as (
    select *
    from experiment_jobs
    qualify row_number() over (partition by query_name, table_version order by creation_time desc) = 1
)

select
    query_name,
    max(case when table_version = 'unoptimized' then total_bytes_processed end) as bytes_scanned_unoptimized,
    max(case when table_version = 'optimized' then total_bytes_processed end) as bytes_scanned_optimized,
    max(case when table_version = 'unoptimized' then total_bytes_billed end) as bytes_billed_unoptimized,
    max(case when table_version = 'optimized' then total_bytes_billed end) as bytes_billed_optimized,
    current_timestamp() as measured_at
from latest
group by query_name"

echo "== 4. Results =="
bq --project_id="${PROJECT}" --format=pretty query --use_legacy_sql=false "
select
    query_name,
    round(bytes_scanned_unoptimized / 1e6, 1) as mb_unoptimized,
    round(bytes_scanned_optimized / 1e6, 2) as mb_optimized,
    round(100 * (1 - bytes_scanned_optimized / bytes_scanned_unoptimized), 1) as pct_less_scanned,
    round(bytes_billed_optimized / 1e6, 1) as mb_billed_optimized
from ops.cost_report
order by query_name"
