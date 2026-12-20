-- One row per store, item and business day: what the system believes is on hand at close.
-- Incremental: the first run builds every day. Later runs rebuild only the last
-- few business days (var lookback_days) and swap those daily partitions in whole,
-- so late files are picked up and re-running a day never creates duplicates.
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'business_date', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['store_id', 'item_id'],
    on_schema_change='fail'
) }}

select
    business_date,
    store_id,
    item_id,
    system_on_hand,
    arrival_date
from {{ ref('stg_onhand_snapshot') }}
{% if is_incremental() %}
-- _dbt_max_partition = the newest business day already in this table (dbt declares it)
where business_date >= date_sub(_dbt_max_partition, interval {{ var('lookback_days') }} day)
{% endif %}
