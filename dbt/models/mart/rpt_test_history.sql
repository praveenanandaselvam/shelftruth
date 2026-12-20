-- One row per dbt build that Airflow ran: tests passed, failed and skipped.
-- A view, so the dashboard always shows the latest runs (results are stored after dbt finishes).
{{ config(materialized='view') }}

select
    airflow_run_id,
    dbt_invocation_id,
    min(generated_at) as built_at,
    sum(case when resource_type = 'test' and status = 'pass' then 1 else 0 end) as tests_passed,
    sum(case when resource_type = 'test' and status in ('fail', 'error') then 1 else 0 end) as tests_failed,
    sum(case when status = 'skipped' then 1 else 0 end) as nodes_skipped,
    string_agg(case when status in ('fail', 'error') then node_id end, ', ') as failed_nodes
from {{ source('ops', 'dq_results') }}
group by airflow_run_id, dbt_invocation_id
