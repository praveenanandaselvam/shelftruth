-- One row per feed per arrival day, from the Spark job's audit: the pipeline health page.
-- A missing row is a missing file (for example the three late picks files).
select
    arrival_date,
    feed,
    files,
    rows_in,
    rows_quarantined,
    duplicates_removed,
    rows_out,
    rows_in = rows_quarantined + duplicates_removed + rows_out as balanced,
    run_at
from {{ source('ops', 'load_audit') }}
