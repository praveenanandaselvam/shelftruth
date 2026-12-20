# Runbook: the daily ShelfTruth run failed

Use this when an alert appears in `~/airflow/alerts.log` or a run turns red in Airflow.

## 1. Read the alert

Each alert line names the problem, the arrival day, the run and the task:

```
2026-12-20 02:34:40 UTC | FAILED | dbt_build failed for arrival day 2016-05-21 | run=... task=dbt_build try=2
```

- `WARNING` means a tolerated feed (picks) was late. No action is needed unless it is still missing after 3 days.
- `FAILED` means a task failed after its retries. Continue below.

## 2. Find the cause

Open Airflow (port 8080), click the red square for that day, then **Logs**.

| Failed task | Likely cause | What to do |
|---|---|---|
| `wait_for_pos_sales`, `wait_for_receipts`, `wait_for_onhand_snapshot` | A required file never arrived | Check `data/landing/<feed>/dt=<day>/`. Ask the feed owner to resend, then re-run the day. |
| `spark_ingest` | A file's structure changed (renamed or missing column) | Check the log and `unknown_columns` in `ops.load_audit`. Map the new column in `spark/ingest_feeds.py`, then re-run. |
| `load_to_bigquery` | Expired Google sign-in, or a quota error | Run `gcloud auth application-default login`, then re-run. |
| `dbt_build` | A model error or a failed data test | Find the failed node (below), fix the cause, then re-run. |
| `store_test_results` | Sign-in or BigQuery error while saving results | Re-run; it does not affect the data. |

To see which dbt test failed:

```sql
select built_at, tests_failed, nodes_skipped, failed_nodes
from mart.rpt_test_history
order by built_at desc
limit 5
```

| Failed test | Meaning | Action |
|---|---|---|
| `assert_daily_volume` | A feed sent far fewer rows than usual: a partial file | Compare the landing file's row count with the day before; get a complete file, then re-run the day |
| `assert_landing_matches_audit` | BigQuery holds a different number of rows than Spark wrote | Re-run `bash scripts/load_staging.sh`, then re-run the day |
| `assert_core_matches_staging` | A fact lost or gained rows during modelling | Check recent changes to the fact's SQL; run `dbt build --full-refresh -s <fact>` |
| `unique_*`, `unique_combination_*` | Duplicates got through | Check whether a day was re-sent under a new file name |

When a test fails, dbt skips the models downstream of it, so the store-facing lists keep the last good version. Stores are not affected while you fix the cause.

## 3. Re-run the day

```bash
cd /workspaces/shelftruth
bash scripts/run_day.sh 2016-05-21      # clears and re-runs the day, then waits and reports
```

Every step overwrites its own day, so a re-run never creates duplicates.

For a range of days:

```bash
source scripts/airflow_env.sh
airflow backfill create --dag-id shelftruth_daily --from-date 2016-05-18 --to-date 2016-05-20 --max-active-runs 1
```

A file more than 3 days late is outside the incremental lookback. Re-run its arrival day, then rebuild the facts once with `cd dbt && dbt build --full-refresh -s fct_sales_daily+`.

## 4. Confirm recovery

- The run is green in Airflow and `rpt_test_history` shows `tests_failed = 0`.
- Fact row counts match the staging views (the `assert_core_matches_staging` test passes).
- Every feed-day in `rpt_pipeline_daily` has `balanced = true`.

## Starting and stopping Airflow

```bash
bash scripts/start_airflow.sh           # start (about a minute)
pkill -f "airflow standalone"           # stop
cat ~/airflow/simple_auth_manager_passwords.json.generated   # the admin password
```
