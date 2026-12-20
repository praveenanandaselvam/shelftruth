# ShelfTruth engineering standards

The conventions this project follows, so that anyone can read, change and run it safely.

## Naming

| Prefix | Layer | Example | Materialised as |
|---|---|---|---|
| `stg_` | One clean view per source feed: names, types, de-duplication | `stg_opd_picks` | view |
| `dim_` | Things: stores, items, days | `dim_store` | table, with a contract |
| `fct_` | Events and measurements at a stated grain | `fct_sales_daily` | incremental table |
| `int_` | Intermediate building blocks, not for reporting | `int_item_store_daily` | table |
| `mart_` | Business logic for one purpose | `mart_inventory_trust` | table |
| `rpt_` | Small, ready-to-read outputs for people and dashboards | `rpt_cycle_count_list` | table or view |

- Columns are `snake_case`; dates end in `_date`, timestamps in `_at`, booleans start with `is_` or `has_`.
- Units go in the name when they matter: `est_lost_sales_usd`, `execution_seconds`.

## SQL

- Lowercase keywords, one column per line, a trailing comment for anything not obvious.
- Common table expressions (`with ...`) named for what they hold, never `t1`, `t2`.
- Explicit `inner join` / `left join` with explicit `on` conditions; no `select *` in a model's final select.
- Every model starts with a comment saying its grain: "One row per store, item and business day".
- Reference other models with `ref()` and raw tables with `source()`; never hard-code a dataset name.

## dbt

- Every model's grain has a uniqueness test (`unique` or `unique_combination`).
- Keys get `not_null`; foreign keys get `relationships`; status columns get `accepted_values`.
- Facts reconcile to their staging views, and staging reconciles to the Spark audit.
- Facts are incremental with `insert_overwrite` on `business_date` and a lookback (`var('lookback_days')`) longer than the latest a file can arrive.
- Thresholds and store lists are `vars` in `dbt_project.yml`, with a comment saying where each value came from.

## Pipelines

- **Idempotent:** re-running a day must give the same result as running it once. Overwrite by partition; never append blindly.
- **Nothing is dropped silently:** a bad row goes to quarantine with a reason; a missing file raises an alert.
- **Late data is expected:** organise landing data by arrival day, and size the lookback to the latest known delay.
- **Retries are for temporary failures.** A failing data test fails the same way again, so it gets at most one retry before the alert.

## Cost

- Partition large tables by date and cluster by the columns most queries filter on.
- Queries on partitioned tables filter on the partition column.
- A byte limit per query (`maximum_bytes_billed`) is set in `~/.bigqueryrc` and the dbt profile, so a mistake fails instead of costing money.
- Dashboards read small `rpt_` tables, not raw facts.

## Security

- No keys or passwords in Git. dbt and the scripts sign in with the developer's own Google account (application-default credentials); `profiles.yml` holds no secrets.
- `data/`, `dbt/target/` and `dbt/logs/` are never committed.
- The simulator's answer key is read only by the evaluation reports.

## Commits

- One commit per working change, with a message that says what changed and, where useful, the measured result.
- Before pushing: `dbt build` passes and GitHub Actions checks are green.
