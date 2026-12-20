# ShelfTruth: finding phantom inventory before customers do

**Phantom inventory** is stock the system says is on the shelf when the shelf is empty. It hurts twice: online orders get picked against stock that isn't there (a *nil-pick*), and replenishment trusts the system count, so the item is never reordered. The shelf stays empty until someone happens to count it.

Inventory record inaccuracy is well documented in retail research ([DeHoratius and Raman, 2008](https://ideas.repec.org/a/inm/ormnsc/v54y2008i4p627-641.html)). ShelfTruth is an end-to-end data pipeline that ingests store feeds, models them in BigQuery and flags shelves whose on-hand count can't be trusted, so a store knows what to count first and online ordering stops promising stock that isn't there.

> **Real Walmart demand, simulated store feeds.** Demand comes from Walmart's public M5 dataset (Kaggle). The store feeds built on top of it are simulated, with problems planted on purpose so every part of the pipeline can be tested and scored. No internal Walmart data, systems or numbers are used, and this is not a description of how Walmart's systems work; it is how I would approach the problem.

**Dashboard:** [Open the dashboard](https://datastudio.google.com/s/iweEfDTF4-M)

## Results

Every number below comes from the pipeline's own tables. Detection is scored on 5 **held-out test stores** that were never used for tuning.

| Result | Value |
|---|---|
| Planted phantoms caught (recall), test stores | **90.4%** (254 of 281) |
| Flags that were real (precision), test stores | **99.6%** (254 of 255)* |
| Median time from empty shelf to flag | **7 days** |
| Failed online order lines that hiding the item would have prevented | **1,447 of 1,741** (83%) |
| Rows received / quarantined / duplicates removed | 4,361,160 / 2,269 / 11,298 |
| Feed-days that reconcile (in = quarantined + duplicates + out) | **355 of 355** |
| Schema change (picks renamed `qty` to `quantity` on 8 Apr 2016) | all 284,373 pick rows loaded, 0 rejected |
| Cycle-count query, unoptimized vs partitioned + clustered | 125.5 MB to 1.1 MB scanned (**99.1% less**) |
| dbt data tests | 71, including reconciliation and volume checks |

\* The simulator has no picker mistakes or misplaced stock, so precision here is close to perfect. Real stores would be lower; adding that noise to the simulator and re-tuning is the next step.

## Architecture

```mermaid
flowchart LR
    M5[Walmart M5 demand<br/>Kaggle] --> SIM[Feed simulator<br/>planted defects]
    SIM --> LZ[Landing zone<br/>dt=arrival day]
    LZ --> SP[PySpark ingest<br/>validate, quarantine,<br/>dedupe, audit]
    SP --> GCS[Cloud Storage]
    GCS --> STG[BigQuery staging]
    STG --> DBT[dbt: staging views,<br/>star schema, detection mart]
    DBT --> DS[Data Studio<br/>store and pipeline pages]
    AF[Airflow DAG<br/>sensors, retries, alerts] -.orchestrates.-> SP
    AF -.-> STG
    AF -.-> DBT
```

| Layer | Tool | What it does |
|---|---|---|
| Ingest | PySpark 4.2 | Reads raw files as text, converts types safely, quarantines bad rows with a reason, removes duplicates with a window function, writes one audit row per feed per day |
| Storage | Cloud Storage, BigQuery | Landing and clean zones in the bucket; staging tables partitioned by day and clustered by store and item |
| Modelling | dbt 1.12 | Staging views, a star schema (3 dimensions, 4 incremental facts), the detection mart and report tables, all tested |
| Orchestration | Airflow 3.4 | One run per arrival day: wait for files, ingest, load, build, store test results |
| Reporting | Data Studio | A store page (what to count first) and a pipeline page (feeds, tests, detection) |

**dbt lineage:** sources on the left, staging and the star schema in the middle, detection and reports on the right. The answer key feeds only the two evaluation reports.

![dbt lineage graph](docs/lineage.png)

## How detection works

`mart_inventory_trust` scores every store, item and day with three signals:

1. **Stuck count:** the system still shows stock, so it will never reorder.
2. **Silence:** nobody has bought one for *n* days. If the item were really on the shelf, the chance of that is P = e^(-λn), where λ comes from how often it sold in the 4 weeks before it went quiet. Silence scores -log10(P), **capped at 4**.
3. **Failed picks:** online pickers came back empty-handed while the system showed stock. **3 points each**, up to 3.

A shelf is **"Do not trust"** at a score of 4.5 or more. The threshold was chosen on 5 tune stores by a fixed rule (the lowest threshold with at least 90% precision) and reported on the other 5.

Why silence is capped: on lumpy demand, items often go quiet simply because nobody wanted them that month. In the sweep, a threshold of 4.0 (reachable by silence alone) flagged 1,316 items at 23.7% precision; 4.5 (needs a failed pick) flagged 288 at 99.7%. A failed pick is what separates "empty shelf" from "no demand".

## Pipeline engineering

- **Idempotent everywhere.** Spark overwrites only the arrival days it processes, BigQuery loads replace, and dbt facts swap whole daily partitions (`insert_overwrite`). Seven orchestrated runs, including a 3-day backfill and a re-run of a failed day, left every count unchanged.
- **Late files.** The landing zone is organised by arrival day. A late picks file raises a warning, the run continues, and a 3-day incremental lookback picks the file up when it lands.
- **Schema drift.** The picks feed renamed `qty` to `quantity` mid-stream; both versions are mapped to one column and tagged with a schema version.
- **Bad rows are quarantined, never dropped silently,** each with a reason (missing item, negative units, unreadable date).
- **A chain of reconciliation tests:** Spark's audit matches BigQuery, staging matches the facts, and every feed-day balances.
- **A volume test catches partial files**, which reconciliation can't: if a store sends 10 rows instead of 12,000, every row that arrived still balances.
- **A circuit breaker.** In a planted partial-file run, the volume test failed, dbt skipped the 19 detection models and tests downstream, the run turned red after one retry, and an alert fired. Stores kept the previous day's lists. Restoring the file and re-running the day fixed everything.
- **Contracts** on the dimensions, so a breaking column change stops the build.
- **Test history** is stored after every run (`ops.dq_results`), even failed ones, so data quality can be tracked over time.

## Decisions and trade-offs

| Decision | Why | In production |
|---|---|---|
| Spark in local mode | About 48,000 rows a day (4.4M over 90 days) fits one machine; the same code scales out | Dataproc Serverless |
| Airflow standalone in the Codespace, not Docker | Tasks call Java, the gcloud CLI and dbt, which already live there; a container would duplicate them | Cloud Composer, with the same DAG |
| Answer key loaded only for evaluation | Only the two evaluation reports read it; the lineage graph proves detection never does | n/a |
| Partition by day, cluster by store and item | Built for the most common question: today's list for one store | Same; q3 below shows the limit |
| Alerts written to a log | Keeps the demo self-contained | Slack or PagerDuty notifier |

**What didn't work, and what I learned:**
- A first detector scored silence without a cap. On lumpy demand under 15% of its flags were real; capping silence and requiring a failed pick fixed it.
- An early version reset the silence clock on any delivery. It would have missed *receiving phantoms*: stock recorded as delivered that never reaches the shelf.
- BigQuery rejected `LN(0)` when an item sold out on the same day it sold; my local test database had silently returned infinity. The fix counts a day with a sale as in stock.
- One-item history queries saved only 0.8%: they don't filter by date, and daily partitions here (about 1.4 MB) are too small for clustering to skip anything.
- SQLite, Airflow's development database, allows one writer at a time and refused a backfill while the scheduler was busy: the reason production Airflow uses PostgreSQL.

## Repository

```
scripts/          setup_gcp.sh, slice_m5.py, simulate_feeds.py, load_staging.sh, make_calendar_seed.py,
                  store_dbt_results.py, cost_experiment.sh, airflow_env.sh, start_airflow.sh, run_day.sh
spark/            ingest_feeds.py            PySpark ingestion
sql/              landing and staging checks
dbt/              models/staging, models/core, models/mart, seeds, tests, macros
airflow/dags/     shelftruth_daily.py        the daily pipeline
STANDARDS.md      conventions this project follows
RUNBOOK.md        what to do when the daily run fails
```

## How to run

Requires a Google Cloud project and a Kaggle account. Each step is safe to re-run.

```bash
bash scripts/setup_gcp.sh                     # bucket and BigQuery datasets
# download the M5 data from Kaggle into data/raw/ (kaggle competitions download -c m5-forecasting-accuracy)
python scripts/slice_m5.py                    # last 90 days of real demand
python scripts/simulate_feeds.py              # 4 store feeds with planted defects
python spark/ingest_feeds.py                  # validate, quarantine, dedupe, audit
bash scripts/load_staging.sh                  # publish to Cloud Storage and BigQuery
python scripts/make_calendar_seed.py
(cd dbt && dbt build)                         # models and tests
bash scripts/start_airflow.sh && bash scripts/run_day.sh 2016-05-22   # one orchestrated day
bash scripts/cost_experiment.sh               # partitioned vs unoptimized
```

## Stack

Python 3.14 · PySpark 4.2.1 · Google Cloud Storage · BigQuery · dbt-core 1.12.8 with dbt-bigquery 1.12.5 · Apache Airflow 3.4.1 · Data Studio · GitHub Codespaces and Actions
