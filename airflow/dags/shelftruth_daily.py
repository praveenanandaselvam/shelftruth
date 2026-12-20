"""ShelfTruth daily pipeline: one run per arrival day.

    wait for the 4 feed files -> Spark ingest -> load to BigQuery -> dbt build -> store test results

Each run processes the files that arrived on its date ({{ ds }}). Re-running a day is safe:
every step overwrites that day's output instead of adding to it, so backfills and retries
never create duplicates.
"""
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

REPO = os.environ.get("SHELFTRUTH_HOME", "/workspaces/shelftruth")
ALERT_LOG = Path(os.environ.get("SHELFTRUTH_ALERT_LOG", str(Path.home() / "airflow" / "alerts.log")))
IN_REPO = f"cd {REPO} && source .venv/bin/activate && "   # run every command with the project's tools

FEEDS = ["pos_sales", "receipts", "onhand_snapshot", "opd_picks"]
LATE_TOLERATED = {"opd_picks"}   # picks files are sometimes late: warn and carry on, the lookback catches up


def write_alert(level: str, message: str, context) -> None:
    """Append one line to the alert log. In production this would post to Slack, email or PagerDuty."""
    ti = context["ti"]
    line = (f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC | {level} | {message} | "
            f"run={context['run_id']} task={ti.task_id} try={ti.try_number}\n")
    ALERT_LOG.parent.mkdir(parents=True, exist_ok=True)
    with ALERT_LOG.open("a") as f:
        f.write(line)
    print(line)


def alert_on_failure(context) -> None:
    """Called once a task has failed for good (after its retries)."""
    write_alert("FAILED", f"{context['ti'].task_id} failed for arrival day {context['ds']}", context)


def alert_on_missing_file(context) -> None:
    """Called when a tolerated feed's file has not arrived in time and its sensor gives up."""
    feed = context["ti"].task_id.removeprefix("wait_for_")
    write_alert("WARNING", f"{feed} file for {context['ds']} has not arrived; continuing without it", context)


@dag(
    dag_id="shelftruth_daily",
    description="Ingest store feeds, model them in BigQuery and score phantom inventory",
    schedule="@daily",
    start_date=datetime(2016, 2, 23),
    end_date=datetime(2016, 5, 22),
    catchup=False,            # history is loaded with an explicit backfill, never by accident
    max_active_runs=1,        # runs share local folders, so process one day at a time
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "on_failure_callback": alert_on_failure,
    },
    tags=["shelftruth"],
)
def shelftruth_daily():
    sensors = []
    for feed in FEEDS:
        @task.sensor(
            task_id=f"wait_for_{feed}",
            poke_interval=15,
            timeout=60,                          # a real store feed would get hours; 60s keeps the demo short
            mode="poke",
            soft_fail=feed in LATE_TOLERATED,    # late picks -> skipped with a warning, not a failed run
            retries=0,
            on_skipped_callback=alert_on_missing_file,
        )
        def wait_for_file(feed_name: str = feed, ds=None) -> bool:
            folder = Path(REPO) / "data" / "landing" / feed_name / f"dt={ds}"
            return any(folder.glob(f"{feed_name}_*"))

        sensors.append(wait_for_file())

    spark_ingest = BashOperator(
        task_id="spark_ingest",
        bash_command=IN_REPO + "python spark/ingest_feeds.py {{ ds }}",
        trigger_rule="none_failed",              # run even if a tolerated feed was skipped
    )
    load_to_bigquery = BashOperator(
        task_id="load_to_bigquery",
        # The trailing space matters: Airflow treats a command ending in ".sh" as a template file name
        bash_command=IN_REPO + "bash scripts/load_staging.sh ",
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=IN_REPO + "cd dbt && dbt build",
        retries=1,       # one retry covers a BigQuery hiccup; a failing data test fails the same way again
    )
    store_test_results = BashOperator(
        task_id="store_test_results",
        bash_command=IN_REPO + "python scripts/store_dbt_results.py {{ run_id }}",
        retries=1,
    )

    sensors >> spark_ingest >> load_to_bigquery >> dbt_build
    # A teardown runs even when dbt_build fails, so failing test results are stored too,
    # yet it does not hide the failure: the run still turns red.
    dbt_build >> store_test_results.as_teardown()


shelftruth_daily()
