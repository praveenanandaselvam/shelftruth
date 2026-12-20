#!/usr/bin/env bash
# Run (or re-run) the shelftruth_daily DAG for one arrival day, wait for it, and report.
#   bash scripts/run_day.sh 2016-05-21
# A day that has never run is triggered; a day that already ran is cleared, which makes
# Airflow run all its tasks again. Safe either way, because every step is idempotent.
DAY="$1"
source "$(dirname "$0")/airflow_env.sh"

runs() { airflow dags list-runs shelftruth_daily -o plain 2>/dev/null | awk 'NR>1 {print substr($5,1,10), $3}'; }

for attempt in 1 2 3; do   # SQLite allows one writer at a time, so retry if Airflow is busy
  if runs | grep -q "^${DAY} "; then
    airflow tasks clear shelftruth_daily --start-date "$DAY" --end-date "$DAY" --yes > /tmp/run_day.log 2>&1 \
      && echo "Re-running ${DAY}" && break
  else
    airflow dags trigger shelftruth_daily --logical-date "$DAY" > /tmp/run_day.log 2>&1 \
      && echo "Triggered ${DAY}" && break
  fi
  echo "Airflow busy, retrying in 20s"; sleep 20
done

sleep 20
while runs | grep "^${DAY} " | grep -qE "queued|running"; do
  echo "$(date +%H:%M:%S) ${DAY} still running..."; sleep 30
done
echo "Result: $(runs | grep "^${DAY} ")"
echo "Latest alerts:"; tail -n 3 "$HOME/airflow/alerts.log" 2>/dev/null ||
echo " (none)"
