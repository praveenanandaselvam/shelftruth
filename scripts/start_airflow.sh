#!/usr/bin/env bash
# Start Airflow in the background: scheduler, DAG processor, triggerer and the web UI (port 8080).
set -euo pipefail
source "$(dirname "$0")/airflow_env.sh"
mkdir -p "$AIRFLOW_HOME"
if pgrep -f "airflow standalone" > /dev/null; then
  echo "Airflow is already running."
else
  nohup airflow standalone > "$AIRFLOW_HOME/standalone.log" 2>&1 &
  echo "Airflow is starting; give it about a minute. Log: $AIRFLOW_HOME/standalone.log"
fi
