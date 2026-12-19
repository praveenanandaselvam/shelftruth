#!/usr/bin/env bash
# ShelfTruth: publish the Spark output to Cloud Storage, then reload the BigQuery tables.
#   clean/       -> stg_shelftruth.<feed>     (partitioned by business_date, clustered)
#   quarantine/  -> ops.quarantine_<feed>     (only feeds that had bad rows)
#   audit/       -> ops.load_audit
# BigQuery load jobs are free, and --replace makes every run idempotent.
set -euo pipefail

PROJECT_ID="shelftruth"
BUCKET="gs://shelftruth-praveen-data"
FEEDS="pos_sales receipts onhand_snapshot opd_picks"

echo "== 1. Uploading Spark output to ${BUCKET} =="
for zone in clean quarantine audit; do
  # rsync copies only what changed; --exclude skips Spark's hidden .crc checksum files
  gcloud storage rsync --recursive --delete-unmatched-destination-objects \
    --exclude='.*\.crc$' "data/${zone}" "${BUCKET}/${zone}"
done

load() {  # load <dataset.table> <folder in the bucket> [extra bq flags]
  local table="$1" folder="$2"; shift 2
  echo "   loading ${table}"
  bq --project_id="$PROJECT_ID" load --replace --source_format=PARQUET "$@" \
    "${PROJECT_ID}:${table}" "${BUCKET}/${folder}/*"
}

echo "== 2. Loading staging tables =="
for feed in $FEEDS; do
  extra=(--time_partitioning_field=business_date --time_partitioning_type=DAY)
  if [ "$feed" != "receipts" ]; then
    extra+=(--clustering_fields=store_id,item_id)
  fi
  load "stg_shelftruth.${feed}" "clean/${feed}" "${extra[@]}"
done

echo "== 3. Loading quarantine and audit tables =="
for feed in $FEEDS; do
  if [ -n "$(find "data/quarantine/${feed}" -name '*.parquet' -print -quit 2>/dev/null)" ]; then
    load "ops.quarantine_${feed}" "quarantine/${feed}"
  else
    echo "   ${feed}: no quarantined rows, nothing to load"
  fi
done
load "ops.load_audit" "audit/load_audit"

echo "== Done =="
bq --project_id="$PROJECT_ID" ls stg_shelftruth
bq --project_id="$PROJECT_ID" ls ops
