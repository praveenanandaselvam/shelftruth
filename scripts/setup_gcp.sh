#!/usr/bin/env bash
# ShelfTruth: one-time Google Cloud setup (bucket + BigQuery datasets).
# Safe to run more than once: it skips anything that already exists.
set -euo pipefail

PROJECT_ID="shelftruth"
REGION="us-central1"
BUCKET="gs://shelftruth-praveen-data"

echo "Enabling APIs..."
gcloud services enable bigquery.googleapis.com storage.googleapis.com --project "$PROJECT_ID"

echo "Creating bucket ${BUCKET} ..."
if gcloud storage buckets describe "$BUCKET" >/dev/null 2>&1; then
  echo "  bucket already exists, skipping"
else
  gcloud storage buckets create "$BUCKET" --project "$PROJECT_ID" \
    --location "$REGION" --uniform-bucket-level-access
fi

echo "Creating BigQuery datasets..."
for ds in stg_shelftruth core mart ops; do
  if bq --project_id="$PROJECT_ID" show "${PROJECT_ID}:${ds}" >/dev/null 2>&1; then
    echo "  ${ds} already exists, skipping"
  else
    bq --project_id="$PROJECT_ID" --location="$REGION" mk --dataset \
      --description "ShelfTruth ${ds} layer" "${PROJECT_ID}:${ds}"
  fi
done

echo "Done. Datasets:"
bq --project_id="$PROJECT_ID" ls
echo "Buckets:"
gcloud storage ls --project "$PROJECT_ID"
