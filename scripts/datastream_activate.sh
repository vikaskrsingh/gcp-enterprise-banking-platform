#!/usr/bin/env bash
# =============================================================================
# Datastream CDC Activation Script (run after terraform apply)
# =============================================================================
# Prerequisites:
#   1. Run scripts/datastream_postgres_setup.sql against Cloud SQL first
#   2. gcloud authenticated: gcloud auth login
#
# Usage:
#   chmod +x scripts/datastream_activate.sh
#   ./scripts/datastream_activate.sh
# =============================================================================

set -euo pipefail

PROJECT_ID="uplifted-logic-425918-a7"
ENVIRONMENT="dev"
REGION="us-central1"
STREAM_ID="banking-cdc-stream-${ENVIRONMENT}"
SOURCE_PROFILE="postgres-source-${ENVIRONMENT}"
DEST_PROFILE="bigquery-dest-${ENVIRONMENT}"

echo "=== Step 1: Create Datastream CDC Stream ==="
gcloud datastream streams create "${STREAM_ID}" \
  --location="${REGION}" \
  --project="${PROJECT_ID}" \
  --display-name="Core Banking Real-Time CDC Stream (Accounts & Customers)" \
  --source-name="projects/${PROJECT_ID}/locations/${REGION}/connectionProfiles/${SOURCE_PROFILE}" \
  --postgresql-source-config='{"replicationSlot":"datastream_slot","publication":"datastream_publication","includeObjects":{"postgresqlSchemas":[{"schema":"public","postgresqlTables":[{"table":"accounts"},{"table":"customers"}]}]}}' \
  --destination-name="projects/${PROJECT_ID}/locations/${REGION}/connectionProfiles/${DEST_PROFILE}" \
  --bigquery-destination-config='{"dataFreshness":"0s","sourceHierarchyDatasets":{"datasetTemplate":{"location":"US","datasetIdPrefix":"bank_raw_"}}}' \
  --backfill-all \
  --no-validate-only

echo "=== Step 2: Start the Stream ==="
gcloud datastream streams update "${STREAM_ID}" \
  --location="${REGION}" \
  --project="${PROJECT_ID}" \
  --state=RUNNING

echo "=== Done! Stream ${STREAM_ID} is now RUNNING ==="
echo "Monitor at: https://console.cloud.google.com/datastream/streams?project=${PROJECT_ID}"
