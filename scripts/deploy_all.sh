#!/usr/bin/env bash
# ==============================================================================
# End-to-End GCP Data Engineering & AI Platform Deployment Script
# ==============================================================================

set -euo pipefail

PROJECT_ID="${GCP_PROJECT:-bank-data-platform-prod}"
REGION="${GCP_REGION:-us-central1}"
ENV="prod"

echo "=========================================================================="
echo "DEPLOYING ENTERPRISE BANKING DATA PLATFORM TO GCP [Project: ${PROJECT_ID}]"
echo "=========================================================================="

# 1. Terraform Infrastructure as Code
echo -e "\n---> Step 1: Deploying Terraform Infrastructure (GCS, Pub/Sub, BigQuery, IAM)..."
cd terraform
terraform init
terraform apply -auto-approve -var="project_id=${PROJECT_ID}" -var="region=${REGION}" -var="environment=${ENV}"
cd ..

# Retrieve created bucket & topic names
LANDING_BUCKET="gs://${PROJECT_ID}-lake-landing-${ENV}"
BRONZE_BUCKET="gs://${PROJECT_ID}-lake-bronze-${ENV}"
ARTIFACTS_BUCKET="gs://${PROJECT_ID}-lake-artifacts-${ENV}"
TRANSACTIONS_TOPIC="bank-transactions-raw-${ENV}"
ALERTS_TOPIC="bank-fraud-alerts-${ENV}"
RAW_BQ_TABLE="${PROJECT_ID}:bank_raw_${ENV}.streaming_transactions"
ALERTS_BQ_TABLE="${PROJECT_ID}:bank_dwh_${ENV}.fact_fraud_alerts"

# 2. Upload PySpark Jobs & Artifacts to GCS
echo -e "\n---> Step 2: Uploading PySpark scripts to Artifacts Lake..."
gsutil -m cp -r dataproc/jobs/* "${ARTIFACTS_BUCKET}/dataproc/jobs/"

# 3. Deploy Cloud Functions (Gen 2)
echo -e "\n---> Step 3: Deploying Ingestion Cloud Function (Gen 2)..."
gcloud functions deploy transaction-ingestor \
  --gen2 \
  --runtime=python311 \
  --region="${REGION}" \
  --source=cloud_functions/transaction_ingestor \
  --entry-point=ingest_transaction \
  --trigger-http \
  --allow-unauthenticated \
  --set-env-vars="GCP_PROJECT=${PROJECT_ID},TRANSACTIONS_TOPIC=${TRANSACTIONS_TOPIC}"

echo -e "\n---> Step 4: Deploying GCS Storage Reconciler Cloud Function..."
gcloud functions deploy gcs-batch-reconciler \
  --gen2 \
  --runtime=python311 \
  --region="${REGION}" \
  --source=cloud_functions/gcs_batch_reconciler \
  --entry-point=process_landing_file \
  --trigger-event-filters="type=google.cloud.storage.object.v1.finalized" \
  --trigger-event-filters="bucket=${PROJECT_ID}-lake-landing-${ENV}" \
  --set-env-vars="GCP_PROJECT=${PROJECT_ID},BRONZE_BUCKET=${PROJECT_ID}-lake-bronze-${ENV}"

# 4. Launch Dataflow Streaming Pipeline
echo -e "\n---> Step 5: Launching Cloud Dataflow Real-time Streaming Pipeline..."
python -m dataflow.streaming_fraud_detector \
  --runner=DataflowRunner \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --temp_location="${ARTIFACTS_BUCKET}/dataflow/temp" \
  --staging_location="${ARTIFACTS_BUCKET}/dataflow/staging" \
  --input_subscription="projects/${PROJECT_ID}/subscriptions/bank-transactions-raw-sub-${ENV}" \
  --output_alerts_topic="projects/${PROJECT_ID}/topics/${ALERTS_TOPIC}" \
  --output_bq_raw_table="${RAW_BQ_TABLE}" \
  --output_bq_alerts_table="${ALERTS_BQ_TABLE}" \
  --max_num_workers=5 &

echo "=========================================================================="
echo "DEPLOYMENT COMPLETE!"
echo "Platform is active and listening for streaming & batch banking transactions."
echo "=========================================================================="

