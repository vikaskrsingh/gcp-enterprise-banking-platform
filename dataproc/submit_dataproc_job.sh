#!/usr/bin/env bash
# ==============================================================================
# Cloud Dataproc Job Submission Script (Standard Cluster & Dataproc Serverless)
# ==============================================================================

set -euo pipefail

PROJECT_ID="${GCP_PROJECT:-bank-data-platform-prod}"
REGION="${GCP_REGION:-us-central1}"
CLUSTER_NAME="bank-ephemeral-dataproc-cluster"
ARTIFACTS_BUCKET="gs://${PROJECT_ID}-lake-artifacts-prod"
BRONZE_BUCKET="gs://${PROJECT_ID}-lake-bronze-prod"
GOLD_BUCKET="gs://${PROJECT_ID}-lake-gold-prod"
BQ_DATASET="bank_marts_prod"

JOB_NAME="${1:-reconciliation}" # options: reconciliation, aml, customer_360

echo "Submitting Dataproc Job: ${JOB_NAME} on Project: ${PROJECT_ID}..."

case "${JOB_NAME}" in
  reconciliation)
    gcloud dataproc jobs submit pyspark \
      "${ARTIFACTS_BUCKET}/dataproc/jobs/eod_ledger_reconciliation.py" \
      --cluster="${CLUSTER_NAME}" \
      --region="${REGION}" \
      --project="${PROJECT_ID}" \
      --jars="gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar" \
      -- \
      "${BRONZE_BUCKET}/reconciliation_dumps/transactions.parquet" \
      "${BRONZE_BUCKET}/reconciliation_dumps/ledger_eod.csv" \
      "${GOLD_BUCKET}/reconciliation_gold/" \
      "${PROJECT_ID}:${BQ_DATASET}.mart_daily_reconciliation"
    ;;

  aml)
    gcloud dataproc jobs submit pyspark \
      "${ARTIFACTS_BUCKET}/dataproc/jobs/aml_graph_analysis.py" \
      --cluster="${CLUSTER_NAME}" \
      --region="${REGION}" \
      --project="${PROJECT_ID}" \
      --jars="gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar" \
      -- \
      "${BRONZE_BUCKET}/reconciliation_dumps/transactions.parquet" \
      "${GOLD_BUCKET}/aml_gold/" \
      "${PROJECT_ID}:${BQ_DATASET}.mart_aml_suspicious_activity"
    ;;

  customer_360)
    gcloud dataproc jobs submit pyspark \
      "${ARTIFACTS_BUCKET}/dataproc/jobs/customer_risk_360.py" \
      --cluster="${CLUSTER_NAME}" \
      --region="${REGION}" \
      --project="${PROJECT_ID}" \
      --jars="gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar" \
      -- \
      "${BRONZE_BUCKET}/reconciliation_dumps/transactions.parquet" \
      "${GOLD_BUCKET}/features_gold/" \
      "${PROJECT_ID}:${BQ_DATASET}.mart_customer_risk_features"
    ;;

  serverless)
    echo "Submitting via Dataproc Serverless Batches..."
    gcloud dataproc batches submit pyspark \
      "${ARTIFACTS_BUCKET}/dataproc/jobs/aml_graph_analysis.py" \
      --region="${REGION}" \
      --project="${PROJECT_ID}" \
      --batch="aml-batch-$(date +%s)" \
      --jars="gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar" \
      -- \
      "${BRONZE_BUCKET}/reconciliation_dumps/transactions.parquet" \
      "${GOLD_BUCKET}/aml_gold/" \
      "${PROJECT_ID}:${BQ_DATASET}.mart_aml_suspicious_activity"
    ;;

  *)
    echo "Unknown job: ${JOB_NAME}. Choose: reconciliation, aml, customer_360, serverless"
    exit 1
    ;;
esac

echo "Job execution initiated successfully."

