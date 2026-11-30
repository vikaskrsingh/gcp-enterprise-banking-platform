# Enterprise Banking Data Platform on GCP - Resource Cleanup & Tear-Down Guide

> [!WARNING]
> Executing this guide will permanently delete all cloud resources, including Cloud SQL databases, BigQuery datasets, Cloud Storage buckets, Datastream replication slots, and Cloud Functions. Ensure all required analytical results and audit data are exported before proceeding.

---

## 1. Automated One-Click Teardown (Recommended)

To avoid manual steps and guarantee that all resources—including those created outside Terraform (e.g. Google Datastream stream, Cloud SQL logical replication slots, Datastream-generated BigQuery datasets)—are completely deleted to halt billing:

```bash
# Interactive mode (prompts for confirmation):
python scripts/destroy_all_resources.py

# Or unattended mode:
python scripts/destroy_all_resources.py --auto-approve
```

---

## 2. Clean-Up Execution Flow & Dependencies

If cleaning up manually, cloud dependencies must be destroyed in strict reverse order to prevent deadlocks:

```
[1. Stop & Delete Datastream CDC] 
         ↓
[2. Drop PostgreSQL Replication Slot & Publication]
         ↓
[3. Delete Cloud Functions Gen 2 & Eventarc Triggers]
         ↓
[4. Empty Google Cloud Storage Buckets]
         ↓
[5. Delete Datastream-Created BigQuery Datasets]
         ↓
[6. Execute Terraform Destroy for All Modules]
```

---

## 3. Step-by-Step Manual Tear-Down Instructions

### Step 1: Terminate and Delete Google Datastream Stream
The stream must be paused and deleted first so that it releases its logical lock on the Cloud SQL replication slot:

```bash
PROJECT_ID="uplifted-logic-425918-a7"
LOCATION="us-central1"

# Pause and delete the stream
gcloud datastream streams pause banking-cdc-stream-dev --location=$LOCATION --project=$PROJECT_ID --quiet
gcloud datastream streams delete banking-cdc-stream-dev --location=$LOCATION --project=$PROJECT_ID --quiet
```

---

### Step 2: Drop Cloud SQL Replication Slot and CDC User
If the replication slot is not dropped before Cloud SQL destruction, PostgreSQL WAL files may cause instance termination delays.

Run a clean-up Python script using `pg8000`:
```python
import pg8000.native

# Connect as postgres admin to Cloud SQL instance IP
conn = pg8000.native.Connection(
    user="postgres",
    password="<DB_PASSWORD>",
    host="<CLOUD_SQL_PUBLIC_IP>",
    database="banking_oltp"
)

# Terminate replication and drop publication/slot
conn.run("SELECT pg_drop_replication_slot('datastream_cdc_slot') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'datastream_cdc_slot');")
conn.run("DROP PUBLICATION IF EXISTS datastream_pub;")
conn.run("DROP USER IF EXISTS datastream_cdc_user;")
conn.close()
print("PostgreSQL CDC objects successfully cleaned up.")
```

---

### Step 3: Delete Cloud Functions (Gen 2)
Delete the 3 Cloud Functions:

```bash
gcloud functions delete bank-transaction-ingestor --region=us-central1 --project=$PROJECT_ID --gen2 --quiet
gcloud functions delete bank-dlq-remediator --region=us-central1 --project=$PROJECT_ID --gen2 --quiet
gcloud functions delete bank-gcs-batch-reconciler --region=us-central1 --project=$PROJECT_ID --gen2 --quiet
```

---

### Step 4: Empty Google Cloud Storage Buckets
Terraform will fail to delete GCS buckets if they contain data (unless `force_destroy = true` is set on every bucket). Clean them using `gcloud storage rm`:

```bash
gcloud storage rm --recursive gs://uplifted-logic-425918-a7-landing-dev/**
gcloud storage rm --recursive gs://uplifted-logic-425918-a7-lake-bronze-dev/**
gcloud storage rm --recursive gs://uplifted-logic-425918-a7-lake-silver-dev/**
gcloud storage rm --recursive gs://uplifted-logic-425918-a7-lake-artifacts-dev/**
```

---

### Step 5: Delete Datastream-Created BigQuery Dataset
Datastream dynamically provisions the `bank_raw_public` dataset in BigQuery. Because this dataset was not created by Terraform, delete it using the `bq` CLI:

```bash
bq rm -r -f -d uplifted-logic-425918-a7:bank_raw_public
```

---

### Step 6: Terraform Destroy
Navigate to the Terraform directory and destroy all remaining infrastructure:

```bash
cd c:\Users\vikas\gcp-project\terraform

terraform destroy -auto-approve \
  -var="project_id=uplifted-logic-425918-a7" \
  -var="environment=dev"
```

This systematically tears down:
- Cloud SQL Instance & Databases
- BigQuery Datasets (`bank_raw_dev`, `bank_dwh_dev`, `bank_marts_dev`)
- Pub/Sub Topics & Subscriptions (`bank-transactions-stream-dev`, `bank-transactions-dlq-dev`)
- GCS Buckets (Landing, Bronze, Silver, Artifacts)
- IAM Service Accounts & Role Bindings
- Dataplex Taxonomy Tags
- Datastream Connection Profiles
- Cloud Monitoring Alert Policies & Metric Filters
- Secret Manager Secrets

---

## 4. Post-Cleanup Verification Checklist

Run these quick checks to ensure zero lingering costs or resources:

```bash
# 1. Verify no active Cloud SQL instances remain
gcloud sql instances list --project=$PROJECT_ID

# 2. Verify no active Cloud Functions remain
gcloud functions list --regions=us-central1 --project=$PROJECT_ID

# 3. Verify no GCS buckets remain
gcloud storage ls --project=$PROJECT_ID

# 4. Verify no BigQuery datasets remain
bq ls --project_id=$PROJECT_ID

# 5. Verify no Datastream streams remain
gcloud datastream streams list --location=us-central1 --project=$PROJECT_ID
```
All commands should return empty lists.
