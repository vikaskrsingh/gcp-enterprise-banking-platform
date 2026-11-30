# Enterprise Banking Data Platform on GCP - Micro-Level Deployment & Operations Manual

This guide provides an exhaustive, micro-level operational walkthrough for deploying, verifying, managing, and maintaining the Banking Data Platform on Google Cloud Platform.

---

## 1. Prerequisites & Environment Micro-Specification

### Required Tooling & Runtime Binaries
| Binary / Package | Minimum Version | Verification Command | Purpose in Platform |
|---|---|---|---|
| **Google Cloud SDK (`gcloud`)** | 450.0.0+ | `gcloud version` | GCP CLI interface, authentication, and service orchestration |
| **BigQuery CLI (`bq`)** | 2.0.95+ | `bq version` | Query execution, schema migration, dataset manipulation |
| **Terraform CLI** | 1.5.0+ | `terraform version` | Infrastructure as Code (IaC) orchestrator |
| **Python Runtime** | 3.11.x | `python --version` | Application code, microservices, batch scripts, and test runners |
| **pg8000** | 1.30.0+ | `python -c "import pg8000; print(pg8000.__version__)"` | Pure-Python PostgreSQL driver (eliminates `psql.exe` dependency) |
| **google-cloud-storage** | 2.10.0+ | `python -c "import google.cloud.storage"` | GCS Python SDK for landing/bronze operations |
| **google-cloud-pubsub** | 2.18.0+ | `python -c "import google.cloud.pubsub_v1"` | Pub/Sub publisher/subscriber Python SDK |
| **google-cloud-bigquery** | 3.11.0+ | `python -c "import google.cloud.bigquery"` | BigQuery Storage Write API and SQL client |
| **aiohttp** | 3.8.0+ | `python -c "import aiohttp"` | Asynchronous HTTP client for high-throughput load tests |

### Identity, Project & Scope Setup
Before executing any infrastructure commands, configure the target environment:

```bash
# 1. Authenticate user identity
gcloud auth login

# 2. Authenticate Application Default Credentials (ADC) for Python/Terraform SDKs
# Note: Check ALL boxes in browser including Cloud SQL and Cloud Storage management!
gcloud auth application-default login --scopes="openid,https://www.googleapis.com/auth/userinfo.email,https://www.googleapis.com/auth/cloud-platform,https://www.googleapis.com/auth/sqlservice.login"

# 3. Configure default project & region
gcloud config set project uplifted-logic-425918-a7
gcloud config set compute/region us-central1
```

---

## 2. Step 1: Infrastructure as Code (Terraform Micro-Steps)

Navigate to the Terraform directory:
```bash
cd c:\Users\vikas\gcp-project\terraform
```

### 1.1 Provider Locking & Module Tree
The project uses Terraform with 10 modular sub-packages:
- `modules/cloud_sql`: Provisions PostgreSQL 15, enables `cloudsql.logical_decoding = on`, allocates 10GB SSD with auto-resize, and configures authorized IP subnets.
- `modules/bigquery`: Provisions datasets `bank_raw_dev`, `bank_dwh_dev`, `bank_marts_dev` with 90-day partition expiration on raw staging.
- `modules/gcs`: Provisions 4 buckets (`landing`, `lake-bronze`, `lake-silver`, `lake-artifacts`) with Uniform Bucket-Level Access.
- `modules/pubsub`: Creates streaming topic `bank-transactions-stream-dev`, dead letter topic `bank-transactions-dlq-dev`, and subscriptions with 7-day retention.
- `modules/iam`: Creates dedicated service accounts (`sa-functions-dev`, `sa-dataflow-dev`, `sa-dataproc-dev`) with least-privilege role bindings.
- `modules/dataplex`: Configures taxonomy tags for PCI-DSS/PII governance.
- `modules/secret_manager`: Provisions encrypted secret containers for database admin and Datastream CDC passwords.
- `modules/monitoring`: Creates metric threshold alert policies for DLQ backlog, Cloud Functions error rates, and Dataflow system lag.
- `modules/datastream`: Creates Connection Profiles for PostgreSQL source and BigQuery destination.
- `modules/dataproc`: Configures Dataproc Autoscaling Policy using 10 primary workers and up to 30 preemptible Spot VMs.

### 1.2 Execution Commands
```bash
# Initialize provider plugins
terraform init

# Validate configuration syntax
terraform validate

# Execute dry-run execution plan
terraform plan -var="project_id=uplifted-logic-425918-a7" -var="environment=dev" -out=tfplan

# Apply infrastructure plan
terraform apply -auto-approve tfplan
```

---

## 3. Step 2: PostgreSQL CDC Bootstrapping & Datastream Activation

Because Google Datastream validates the existence of the source logical replication slot *before* the stream can be initialized, this step executes post-Terraform.

### 2.1 Database Initialization via Pure-Python `pg8000`
Run the automated bootstrap script:
```bash
cd c:\Users\vikas\gcp-project
python scripts/setup_datastream_postgres.py
```

#### What This Script Executes Internally:
1. Connects to the Cloud SQL public IP as `postgres` admin.
2. Creates the target database schemas:
   ```sql
   CREATE TABLE IF NOT EXISTS public.customers (
       customer_id VARCHAR(50) PRIMARY KEY,
       full_name VARCHAR(100) NOT NULL,
       risk_tier VARCHAR(20) NOT NULL,
       customer_segment VARCHAR(30) DEFAULT 'RETAIL',
       country_of_residence VARCHAR(3) DEFAULT 'USA',
       pep_flag BOOLEAN DEFAULT FALSE,
       kyc_status VARCHAR(20) DEFAULT 'VERIFIED',
       created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
       updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
   );

   CREATE TABLE IF NOT EXISTS public.accounts (
       account_id VARCHAR(50) PRIMARY KEY,
       customer_id VARCHAR(50) REFERENCES public.customers(customer_id),
       account_type VARCHAR(30) NOT NULL,
       balance NUMERIC(18, 4) NOT NULL,
       currency VARCHAR(3) NOT NULL,
       status VARCHAR(20) NOT NULL,
       created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
       updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
   );
   ```
3. Creates dedicated CDC user with replication role:
   ```sql
   DO $$
   BEGIN
       IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'datastream_cdc_user') THEN
           CREATE USER datastream_cdc_user WITH PASSWORD 'DevPassword123!' REPLICATION;
       END IF;
   END
   $$;
   GRANT SELECT ON ALL TABLES IN SCHEMA public TO datastream_cdc_user;
   ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO datastream_cdc_user;
   ```
4. Creates PostgreSQL publication:
   ```sql
   CREATE PUBLICATION datastream_pub FOR TABLE public.customers, public.accounts;
   ```
5. Creates logical replication slot using `pgoutput`:
   ```sql
   SELECT pg_create_logical_replication_slot('datastream_cdc_slot', 'pgoutput')
   WHERE NOT EXISTS (
       SELECT 1 FROM pg_replication_slots WHERE slot_name = 'datastream_cdc_slot'
   );
   ```

### 2.2 Datastream Stream Activation
Execute stream creation pointing to connection profiles generated by Terraform:
```bash
gcloud datastream streams create banking-cdc-stream-dev \
  --location=us-central1 \
  --display-name="Banking CDC Stream (dev)" \
  --source=projects/uplifted-logic-425918-a7/locations/us-central1/connectionProfiles/bank-cloudsql-pg-profile-dev \
  --postgresql-source-config=scripts/datastream_pg_source.json \
  --destination=projects/uplifted-logic-425918-a7/locations/us-central1/connectionProfiles/bank-bigquery-profile-dev \
  --bigquery-destination-config=scripts/datastream_bq_dest.json \
  --backfill-all

# Start replication
gcloud datastream streams start banking-cdc-stream-dev --location=us-central1
```

Verify stream status:
```bash
gcloud datastream streams describe banking-cdc-stream-dev --location=us-central1 --format="value(state)"
# Expected output: RUNNING
```

---

## 4. Step 3: Serverless Cloud Functions (Gen 2) Deployment

Deploy all 3 functions with explicit environment variable mapping:

### 3.1 Real-time Ingestion Function (`bank-transaction-ingestor`)
```bash
cd c:\Users\vikas\gcp-project\cloud_functions\transaction_ingestor

gcloud functions deploy bank-transaction-ingestor \
  --gen2 \
  --runtime=python311 \
  --region=us-central1 \
  --source=. \
  --entry-point=ingest_transaction \
  --trigger-http \
  --allow-unauthenticated \
  --min-instances=1 \
  --max-instances=20 \
  --concurrency=80 \
  --memory=512Mi \
  --service-account=sa-functions-dev@uplifted-logic-425918-a7.iam.gserviceaccount.com \
  --set-env-vars="^:^PROJECT_ID=uplifted-logic-425918-a7:PUBSUB_TOPIC=bank-transactions-stream-dev:DLQ_TOPIC=bank-transactions-dlq-dev:ENVIRONMENT=dev"
```

### 3.2 Dead Letter Queue Remediator (`bank-dlq-remediator`)
```bash
cd c:\Users\vikas\gcp-project\cloud_functions\dlq_remediator

gcloud functions deploy bank-dlq-remediator \
  --gen2 \
  --runtime=python311 \
  --region=us-central1 \
  --source=. \
  --entry-point=remediate_dlq \
  --trigger-topic=bank-transactions-dlq-dev \
  --memory=512Mi \
  --service-account=sa-functions-dev@uplifted-logic-425918-a7.iam.gserviceaccount.com \
  --set-env-vars="^:^PROJECT_ID=uplifted-logic-425918-a7:BRONZE_BUCKET=uplifted-logic-425918-a7-lake-bronze-dev:ENVIRONMENT=dev"
```

### 3.3 GCS Batch Control File Reconciler (`bank-gcs-batch-reconciler`)
```bash
cd c:\Users\vikas\gcp-project\cloud_functions\gcs_batch_reconciler

gcloud functions deploy bank-gcs-batch-reconciler \
  --gen2 \
  --runtime=python311 \
  --region=us-central1 \
  --source=. \
  --entry-point=process_landing_file \
  --trigger-event-filters="type=google.cloud.storage.object.v1.finalized" \
  --trigger-event-filters="bucket=uplifted-logic-425918-a7-landing-dev" \
  --memory=1024Mi \
  --timeout=300s \
  --service-account=sa-functions-dev@uplifted-logic-425918-a7.iam.gserviceaccount.com \
  --set-env-vars="^:^PROJECT_ID=uplifted-logic-425918-a7:BRONZE_BUCKET=uplifted-logic-425918-a7-lake-bronze-dev:ENVIRONMENT=dev"
```

---

## 5. Step 4: BigQuery Lakehouse SQL Deployment

Deploy all SQL files sequentially using the migration runner:
```bash
cd c:\Users\vikas\gcp-project
python scripts/deploy_bigquery_sql.py
```

### Breakdown of SQL Scripts Executed:
1. `01_ddl_tables.sql`: Builds base tables partitioned by `DATE(transaction_timestamp)` and clustered on `(account_id, transaction_type, status)`.
2. `02_staging_views.sql`: Staging deduplication views using `QUALIFY ROW_NUMBER()`.
3. `03_aml_regulatory_marts.sql`: Anti-Money Laundering transaction structuring & circular routing marts.
4. `04_reconciliation_stored_proc.sql`: Stored procedure `sp_reconcile_daily_ledger` for mathematical balance assertions.
5. `05_scd_type1_and_type2.sql`: Stored procedure `sp_apply_scd2_customers` implementing two-phase SCD Type 2 updates.
6. `06_data_quality_framework.sql`: Automated data quality assertions and rejection quarantine logging.
7. `07_lambda_serving_views.sql`: Unified views combining the 48-hour streaming buffer with settled batch records.
8. `08_looker_bi_dashboards.sql`: Semantic analytical views powering Looker Studio executive boards.

---

## 6. Step 5: Verification, Validation & Health Checks

### 6.1 Automated CI Smoke Test
Verify cloud service health and endpoint reachability:
```bash
python scripts/ci_smoke_test.py
```

### 6.2 Multi-Vector Live End-to-End Simulation
Run the complete multi-vector simulation:
```bash
python scripts/run_live_e2e_simulation.py
```
- Ingests 3 live transactions via HTTP endpoint.
- Drops compressed batch archive `core_tx_YYYYMMDD_HHMMSS.csv.gz` and `.ctl` file into GCS landing bucket.
- Mutates PostgreSQL database records and asserts near-real-time appearance in BigQuery dataset `bank_raw_public`.

---

## 7. Operational Troubleshooting Matrix (26 Encountered Errors)

| ID | Component | Error Message / Symptom | Root Cause | Exact Resolution |
|---|---|---|---|---|
| 01 | IAM | `409 Service account sa-functions-dev already exists` | Orphaned resource in project not in TF state | `terraform import module.iam.google_service_account.function_sa ...` |
| 02 | Datastream | `CONNECTION_TIMEOUT` to Cloud SQL | Inbound firewall blocked Datastream gateway | Whitelisted 5 Datastream `us-central1` public IPs in Cloud SQL `authorized_networks` |
| 03 | Terraform | `404 Method not found for datacatalog.googleapis.com` | Provider v5.20 deprecation of Data Catalog tags | Migrated to `google_tags_tag_key` (Resource Manager Tags) |
| 04 | Terraform | `Invalid resource type: google_dataplex_entry_group` | Feature requires Provider >= 5.30 | Used standard `google_tags_tag_key` resources |
| 05 | Datastream | `VALIDATION_FAILURE: slot does not exist` on apply | Stream validates DB slot before DB bootstrap runs | Moved stream creation out of Terraform to CLI post-apply step |
| 06 | Cloud Build | `Cloud Build API has not been used in project` | Cloud Functions Gen 2 uses Cloud Build under hood | `gcloud services enable cloudbuild.googleapis.com artifactregistry.googleapis.com` |
| 07 | Eventarc | `Permission 'serviceusage.services.use' denied` | Eventarc SA missing quota consumption role | Granted `roles/serviceusage.serviceUsageConsumer` to SA identities |
| 08 | Functions | `IndentationError: unexpected indent` on startup | Entrypoint alias inside function body scope | Moved `reconcile_gcs_batch = process_landing_file` to global module level |
| 09 | Functions | `TypeError: process_landing_file() takes 1 pos arg (2 given)` | Eventarc Gen 1 vs CloudEvent signature difference | Updated signature to `def process_landing_file(event_or_data, context=None)` |
| 10 | Windows CLI | `--set-env-vars` merged variables into single string | PowerShell comma parsing issue | Used `^:^` delimiter: `--set-env-vars="^:^VAR1=val1:VAR2=val2"` |
| 11 | BigQuery | `Syntax error: Unexpected keyword INTO` | GoogleSQL does not support ANSI `SELECT INTO` | Converted to `SET (v1, v2) = (SELECT AS STRUCT col1, col2 FROM ...)` |
| 12 | BigQuery | `Array types cannot have NOT NULL element constraints` | DDL declared `ARRAY<STRING> NOT NULL` | Removed `NOT NULL` constraint from array element types |
| 13 | BigQuery | `Table not found: audit_reconciliation_log` in proc | Audit table created conditionally | Added `CREATE TABLE IF NOT EXISTS` inside stored procedure body |
| 14 | Looker Views | `Field name fraud_reasons does not exist` | Column named `reason_codes` in DDL table | Aliased `reason_codes AS fraud_reasons` and enriched via JOIN |
| 15 | Looker Views | `Column reconciled_batch_balance not found` | Schema mismatch with underlying view | Mapped `batch_reconciled_balance`, `pending_speed_delta`, `real_time_available_balance` |
| 16 | Looker Views | `Table aml_sar_candidates not found` | Deprecated table reference | Updated table name to `mart_aml_suspicious_activity` |
| 17 | PostgreSQL | Missing `psql.exe` on Windows host | Client binary absent in Windows environment | Built pure-Python bootstrap script `setup_datastream_postgres.py` using `pg8000` |
| 18 | PostgreSQL | `ERROR: must be superuser or replication role to use slots` | Default `postgres` user in Cloud SQL lacks superuser | Created dedicated `datastream_cdc_user` with explicit `REPLICATION` grant |
| 19 | Datastream CLI| `unrecognized argument: --source-name` | CLI argument syntax error | Replaced with `--source` and `--destination` |
| 20 | Windows CLI | Inline JSON corrupted by PowerShell quote stripping | Unescaped double quotes inside single quotes | Extracted JSON into static files (`datastream_pg_source.json`, `datastream_bq_dest.json`) |
| 21 | Unit Tests | `pytest` failed asserting deprecated resources | Tests checked for `google_datastream_stream` in TF | Updated test assertions to match modular decoupled architecture (41/41 passing) |
| 22 | Functions | `bank-gcs-batch-reconciler` container healthcheck failed | Missing `roles/eventarc.eventReceiver` & incorrect entrypoint | Granted event receiver role & set entrypoint to `@functions_framework.cloud_event process_landing_file` |
| 23 | Cloud SQL | Connection timeout on `run_live_e2e_simulation.py` | Cloud SQL restarted, updating ephemeral public IP | Discovered new IP (`35.226.212.181`) and updated simulation scripts |
| 24 | BigQuery | Datastream replication target dataset missing | Replicating `public` schema requires `<prefix>_public` dataset | Created `bank_raw_public` BigQuery dataset |
| 25 | Workflows | Step cannot contain both `call` and `return` | Cloud Workflows syntax forbids multiple step actions | Split into sequential `log_pipeline_complete` and `pipeline_complete` steps |
| 26 | Workflows | Symbol `googleapis.dataproc.v1.projects.regions.jobs` not found | Dataproc connector symbol path discrepancy | Replaced with standard `http.post` call to Dataproc REST API using OAuth2 |
