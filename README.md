# Enterprise Banking Lambda Architecture & Data Engineering Platform (GCP)

A mission-critical, enterprise-grade **Banking Transaction Intelligence, Fraud Detection & AML Platform** implementing a strict **Lambda Architecture** on Google Cloud Platform (GCP).

---

## 1. Lambda Architecture Overview

```text
                               ┌─────────────────────────────────────────────────────────────┐
                               │                    1. DATA SOURCES & CDC                    │
                               │  • Cloud SQL PostgreSQL (Core Banking OLTP)                 │
                               │  • Real-time Payment Channels (ATM, POS, Wire, Mobile)      │
                               │  • Core Banking Batch (Compressed .csv.gz + .ctl Control)   │
                               └──────────────┬──────────────────────────────┬───────────────┘
                                              │                              │
                    ┌─────────────────────────▼────────┐   ┌─────────────────▼────────────────┐
                    │       CDC & STREAMING INGEST     │   │      GCS LANDING & CONTROL       │
                    │  • Datastream / Pub/Sub          │   │  • gs://bank-lake-landing        │
                    │  • Cloud Function (PII Masking)  │   │  • Control File MD5/Count Check  │
                    └─────────────────┬────────────────┘   └─────────────────┬────────────────┘
                                      │                                      │
              ┌───────────────────────▼──────┐               ┌───────────────▼──────────────┐
              │      2. SPEED LAYER          │               │       3. BATCH LAYER         │
              │  • Cloud Dataflow (Beam)     │               │  • GCS Bronze (Decompressed) │
              │  • Sliding 5-min Windows     │               │  • Data Quality (DQ) Engine  │
              │  • Real-Time Fraud Alerts    │               │  • Dataproc (PySpark):       │
              │  • Vertex AI Online Endpoint │               │    - EoD Ledger Reconcile    │
              │  • BQ Streaming Buffer       │               │    - AML Graph / Smurfing    │
              │                               │               │    - Customer Risk 360       │
              │                               │               │  • SCD Type 1 (dim_accounts) │
              │                               │               │  • SCD Type 2 (dim_customers)│
              └───────────────┬──────────────┘               └──────────────┬───────────────┘
                              │                                             │
                              └──────────────────────┬──────────────────────┘
                                                     │
                                      ┌──────────────▼──────────────┐
                                      │   4. UNIFIED SERVING LAYER  │
                                      │  • BQ Lambda Serving Views  │
                                      │  • Real-time Account Balance│
                                      │  • Vertex AI GenAI (SAR)    │
                                      │  • Regulatory AML Marts     │
                                      └─────────────────────────────┘
```

---

## 2. Key Architecture Pillars & Implementations

### A. Compressed Landing Lake & Control File Validation
- Inbound files arrive compressed as `.csv.gz` paired with a companion `.ctl` control file specifying:
  `FILE_NAME`, `RECORD_COUNT`, `COMPRESSED_MD5`, `BATCH_ID`, and `TIMESTAMP`.
- The Eventarc Cloud Function ([cloud_functions/gcs_batch_reconciler/main.py](file:///c:/Users/vikas/gcp-project/cloud_functions/gcs_batch_reconciler/main.py)) verifies the MD5 checksum, decompresses in memory, and checks uncompressed row counts.
- **Quarantine**: Bad or tampered files are automatically quarantined to `gs://bank-lake-landing/quarantine/` with a rejection JSON audit report.

### B. Operational Cloud SQL & Google Cloud Datastream (Serverless CDC)
- **Cloud SQL PostgreSQL 15**: Provisioned in [terraform/modules/cloud_sql/main.tf](file:///c:/Users/vikas/gcp-project/terraform/modules/cloud_sql/main.tf) with logical decoding enabled (`cloudsql.logical_decoding = "on"`).
- **PostgreSQL Logical Replication Setup**: Configured via [scripts/setup_postgres_datastream.sql](file:///c:/Users/vikas/gcp-project/scripts/setup_postgres_datastream.sql) with replication role, publication (`datastream_publication`), and logical slot (`datastream_slot`).
- **Google Cloud Datastream Module**: Provisioned in [terraform/modules/datastream/main.tf](file:///c:/Users/vikas/gcp-project/terraform/modules/datastream/main.tf) for serverless, continuous, sub-second CDC replication from Cloud SQL to BigQuery (`bank_raw_` dataset) with automatic historical backfill.
- **CDC Streaming Processor**: [dataflow/cdc_stream_processor.py](file:///c:/Users/vikas/gcp-project/dataflow/cdc_stream_processor.py) processes row-level change events (`INSERT`, `UPDATE`, `DELETE`) from Datastream and routes them into BigQuery staging tables for SCD Type 1 & 2 merging.

### C. Slowly Changing Dimensions (SCD Type 1 & Type 2)
- Implemented in [bigquery/sql/05_scd_type1_and_type2.sql](file:///c:/Users/vikas/gcp-project/bigquery/sql/05_scd_type1_and_type2.sql):
  - **SCD Type 1 (In-Place Overwrite)**: Stored procedure `sp_apply_scd1_accounts` keeps current balance, account status, and branch assignments updated.
  - **SCD Type 2 (Historical Versioning)**: Stored procedure `sp_apply_scd2_customers` calculates MD5 attribute checksums. When KYC risk tier, PEP flag, or country changes, it closes the existing version (`valid_to = CURRENT_TIMESTAMP(), is_current = FALSE`) and inserts a new active version (`valid_from = CURRENT_TIMESTAMP(), is_current = TRUE`).

### D. Data Quality (DQ) Check Framework
- Declarative rules defined in [data_quality/dq_rules.json](file:///c:/Users/vikas/gcp-project/data_quality/dq_rules.json).
- Executed by [data_quality/dq_validator.py](file:///c:/Users/vikas/gcp-project/data_quality/dq_validator.py):
  - Primary Key completeness (null/empty check).
  - Amount positivity ($0 < \text{amount} < \$10,000,000$).
  - ISO currency standard conformance.
  - Channels & future timestamp validations.
- Failed rows are automatically segregated into `bank_raw.quarantine_transactions`, and audit pass rates are recorded in `bank_dwh.dq_audit_log`.

### E. Unified Serving Layer (Lambda Architecture)
- Implemented in [bigquery/sql/07_lambda_serving_views.sql](file:///c:/Users/vikas/gcp-project/bigquery/sql/07_lambda_serving_views.sql):
  - `v_lambda_unified_transactions`: Transparent union of historical master facts (Batch) and hot unposted streaming records (Speed), deduplicated on `transaction_id`.
  - `v_lambda_realtime_account_balance`: Computes true real-time available balances by adding pending streaming debits/credits to the batch reconciled ledger balance.

### F. Vertex AI (Predictive ML & Generative AI Compliance)
- Real-time fraud scoring client: [vertex_ai/inference/online_scoring_client.py](file:///c:/Users/vikas/gcp-project/vertex_ai/inference/online_scoring_client.py).
- Automated FinCEN Suspicious Activity Report (SAR) narrative generator: [vertex_ai/genai/sar_narrative_generator.py](file:///c:/Users/vikas/gcp-project/vertex_ai/genai/sar_narrative_generator.py).

---

## 3. Project Directory Structure

```text
gcp-project/
├── README.md
├── requirements.txt                         # Consolidated Python dependencies
├── Makefile                                 # Task runner (make test, make simulate, etc.)
├── .gitignore                               # Git exclusion rules
├── Dockerfile                               # Container build spec for dev sandbox
├── docker-compose.yaml                      # Local PostgreSQL (CDC) & Pub/Sub emulators
├── CONTRIBUTING.md                          # Contribution guidelines and quality gates
├── LICENSE                                  # Apache 2.0 Open Source License
├── config/
│   └── project_config.yaml                  # Unified configuration
├── terraform/                               # Infrastructure as Code
│   ├── main.tf
│   ├── variables.tf
│   ├── outputs.tf
│   ├── terraform.tfvars.example
│   └── modules/
│       ├── iam/                             # Service accounts & least-privilege roles
│       ├── gcs/                             # Landing, Bronze, Silver, Gold buckets
│       ├── pubsub/                          # Topics, subscriptions & DLQ
│       ├── bigquery/                        # Datasets & partitioned tables
│       ├── cloud_sql/                       # Operational PostgreSQL with CDC enabled
│       ├── dataproc/                        # High-volume autoscaling policy
│       ├── datastream/                      # Serverless CDC pipeline from Cloud SQL to BigQuery
│       ├── secret_manager/                  # Secret Manager for secure credentials
│       ├── monitoring/                      # Cloud Monitoring alerts & executive dashboards
│       └── dataplex/                        # Data Governance, Data Catalog & PCI-DSS Tagging
├── cloud_functions/                         # Serverless Microservices
│   ├── transaction_ingestor/                # HTTP Gateway + PII Masking
│   │   ├── main.py
│   │   └── requirements.txt
│   ├── gcs_batch_reconciler/                # Eventarc Control File & Decompressor
│   │   ├── main.py
│   │   └── requirements.txt
│   └── dlq_remediator/                      # Dead Letter Queue Auto-Remediator & Quarantine
│       ├── main.py
│       └── requirements.txt
├── dataflow/                                # Real-Time Streaming (Apache Beam)
│   ├── streaming_fraud_detector.py          # Pub/Sub -> Windowing -> BigQuery
│   ├── cdc_stream_processor.py              # Cloud SQL CDC -> BQ Staging
│   ├── batch_transaction_loader.py          # GCS Batch -> Parquet Loader
│   ├── setup.py
│   └── requirements.txt
├── dataproc/                                # Distributed PySpark Batch Jobs
│   ├── jobs/
│   │   ├── eod_ledger_reconciliation.py     # Balance validation & reconciliation
│   │   ├── aml_graph_analysis.py            # Multi-hop fund routing & smurfing
│   │   └── customer_risk_360.py             # Behavioral profiling & RFM
│   └── submit_dataproc_job.sh
├── data_quality/                            # Data Quality & Quarantine Framework
│   ├── dq_rules.json                        # Declarative assertion rules
│   └── dq_validator.py                      # Validation engine & quarantine router
├── bigquery/                                # Schemas, DDLs, and SQL Transformations
│   ├── schemas/                             # JSON Schemas for BQ tables
│   └── sql/
│       ├── 01_ddl_tables.sql                # Base DDL tables
│       ├── 02_staging_views.sql             # Real-time deduplication views
│       ├── 03_aml_regulatory_marts.sql      # Executive & FinCEN candidate marts
│       ├── 04_reconciliation_stored_proc.sql# Daily reconciliation audit procedure
│       ├── 05_scd_type1_and_type2.sql       # SCD 1 & 2 DDL & MERGE procedures
│       ├── 06_data_quality_framework.sql    # DQ audit log & quarantine tables
│       ├── 07_lambda_serving_views.sql      # Unified Lambda Serving Layer Views
│       └── 08_looker_bi_dashboards.sql      # Looker BI Views & Executive KPIs
├── vertex_ai/                               # Predictive ML & GenAI
│   ├── models/
│   │   ├── train_fraud_model.py             # Fraud classification training (XGBoost)
│   │   └── pipeline_definition.py           # Kubeflow Vertex Pipeline
│   ├── inference/
│   │   └── online_scoring_client.py         # Sub-second inference client
│   ├── genai/
│   │   └── sar_narrative_generator.py       # Gemini-powered SAR regulatory draft generator
│   └── requirements.txt
├── orchestration/                           # Cloud Composer (Airflow) DAGs
│   └── dags/
│       ├── daily_banking_eod_dag.py         # Lambda Batch + DQ + Dataproc + SCD DAG
│       └── fraud_model_monitoring_dag.py    # Model drift & retraining DAG
├── scripts/                                 # Simulators & Data Generators
│   ├── simulate_banking_stream.py           # Real-time ATM/POS/Wire stream simulator
│   ├── generate_batch_files.py              # Generator for .csv.gz, .ctl, and CDC streams
│   └── deploy_all.sh                        # Master deployment automation script
└── tests/                                   # Unit & Integration Tests (37 tests passing)
    ├── test_control_file_and_decompression.py
    ├── test_data_quality.py
    ├── test_cdc_stream.py
    ├── test_cloud_functions.py
    ├── test_beam_pipeline.py
    ├── test_pyspark_jobs.py
    └── test_sar_generator.py
```

---

## 4. Verification & Testing

### A. Run Full Test Suite (37 Tests)
```bash
python -m unittest discover tests
```

### B. Generate Full Multi-Modal Banking Datasets
```bash
# Generates .csv.gz archives, matching .ctl control files, General Ledger CSVs, and CDC event streams:
python scripts/generate_batch_files.py --output_dir sample_data/batch_lake --accounts 25 --transactions 500

# Test quarantine rejection by simulating a corrupted control file:
python scripts/generate_batch_files.py --output_dir sample_data/batch_lake --inject_corrupted_ctl
```

### C. Run Data Quality Framework
```bash
python data_quality/dq_validator.py
```

### D. Test Streaming Speed Layer & GenAI Compliance
```bash
# 1. Simulate real-time streaming transactions (normal + velocity + smurfing)
python scripts/simulate_banking_stream.py --rate 10 --max_events 30 --output_file sample_data/stream.jsonl

# 2. Test Vertex AI online inference
python vertex_ai/inference/online_scoring_client.py

# 3. Test Vertex AI Gemini SAR generator
python vertex_ai/genai/sar_narrative_generator.py
```

---

## 5. CI/CD Automation & Deployment Pipelines

The platform includes production-grade CI/CD automation supporting both **GitHub Actions** and native **Google Cloud Build**:

```text
               ┌────────────────────────────────────────────────────────┐
               │           CI/CD PIPELINE STAGES                        │
               ├────────────────────────────────────────────────────────┤
               │ 1. Lint & Security: Flake8, Black, Bandit (SAST)       │
               │ 2. Automated Testing: 37 Unit & Integration Tests       │
               │ 3. Dry-Run Simulation: scripts/run_end_to_end_sim.py   │
               │ 4. Terraform IaC: fmt, validate, plan & apply          │
               │ 5. Artifact Deployment: GCS PySpark & Flex Templates   │
               │ 6. Serverless: Cloud Functions Gen 2 Deployment        │
               │ 7. Orchestration Sync: Cloud Composer Airflow DAGs     │
               │ 8. Smoke Testing: scripts/ci_smoke_test.py             │
               └────────────────────────────────────────────────────────┘
```

### A. GitHub Actions Workflow
- Defined in [.github/workflows/ci_cd_pipeline.yaml](file:///c:/Users/vikas/gcp-project/.github/workflows/ci_cd_pipeline.yaml).
- Authenticates securely via **Google Workload Identity Federation (WIF)** (no long-lived service account keys).
- Automatically triggers on pull requests (`dev` plan) and merges to `main` (`prod` deployment).

### B. Google Cloud Build Pipelines
- **Main Deployment**: [cloudbuild.yaml](file:///c:/Users/vikas/gcp-project/cloudbuild.yaml) builds and deploys infrastructure, code, and Airflow DAGs.
- **Pull Request Validation**: [cloudbuild-pr.yaml](file:///c:/Users/vikas/gcp-project/cloudbuild-pr.yaml) executes unit tests, E2E dry-runs, and `terraform plan` without making cloud changes.

### C. Automated Post-Deployment Smoke Test
Run the automated verification suite directly against any environment:
```powershell
python scripts/ci_smoke_test.py --environment=prod
```
Validates BigQuery JSON schemas, Data Quality rules, Cloud Function security/idempotency, PySpark syntax, and GenAI report generator health.

---

## 6. Quick Start

### Prerequisites
- Python 3.11+
- Terraform >= 1.5.0
- Google Cloud SDK (`gcloud`)

### Local Development Setup
```bash
# 1. Clone the repository
git clone <repository-url> && cd gcp-project

# 2. Create virtual environment
python -m venv .venv
source .venv/bin/activate   # Linux/Mac
# .venv\Scripts\activate    # Windows

# 3. Install all dependencies
pip install -r requirements.txt
# Or using Make:
make install

# 4. Run the full test suite (37 tests)
make test

# 5. Run E2E pipeline simulation
make simulate

# 6. Post-deployment smoke test
make smoke
```

### Generate Sample Data
```bash
# Generate compressed batch files with control files, CDC events, and dimension tables
make generate-data

# Simulate real-time streaming transactions (velocity spikes + AML patterns)
make stream
```

### Terraform Deployment
```bash
# Copy and edit the variables file
cp terraform/terraform.tfvars.example terraform/terraform.tfvars
# Edit terraform.tfvars with your GCP project details and passwords

make tf-init
make tf-plan
make tf-apply
```

---

## 7. GCP Services Architecture

| Layer | GCP Service | Purpose |
|---|---|---|
| **Ingestion** | Cloud Functions Gen 2 | HTTP ingestor (PII masking), GCS event reconciler |
| **Streaming** | Cloud Pub/Sub | Real-time message bus (3 topics + DLQ) |
| **CDC** | Cloud Datastream | Serverless CDC (Cloud SQL → BigQuery) |
| **OLTP** | Cloud SQL PostgreSQL 15 | Core banking operational store |
| **Speed Layer** | Cloud Dataflow (Beam) | Streaming fraud detection, CDC routing |
| **Batch Layer** | Cloud Dataproc (Spark) | EoD reconciliation, AML graph, risk profiling |
| **Warehouse** | BigQuery | 3 datasets, SCD 1&2, Lambda serving views |
| **ML** | Vertex AI | XGBoost fraud model, KFP pipeline |
| **GenAI** | Vertex AI (Gemini) | Automated FinCEN SAR narrative generation |
| **Orchestration** | Cloud Composer | Airflow DAGs (daily EOD + weekly model monitoring) |
| **Secrets** | Secret Manager | Secure credential storage for Cloud SQL |
| **Observability** | Cloud Monitoring | Alert policies (DLQ, Dataflow, Cloud SQL) + Executive Dashboard |
| **BI & Analytics** | Looker Studio / BigQuery | 4 Pre-aggregated semantic models (Fraud, AML, Ledger, Balance) |
| **IaC** | Terraform | 10 modular infrastructure modules (incl. Monitoring & Secret Manager) |
| **CI/CD** | Cloud Build + GitHub Actions | Automated lint, test, deploy, smoke test |
| **Storage** | Cloud Storage (GCS) | 5-tier medallion lake (landing → gold) |
| **Data Governance** | Dataplex & Data Catalog | Centralized Lake, Zones & PCI-DSS/AML Metadata Tags |
