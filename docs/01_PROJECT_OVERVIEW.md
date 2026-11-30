# Enterprise Banking Data Platform on GCP - Project Overview

## 1. Executive Summary & Objective

This project implements an enterprise-grade, mission-critical **Banking Data Engineering Platform** on Google Cloud Platform (GCP). The system processes high-throughput core banking transactions, handles near-real-time Change Data Capture (CDC) from operational transaction databases, runs end-of-day reconciliation and anti-money laundering (AML) batch jobs, and maintains an ACID-compliant Medallion Architecture (Bronze, Silver, Gold) in BigQuery with real-time Looker BI semantic models.

### Key Goals & Non-Functional Requirements (NFRs)
- **Zero Data Loss**: End-to-end transactional integrity with Dead Letter Queues (DLQ) and idempotent deduplication.
- **Sub-Second Streaming & CDC**: Real-time ingest via HTTP/Pub/Sub (< 200ms latency) and logical WAL replication via Google Datastream (< 5s lag).
- **Audit & Regulatory Compliance**: Immutable raw event logs, PCI-DSS/PII data protection, automated reconciliation control loops, and Sarbanes-Oxley (SOX) audit logging.
- **Infrastructure as Code (IaC)**: Fully codified infrastructure using modular Terraform with environment isolation (`dev`, `prod`).

---

## 2. High-Level Architecture (Lambda / Medallion)

The platform follows a hybrid **Lambda + Medallion Architecture**:

```mermaid
flowchart TD
    %% Styling
    classDef client fill:#E8EAF6,stroke:#3F51B5,stroke-width:2px,color:#1A237E;
    classDef ingest fill:#E1F5FE,stroke:#0288D1,stroke-width:2px,color:#01579B;
    classDef buffer fill:#FFF3E0,stroke:#F57C00,stroke-width:2px,color:#E65100;
    classDef storage fill:#E8F5E9,stroke:#388E3C,stroke-width:2px,color:#1B5E20;
    classDef compute fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
    classDef warehouse fill:#EDE7F6,stroke:#512DA8,stroke-width:2px,color:#311B92;
    classDef security fill:#FFEBEE,stroke:#D32F2F,stroke-width:2px,color:#B71C1C;
    classDef bi fill:#FFFDE7,stroke:#FBC02D,stroke-width:2px,color:#F57F17;

    subgraph Sources["1. Transaction & Data Sources"]
        CoreAPI["Core Banking API (HTTPS / ISO 8583)"]:::client
        BatchDrops["EOD Batch Files (.csv.gz + .ctl)"]:::client
        CloudSQL["Cloud SQL (PostgreSQL 15 OLTP)\nwal_level = logical"]:::client
    end

    subgraph Ingestion["2. Ingestion & Serverless Layer"]
        CF_Ingest["Cloud Function: Ingestor (Gen 2)\nHMAC Validation & Deduplication"]:::ingest
        LandingGCS["GCS Landing Bucket"]:::storage
        CF_Batch["Cloud Function: Batch Reconciler\nEventarc Trigger (MD5 & Row Count)"]:::ingest
        DS["Google Datastream CDC\npgoutput WAL Logical Decoding"]:::ingest
    end

    subgraph Messaging["3. Messaging & Dead-Letter Buffer"]
        PS_Tx["Pub/Sub: bank-transactions-stream\n7-Day Retention"]:::buffer
        PS_DLQ["Pub/Sub: bank-transactions-dlq\nPoison Message Buffer"]:::buffer
        CF_DLQ["Cloud Function: DLQ Remediator\nAuto-Quarantine & Alerting"]:::ingest
    end

    subgraph StorageLake["4. Data Lake Storage (GCS)"]
        LakeBronze["gs://lake-bronze (Immutable Raw)"]:::storage
        LakeSilver["gs://lake-silver (Cleaned/Parquet)"]:::storage
        LakeArtifacts["gs://lake-artifacts (PySpark/Jars)"]:::storage
    end

    subgraph Processing["5. Processing & Compute Layer"]
        Dataflow["Cloud Dataflow (Apache Beam)\nSliding-Window Anomaly Detection"]:::compute
        Dataproc["Cloud Dataproc (PySpark 3.3)\n- EOD Balance Balancing\n- AML GraphFrames Circular Routing\n- Customer Risk 360 Feature Engine"]:::compute
    end

    subgraph Warehouse["6. BigQuery Medallion Lakehouse"]
        subgraph RawTier["Bronze Dataset"]
            BQ_Raw["bank_raw_dev.stg_transactions_stream\n(Raw Event Streams)"]:::warehouse
            BQ_CDC["bank_raw_public.accounts & customers\n(Datastream CDC Target)"]:::warehouse
        end
        subgraph DwhTier["Silver Dataset (bank_dwh_dev)"]
            BQ_DWH["fact_transactions & dim_customers\n(Partitioned & Clustered)"]:::warehouse
            BQ_Proc["sp_reconcile_daily_ledger()\naudit_reconciliation_log"]:::warehouse
        end
        subgraph MartsTier["Gold Dataset (bank_marts_dev)"]
            BQ_Marts["mart_aml_suspicious_activity\nmart_liquidity_daily_snapshot\nv_lambda_realtime_account_balance"]:::warehouse
        end
    end

    subgraph Serving["7. BI, Analytics & Audit"]
        Looker["Looker Studio BI Semantic Views"]:::bi
        AuditLog["Regulatory Compliance & SOX Audits"]:::bi
    end

    CoreAPI --> CF_Ingest
    CF_Ingest --> PS_Tx
    CF_Ingest -. Invalid Payload .-> PS_DLQ
    PS_DLQ --> CF_DLQ
    CF_DLQ --> LakeBronze
    PS_Tx --> Dataflow
    Dataflow --> BQ_Raw

    BatchDrops --> LandingGCS
    LandingGCS --> CF_Batch
    CF_Batch --> LakeBronze

    CloudSQL -->|WAL Logical Decode| DS
    DS -->|Continuous Stream| BQ_CDC

    LakeBronze --> Dataproc
    Dataproc --> LakeSilver
    Dataproc --> BQ_DWH

    BQ_Raw --> BQ_DWH
    BQ_CDC --> BQ_DWH
    BQ_DWH --> BQ_Proc
    BQ_DWH --> BQ_Marts
    BQ_Marts --> Looker
    BQ_Proc --> AuditLog
```

---

## 3. Technology Stack

| Layer | Component | Technology / Managed Service | Version / Specifications |
|---|---|---|---|
| **IaC** | Orchestration & State | Terraform / HashiCorp Google Provider | Provider `~> 5.20.0` (11 modules including Workflows & Scheduler) |
| **Orchestration** | Serverless Batch Workflow | Google Cloud Workflows & Cloud Scheduler | Nightly automated DAG orchestration (`daily_banking_pipeline.yaml`) |
| **OLTP Database** | Core Account Database | Cloud SQL for PostgreSQL | PostgreSQL 15, HA, Logical Replication (`wal_level=logical`) |
| **CDC Engine** | Streaming Replication | Google Datastream | Private / Authorized IP connection, `pgoutput` plugin |
| **Streaming Ingestion** | Serverless Microservices | Cloud Functions (Gen 2) | Python 3.11, Google Cloud Run runtime |
| **Message Broker** | Distributed Event Log | Google Cloud Pub/Sub | At-least-once delivery, Message Retention (7d), Seek replay, DLQ |
| **Stream Processing** | Real-time Fraud Scoring | Apache Beam / Google Cloud Dataflow | Stateful deduplication (`ValueStateSpec` + `TimerSpec`), allowed lateness |
| **Object Storage & Lake**| Open Table Formats & Storage | Google Cloud Storage (GCS) | Apache Iceberg & Delta Lake Parquet tables, zero-copy metadata swaps |
| **Batch Processing** | High-Watermark Delta & AML | Cloud Dataproc / PySpark | Spark 3.3, dynamic partition overwrite, GraphFrames circular routing |
| **Data Warehouse & Lakehouse** | Medallion Lakehouse | Google BigQuery & BigLake | Partitioned/clustered tables, external Iceberg tables, Stored Procedures |
| **Data Governance & Catalog** | Governance & Auto-Discovery | Google Cloud Dataplex | Lakes, Curated/Raw Zones, Auto-Discovery Scheduler, Policy Tags |
| **AI / Machine Learning** | Online Fraud Scoring | Google Vertex AI Endpoints | Low-latency (<50ms) XGBoost Classifier |
| **Autonomous Agentic AI** | AML Autonomous Investigation | Google Vertex AI & Gemini 1.5 Pro | ReAct agent with deterministic tool use (Ledger, KYC, OFAC, Graph) |
| **Generative AI** | Automated SAR Narratives | Google Vertex AI Gemini 1.5 Pro | FinCEN Form 111 Regulatory Compliance Report Generator |
| **Governance & Security** | Access & Metadata | Secret Manager, Dataplex / Tags, IAM | Principle of Least Privilege, Service Account per function |
| **Observability** | Alerting & Telemetry | Google Cloud Monitoring & Cloud Logging | Custom metric filters, Uptime & DLQ backlog alerts |

---

## 4. Ingestion Vectors & Scheduling Mechanics

### Vector 1: Real-time Ingestion (Speed Layer)
- Inbound financial transaction payloads arrive via HTTPS at the `bank-transaction-ingestor` Cloud Function.
- Validates schema, verifies HMAC authorization headers, applies deduplication, and publishes to `bank-transactions-stream-dev`.
- Poison messages route to `bank-transactions-dlq-dev` for triage by `bank-dlq-remediator`.
- Stream consumers (Dataflow / BigQuery subscription) stream validated records directly into `bank_raw_dev.stg_transactions_stream`.

### Vector 2: Batch Ledger Ingestion & Scheduling (Batch Layer)
The batch processing workflow consists of two stages:
1. **Event-Driven Arrival (Triggered upon File Drop)**:
   - Core banking drops `.csv.gz` and `.ctl` control files into `gs://<project_id>-landing-dev`.
   - GCS Eventarc trigger invokes `bank-gcs-batch-reconciler`.
   - The function verifies MD5 checksums and record counts, then decompresses and partitions verified files into Bronze (`gs://<project_id>-lake-bronze-dev`).
2. **Scheduled / On-Demand Analytics (Dataproc & Stored Procedures)**:
   - PySpark batch jobs ([`dataproc/jobs/`](file:///c:/Users/vikas/gcp-project/dataproc/jobs)) run on Cloud Dataproc clusters configured with autoscaling Spot VMs (`dataproc-high-volume-asp-dev`).
   - Automated ledger balancing is executed via BigQuery stored procedure `sp_reconcile_daily_ledger(CURRENT_DATE())`.
   - Can be triggered on-demand via CI/CD, through Cloud Scheduler cron HTTP triggers, or via Cloud Composer / Apache Airflow DAGs.

### Vector 3: Operational CDC (Datastream)
- Customer profiles and account state live in Cloud SQL PostgreSQL 15.
- PostgreSQL logical replication captures change-data events from WAL using the `pgoutput` plugin and replication slot `datastream_cdc_slot`.
- Datastream replicates insert/update/delete events into BigQuery dataset `bank_raw_public` in near real-time (< 5 seconds latency).

---

## 5. Complete Documentation Suite

All detailed platform documentation is organized in separate files within [`docs/`](file:///c:/Users/vikas/gcp-project/docs):

| Document | File Path | Description |
|---|---|---|
| **01. Project Overview** | [`docs/01_PROJECT_OVERVIEW.md`](file:///c:/Users/vikas/gcp-project/docs/01_PROJECT_OVERVIEW.md) | High-level architecture, technology stack, data flows, and repository layout. |
| **02. Deployment Guide** | [`docs/02_DEPLOYMENT_GUIDE.md`](file:///c:/Users/vikas/gcp-project/docs/02_DEPLOYMENT_GUIDE.md) | Step-by-step instructions for Terraform, Cloud Functions, BigQuery, Datastream, and Cloud Workflows. |
| **03. Troubleshooting & Fixes** | [`docs/03_TROUBLESHOOTING_AND_FIXES.md`](file:///c:/Users/vikas/gcp-project/docs/03_TROUBLESHOOTING_AND_FIXES.md) | Catalog of all 21 technical issues encountered, root causes, and fixes. |
| **04. Interview Questions & Architecture Master Guide** | [`docs/04_DATA_ENGINEER_INTERVIEW_QUESTIONS.md`](file:///c:/Users/vikas/gcp-project/docs/04_DATA_ENGINEER_INTERVIEW_QUESTIONS.md) | Exhaustive 23-domain guide with two-tier explanations (Plain-English everyday analogies for beginners + Deep Technical Answers) covering BigQuery Capacitor, Iceberg/BigLake vs BQ, Dataplex cataloging, 5-day streaming recovery, CDC WAL failovers, Beam stateful deduplication, Spark delta loading, FinOps TCO, DR, and Autonomous Agentic AI. |
| **05. Resource Cleanup Guide** | [`docs/05_RESOURCE_CLEANUP.md`](file:///c:/Users/vikas/gcp-project/docs/05_RESOURCE_CLEANUP.md) | Manual step-by-step tear-down instructions to eliminate cloud billing. |
| **06. Production Runbook** | [`docs/06_PRODUCTION_RUNBOOK.md`](file:///c:/Users/vikas/gcp-project/docs/06_PRODUCTION_RUNBOOK.md) | Daily SOPs, P0/P1 incident management procedures, and monitoring thresholds. |
| **07. Advanced Testing Guide** | [`docs/07_ADVANCED_TESTING_GUIDE.md`](file:///c:/Users/vikas/gcp-project/docs/07_ADVANCED_TESTING_GUIDE.md) | Methodologies for incremental loads, late-arriving records, high-volume stress testing, and DLQ chaos injection. |
| **08. Application Flow & Scheduling** | [`docs/08_APPLICATION_FLOW_AND_SCHEDULING.md`](file:///c:/Users/vikas/gcp-project/docs/08_APPLICATION_FLOW_AND_SCHEDULING.md) | Second-by-second transaction walkthrough with concrete \$150 grocery purchase example, incremental loads, and Vertex AI. |
| **09. Master Technical Blueprint** | [`docs/09_MASTER_TECHNICAL_BLUEPRINT.md`](file:///c:/Users/vikas/gcp-project/docs/09_MASTER_TECHNICAL_BLUEPRINT.md) | Micro-level schemas, data contracts, Cloud Monitoring alert thresholds, Pub/Sub configurations, and Secret Manager security. |
| **10. Data Model & Architecture** | [`docs/10_DATA_MODEL_AND_SCHEMA_ARCHITECTURE.md`](file:///c:/Users/vikas/gcp-project/docs/10_DATA_MODEL_AND_SCHEMA_ARCHITECTURE.md) | Enterprise ERD, Dimensional Constellation Star Schema, table grains, partitioning/clustering strategies, and SCD Type 2 specs. |
| **11. Business Logic & Data Quality** | [`docs/11_BUSINESS_LOGIC_AND_DATA_QUALITY.md`](file:///c:/Users/vikas/gcp-project/docs/11_BUSINESS_LOGIC_AND_DATA_QUALITY.md) | 10 core banking rules, OFAC sanctions filtering, FinCEN smurfing structuring, BigQuery circuit breakers, and quarantine schemas. |
| **12. Line-by-Line Code Explanation Guide** | [`docs/12_LINE_BY_LINE_CODE_EXPLANATION_GUIDE.md`](file:///c:/Users/vikas/gcp-project/docs/12_LINE_BY_LINE_CODE_EXPLANATION_GUIDE.md) | Exhaustive 15-module line-by-line pedagogical breakdown of every production script, function, and parameter for complete beginners with real-world analogies. |
| **13. Agentic AI & GenAI AML Investigator** | [`docs/13_AGENTIC_AI_AML_INVESTIGATOR.md`](file:///c:/Users/vikas/gcp-project/docs/13_AGENTIC_AI_AML_INVESTIGATOR.md) | Autonomous ReAct reasoning loop, deterministic tool boundaries (BigQuery, PostgreSQL, OFAC), circuit-breaker account holds, and FinCEN Form 111 SAR drafting via Gemini 1.5 Pro. |
| **Automated Teardown Script** | [`scripts/destroy_all_resources.py`](file:///c:/Users/vikas/gcp-project/scripts/destroy_all_resources.py) | Python automation script to safely delete all resources and stop GCP billing. |

---

## 6. Repository Layout

```
c:\Users\vikas\gcp-project\
├── terraform/                       # Terraform Infrastructure as Code
│   ├── main.tf                      # Root orchestration file
│   ├── variables.tf                 # Input definitions
│   ├── outputs.tf                   # Deployment outputs
│   ├── terraform.tfvars             # Environment variables (dev)
│   └── modules/                     # Modular IaC (11 modules including workflows)
├── orchestration/                   # Serverless Orchestration
│   └── workflows/                   # Cloud Workflows YAML definitions
│       └── daily_banking_pipeline.yaml # EOD DAG orchestrating Dataproc & BQ
├── cloud_functions/                 # Serverless Microservices (Gen 2)
│   ├── transaction_ingestor/        # HTTP streaming ingestion
│   ├── dlq_remediator/              # Dead-letter-queue triage & alerting
│   └── gcs_batch_reconciler/        # Eventarc batch control file verifier
├── dataproc/jobs/                   # PySpark Analytics & ETL Jobs
│   ├── eod_ledger_reconciliation.py # End-of-day balance balancing
│   ├── incremental_delta_loader.py  # High-watermark incremental delta batch loader
│   ├── aml_graph_analysis.py        # GraphFrames circular fund routing detection
│   └── customer_risk_360.py         # Multi-feature customer risk scoring
├── dataflow/                        # Streaming Processing
│   └── streaming_fraud_detector.py  # Apache Beam sliding-window anomaly pipeline
│                                    # (Stateful deduplication & allowed lateness)
├── bigquery/sql/                    # BigQuery Database Deployment Scripts (01-09)
│   └── 09_iceberg_biglake_tables.sql# Apache Iceberg & BigLake external table definitions
├── vertex_ai/                       # AI & Machine Learning Services
│   ├── agentic_ai/                  # Autonomous Agentic AI AML Investigator (ReAct)
│   ├── inference/                   # Online low-latency scoring client (<35ms)
│   ├── genai/                       # Automated FinCEN SAR Form 111 drafting (Gemini 1.5 Pro)
│   └── models/                      # XGBoost classifier training pipeline
├── scripts/                         # Automation, Testing & Deployment Utilities
│   ├── replay_pubsub_messages.py    # Pub/Sub Seek replay for outage recovery
│   ├── setup_datastream_postgres.py # Pure-Python PostgreSQL CDC bootstrap
│   ├── datastream_activate.sh       # Datastream CLI stream initializer
│   ├── deploy_bigquery_sql.py       # SQL migration execution script
│   ├── run_live_e2e_simulation.py   # Multi-vector E2E testing script
│   ├── ci_smoke_test.py             # Infrastructure & service health checker
│   ├── destroy_all_resources.py     # Automated one-click cleanup script
│   ├── test_incremental_cdc.py      # Test script for incremental load & CDC mutations
│   ├── test_late_arriving_stream.py # Test script for late-arriving records (36h backdated)
│   ├── generate_high_volume_batch.py# Synthetic high-volume batch data generator (.csv.gz + .ctl)
│   ├── stress_test_streaming_load.py# High-throughput asynchronous streaming load generator
│   └── test_chaos_dlq.py            # Poison payload & Dead Letter Queue chaos tester
├── tests/                           # Unit and integration test suite (41 passing)
└── docs/                            # Complete documentation suite (01-12)
```
