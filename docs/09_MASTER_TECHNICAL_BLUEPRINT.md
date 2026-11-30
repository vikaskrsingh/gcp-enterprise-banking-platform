# Enterprise Banking Data Platform on GCP - Technical Blueprint & Master System Architecture

This master specification documents every micro-level component, data contract, security perimeter, telemetry pipeline, and infrastructure policy implemented across the platform.

---

## 1. End-to-End Enterprise Topology & Service Map

```mermaid
flowchart TD
    %% Styling Classes
    classDef edge fill:#E8EAF6,stroke:#3F51B5,stroke-width:2px,color:#1A237E;
    classDef serverless fill:#E1F5FE,stroke:#0288D1,stroke-width:2px,color:#01579B;
    classDef broker fill:#FFF3E0,stroke:#F57C00,stroke-width:2px,color:#E65100;
    classDef storage fill:#E8F5E9,stroke:#388E3C,stroke-width:2px,color:#1B5E20;
    classDef compute fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
    classDef lakehouse fill:#EDE7F6,stroke:#512DA8,stroke-width:2px,color:#311B92;
    classDef ai fill:#FCE4EC,stroke:#C2185B,stroke-width:2px,color:#880E4F;
    classDef ops fill:#ECEFF1,stroke:#455A64,stroke-width:2px,color:#263238;

    subgraph Boundaries["1. EXTERNAL INGESTION BOUNDARIES"]
        ATM["POS / Core Switch (HTTPS REST)"]:::edge
        Mainframe["Mainframe EOD Drops (.csv.gz + .ctl)"]:::edge
        PostgresOLTP["Cloud SQL (PostgreSQL 15 OLTP)\nwal_level = logical"]:::edge
    end

    subgraph ServerlessIngest["2. SERVERLESS MICROSERVICES & CDC"]
        CF_Ingest["Cloud Function: bank-transaction-ingestor\n(Gen 2 - Cloud Run Runtime)\n- Concurrency: 80\n- Min: 1, Max: 20 instances"]:::serverless
        CF_Batch["Cloud Function: bank-gcs-batch-reconciler\n(Eventarc Finalized Trigger)\n- MD5 & Row Count Validator"]:::serverless
        Datastream["Google Datastream CDC\n- Plugin: pgoutput\n- Slot: datastream_cdc_slot"]:::serverless
    end

    subgraph MessagingBackbone["3. DISTRIBUTED PUBSUB BROKER & DLQ"]
        PS_Main["Topic: bank-transactions-raw-dev\n- Retention: 7 days\n- Ack Deadline: 60s"]:::broker
        PS_DLQ["Topic: bank-transactions-dlq-dev\n- Dead Letter Queue (5 retries)"]:::broker
        PS_Alerts["Topic: bank-fraud-alerts-dev\n- Real-Time Fraud & Anomaly Alerts"]:::broker
        CF_DLQ["Cloud Function: bank-dlq-remediator\n- Auto-Quarantine to GCS"]:::serverless
    end

    subgraph DataLakeTier["4. GCS DATA LAKE OBJECT STORAGE"]
        GCS_Landing["gs://landing-dev (Transient Uploads)"]:::storage
        GCS_Bronze["gs://lake-bronze-dev (Raw Immutable Archives & Quarantine)"]:::storage
        GCS_Silver["gs://lake-silver-dev (Cleaned Parquet / Delta)"]:::storage
        GCS_Artifacts["gs://lake-artifacts-dev (PySpark Jars & Python Scripts)"]:::storage
    end

    subgraph StreamCompute["5. REAL-TIME STREAMING & ML INFERENCE"]
        Dataflow["Cloud Dataflow (Apache Beam 2.50+)\n- 5-Min Sliding Window (1-min slide)\n- Dynamic Key Salting\n- Stateful Deduplication"]:::compute
        VertexEndpoint["Vertex AI Online Prediction Endpoint\n- XGBoost Classifier (<35ms latency)\n- 8 Behavioral Features"]:::ai
    end

    subgraph BatchComputeTier["6. DATAPROC HIGH-VOLUME BATCH COMPUTE"]
        DataprocCluster["Dataproc Autoscaling Cluster (Spark 3.3)\n- Policy: dataproc-high-volume-asp-dev\n- Primary: 2-10 Workers\n- Secondary: Up to 30 Spot / Preemptible VMs\n- Jobs: EOD Ledger Reconciliation, AML GraphFrames, Customer Risk 360"]:::compute
    end

    subgraph BigQueryLakehouse["7. BIGQUERY ACID MEDALLION LAKEHOUSE"]
        subgraph BronzeDatasets["BRONZE TIER (Raw Append-Only)"]
            BQ_RawStg["bank_raw_dev.stg_transactions_stream\n(Storage Write API Stream Buffer)"]:::lakehouse
            BQ_CDCTables["bank_raw_public.accounts\nbank_raw_public.customers\n(Near-Realtime CDC Tables)"]:::lakehouse
        end
        subgraph SilverDatasets["SILVER TIER (Curated DWH)"]
            BQ_FactTx["bank_dwh_dev.fact_transactions\n- Partition: DAY(transaction_timestamp)\n- Clustered: (account_id, type, status)"]:::lakehouse
            BQ_DimCust["bank_dwh_dev.dim_customers_scd2\n- Two-Phase Checksum SCD Type 2"]:::lakehouse
            BQ_ReconProc["sp_reconcile_daily_ledger()\n- Conservation of Money Invariant Assertion"]:::lakehouse
            BQ_AuditLog["bank_dwh_dev.audit_reconciliation_log"]:::lakehouse
        end
        subgraph GoldDatasets["GOLD TIER (Analytical Marts)"]
            BQ_MartAML["bank_marts_dev.mart_aml_suspicious_activity\n(Circular Transfers & Smurfing Patterns)"]:::lakehouse
            BQ_MartLiq["bank_marts_dev.mart_liquidity_daily_snapshot\n(Branch Liquidity & Currency Reserves)"]:::lakehouse
            BQ_LambdaView["bank_marts_dev.v_lambda_unified_transactions\n(Batch-Reconciled + Speed Buffer)"]:::lakehouse
        end
    end

    subgraph GenAICompliance["8. GENERATIVE AI REGULATORY AUTOMATION"]
        GeminiSAR["Vertex AI Gemini 1.5 Pro\n- Prompt: SAR_PROMPT_TEMPLATE\n- Generates FinCEN Form 111 SAR Narratives"]:::ai
        BQ_SAR["bank_marts_dev.mart_aml_sar_narratives"]:::lakehouse
    end

    subgraph ObservabilitySecurity["9. SECURITY, SECRETS & TELEMETRY"]
        SecretMgr["Secret Manager (Rotated Passwords)"]:::ops
        DataplexTags["Dataplex Policy Tags (PCI-DSS & PII)"]:::ops
        CloudMon["Cloud Monitoring & Alert Policies\n- DLQ Message Spike (>0)\n- Dataflow Lag (>300s)\n- Ingest Error Rate (>1%)"]:::ops
        OpsTeam["SRE & Financial Crimes Compliance Team"]:::ops
    end

    %% Data Flow Connections
    ATM -->|HTTPS REST| CF_Ingest
    CF_Ingest -->|Publish Clean| PS_Main
    CF_Ingest -.->|Poison / Malformed| PS_DLQ
    PS_DLQ --> CF_DLQ
    CF_DLQ --> GCS_Bronze
    PS_Main --> Dataflow
    Dataflow <-->|Real-time Scoring| VertexEndpoint
    Dataflow -->|Alert if > 0.85| PS_Alerts
    Dataflow -->|Stream Append| BQ_RawStg

    PostgresOLTP -->|WAL Logical Decode| Datastream
    Datastream -->|Replicate < 5s| BQ_CDCTables

    Mainframe -->|Upload .csv.gz + .ctl| GCS_Landing
    GCS_Landing -->|Eventarc Finalize| CF_Batch
    CF_Batch -->|Verified & Decompressed| GCS_Bronze
    GCS_Bronze --> DataprocCluster
    DataprocCluster --> GCS_Silver
    DataprocCluster --> BQ_FactTx

    BQ_RawStg -->|Micro-Batch Merge| BQ_FactTx
    BQ_CDCTables -->|Incremental Checkpoint| BQ_DimCust

    BQ_FactTx --> BQ_ReconProc
    BQ_ReconProc --> BQ_AuditLog
    BQ_FactTx --> BQ_MartAML
    BQ_FactTx --> BQ_MartLiq
    BQ_FactTx -.-> BQ_LambdaView
    BQ_RawStg -.-> BQ_LambdaView

    BQ_MartAML --> GeminiSAR
    GeminiSAR --> BQ_SAR

    PS_DLQ -.-> CloudMon
    Dataflow -.-> CloudMon
    CloudMon --> OpsTeam
    SecretMgr -.-> PostgresOLTP
    SecretMgr -.-> CF_Ingest
    DataplexTags -.-> BQ_FactTx
    DataplexTags -.-> BQ_DimCust
```

---

## 2. Micro-Level Data Contracts & Schemas

### 2.1 Streaming Ingestion Schema (`bank_raw_dev.stg_transactions_stream`)
| Field Name | Physical Type | Mode | Constraints / Notes |
|---|---|---|---|
| `transaction_id` | `STRING` | REQUIRED | Natural Key (UUIDv4 or Edge Switch ID) |
| `account_id` | `STRING` | REQUIRED | Foreign Key referencing `dim_accounts` |
| `customer_id` | `STRING` | REQUIRED | Foreign Key referencing `dim_customers` |
| `amount` | `BIGNUMERIC(18, 4)` | REQUIRED | Transaction monetary value (> 0.0000) |
| `currency` | `STRING` | REQUIRED | ISO 4217 Currency Code (e.g., `USD`, `EUR`) |
| `transaction_type` | `STRING` | REQUIRED | `PURCHASE`, `TRANSFER`, `ATM_WITHDRAWAL`, `DEPOSIT` |
| `status` | `STRING` | REQUIRED | `PENDING`, `AUTHORIZED`, `FAILED`, `SETTLED` |
| `channel` | `STRING` | NULLABLE | `POS`, `ONLINE`, `ATM`, `BRANCH`, `WIRE` |
| `merchant_id` | `STRING` | NULLABLE | Merchant identifier for point-of-sale transactions |
| `merchant_category_code` | `STRING` | NULLABLE | ISO 18245 MCC (e.g., `5411` Grocery, `6011` ATM) |
| `location_city` | `STRING` | NULLABLE | City of origin |
| `location_country` | `STRING` | NULLABLE | ISO 3166-1 alpha-2 country code |
| `is_international` | `BOOLEAN` | REQUIRED | Derived flag (`location_country != 'US'`) |
| `transaction_timestamp` | `TIMESTAMP` | REQUIRED | UTC event timestamp from physical terminal |
| `ingested_at` | `TIMESTAMP` | REQUIRED | GCP system ingestion timestamp |

---

### 2.2 Operational CDC Schema (`bank_raw_public.accounts`)
Replicated by Google Datastream from PostgreSQL `public.accounts`:
| Field Name | Physical Type | Mode | Description |
|---|---|---|---|
| `account_id` | `STRING` | REQUIRED | Core OLTP primary account number |
| `customer_id` | `STRING` | REQUIRED | Owning customer identifier |
| `account_type` | `STRING` | REQUIRED | `CHECKING`, `SAVINGS`, `MONEY_MARKET`, `CREDIT` |
| `balance` | `NUMERIC(18, 4)` | REQUIRED | Real-time ledger balance in Cloud SQL |
| `currency` | `STRING` | REQUIRED | Base account currency |
| `status` | `STRING` | REQUIRED | `ACTIVE`, `FROZEN`, `DORMANT`, `CLOSED` |
| `created_at` | `TIMESTAMP` | REQUIRED | Database row creation timestamp |
| `updated_at` | `TIMESTAMP` | REQUIRED | Last OLTP transaction update timestamp |
| `_metadata_change_type` | `STRING` | REQUIRED | Datastream event: `INSERT`, `UPDATE`, `DELETE` |
| `_metadata_timestamp` | `TIMESTAMP` | REQUIRED | WAL decoding timestamp |
| `_metadata_read_timestamp` | `TIMESTAMP` | REQUIRED | Datastream consumption timestamp |

---

### 2.3 Curated Silver Fact Schema (`bank_dwh_dev.fact_transactions`)
- **Partitioning**: `PARTITION BY DATE(transaction_timestamp)` (Limits scanned bytes to specific dates).
- **Clustering**: `CLUSTER BY account_id, transaction_type, status` (Prunes physical 1GB Capacitor storage blocks).
- **Security Policy Tags**: `PCI_Restricted` applied to customer card PANs; `PII_Sensitive` applied to customer identifiers.

---

## 3. Operational Telemetry, Metrics & Alert Thresholds

Configured in [`terraform/modules/monitoring/main.tf`](file:///c:/Users/vikas/gcp-project/terraform/modules/monitoring/main.tf):

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                       CLOUD MONITORING ALERT RULES                          │
├───────────────────────────────────┬──────────────┬──────────────┬───────────┤
│ Alert Rule Name                   │ Metric Type  │ Threshold    │ Severity  │
├───────────────────────────────────┼──────────────┼──────────────┼───────────┤
│ DLQ Backlog Detected              │ num_undeliv  │ > 0 messages │ CRITICAL  │
│ Cloud Functions Error Rate        │ execution_cnt│ > 1% (5m)    │ CRITICAL  │
│ Dataflow System Processing Lag    │ system_lag   │ > 300s (5m)  │ WARNING   │
│ Cloud SQL Disk Utilization        │ disk/util    │ > 80% cap    │ WARNING   │
│ Stored Proc Ledger Discrepancy    │ custom/recon │ > $0.0000    │ CRITICAL  │
└───────────────────────────────────┴──────────────┴──────────────┴───────────┘
```

1. **Pub/Sub DLQ Backlog (`num_undelivered_messages > 0`)**:
   - Triggers immediately if even a single poison message enters `bank-transactions-dlq-dev-sub`.
   - Dispatches email alerts to SRE and posts an incident payload to Ops incident channels.
2. **Cloud Functions 5xx Error Rate (`> 1% over 5 minutes`)**:
   - Monitors `run.googleapis.com/request_count` filtered by response code classes `5xx`.
   - Protects against gateway API crashes or third-party outages.
3. **Dataflow Watermark Lag (`> 300 seconds`)**:
   - Tracks `dataflow.googleapis.com/job/system_lag`.
   - Alerts engineers if streaming workers fall behind real-time by more than 5 minutes due to hot-keying or downstream BigQuery write throttling.
4. **Cloud SQL Disk Utilization (`> 80%`)**:
   - Prevents database crash loops caused by unconsumed PostgreSQL logical replication slots.

---

## 4. Security & Cryptographic Perimeter (Secret Manager & KMS)

### 4.1 Secret Containers in Google Secret Manager
Defined in [`terraform/modules/secret_manager/main.tf`](file:///c:/Users/vikas/gcp-project/terraform/modules/secret_manager/main.tf):
1. `bank-oltp-app-password-dev`: Core banking application credentials for Cloud SQL. Read access strictly granted to `sa-functions-dev`.
2. `bank-oltp-datastream-password-dev`: Specialized CDC credentials for `datastream_cdc_user`. Read access restricted to the Google Datastream service agent.

### 4.2 Network Isolation & Boundary Protections
- **Cloud SQL**: Inbound traffic blocked except for explicit CIDR ranges:
  - 5 static regional Datastream NAT gateway IPs in `us-central1`.
  - Application microservices connect using Cloud SQL Auth Proxy over encrypted TLS sockets.
- **Uniform Bucket-Level Access (UBLA)**: Enabled across all 4 GCS buckets (`landing`, `lake-bronze`, `lake-silver`, `lake-artifacts`), preventing legacy object-level ACL vulnerabilities.
- **Service Identity Separation**: Default Compute Engine service accounts are disabled; dedicated identities run each decoupled tier with zero shared IAM roles.
