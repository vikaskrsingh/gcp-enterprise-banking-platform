# Enterprise Banking Platform - Detailed Application Flow & Operational Scheduling Blueprint

This document provides a **second-by-second, event-by-event walkthrough** of the banking application flow and a **24-hour production scheduling calendar** with concrete real-world data examples.

---

## 1. Concrete Business Scenario & Personas

To understand the mechanics, let's track two customers and a merchant across a business day:

- **Customer 1 (Alice)**: Retail customer holding Account `ACC-1001` (Starting balance: **\$1,000.00**).
- **Customer 2 (Bob)**: Retail customer holding Account `ACC-2002` (Starting balance: **\$250.00**).
- **Merchant (SuperMart)**: Corporate merchant holding Account `ACC-9000` (Starting balance: **\$50,000.00**).

---

## 2. End-to-End Application Flow (The 3 Synchronized Streams)

The platform runs 3 distinct data loops simultaneously:
1. **The Speed Loop (Real-Time Ingestion)**: Processes card swipes, transfers, and fraud scoring in < 1 second.
2. **The CDC Loop (Operational Database Synchronization)**: Silently streams core account updates into BigQuery in < 5 seconds.
3. **The Incremental Delta Loop (Micro-Batch & CDC Consolidation)**: Incrementally processes new and mutated records into Silver dimensions (SCD 1 & 2) and Silver fact tables without full table re-scans.
4. **The Machine Learning & GenAI Loop (Vertex AI Intelligence)**: Powers sub-50ms real-time XGBoost fraud scoring via Vertex AI Endpoints and automated FinCEN Suspicious Activity Report (SAR) narrative generation using Gemini 1.5 Pro.
5. **The Batch Loop (End-of-Day Ledger Settlement)**: Ingests immutable mainframe journals, executes PySpark reconciliation, enforces mathematical balance invariants, and locks the accounting day.

```mermaid
sequenceDiagram
    autonumber
    actor Alice as Alice ($1,000.00)
    participant POS as SuperMart POS Terminal
    participant Ingestor as Cloud Function: Ingestor
    participant PubSub as Pub/Sub (Streaming Buffer)
    participant Dataflow as Cloud Dataflow (Beam Sliding Window)
    participant CloudSQL as Cloud SQL (PostgreSQL OLTP)
    participant Datastream as Google Datastream (CDC)
    participant BigQuery as BigQuery Lakehouse (Bronze -> Silver -> Gold)
    participant GCS as GCS Landing Bucket
    participant Reconciler as Cloud Function: Batch Reconciler
    participant Dataproc as Cloud Dataproc (PySpark EOD)
    participant Looker as Looker BI Dashboard

    Note over Alice, Looker: SCENARIO: Alice buys $150.00 groceries at SuperMart at 14:30:00 UTC

    %% 1. Realtime Ingest
    Alice->>POS: Swipes Debit Card ($150.00)
    POS->>Ingestor: HTTPS POST /ingest_transaction (JSON payload)
    Note over Ingestor: Validates schema, checks HMAC,<br/>ensures amount > $0
    Ingestor->>PubSub: Publish to bank-transactions-stream-dev
    Ingestor-->>POS: HTTP 202 Accepted (Transaction Authorized)

    %% 2. Streaming Path
    PubSub->>Dataflow: Consume event into 5-minute sliding window
    Note over Dataflow: Fraud Scoring:<br/>Velocity check per account.<br/>Score: 0.02 (CLEAN)
    Dataflow->>BigQuery: Write to bank_raw_dev.stg_transactions_stream (Bronze)

    %% 3. CDC Path
    POS->>CloudSQL: Core OLTP commits debit: Alice balance = $850.00
    CloudSQL->>Datastream: Write-Ahead Log (WAL) records balance change
    Datastream->>BigQuery: Replicate to bank_raw_public.accounts in < 5 seconds

    %% 4. Real-time Balance View
    Note over BigQuery, Looker: Serving view merges settled batch balance ($1,000.00)<br/>with pending stream delta (-$150.00)
    BigQuery->>Looker: Display Alice's Available Balance: $850.00

    %% 5. Midnight Batch Path
    Note over GCS, Dataproc: MIDNIGHT: Mainframe drops daily settlement files (23:59:59 UTC)
    GCS->>Reconciler: Eventarc trigger on core_tx_20261118.ctl upload
    Note over Reconciler: Validates MD5 checksum & counts rows.<br/>Decompresses & stages into Bronze Lake.
    Reconciler->>Dataproc: Trigger PySpark EOD Ledger Reconciliation
    Dataproc->>BigQuery: Overwrite fact_transactions partition (Silver)
    BigQuery->>BigQuery: CALL sp_reconcile_daily_ledger()
    Note over BigQuery: Verifies Start ($1,000) - Debits ($150) = End ($850).<br/>Discrepancy: $0.0000 -> BALANCED!
```

---

## 3. Micro-Level Data Walkthrough with Examples

### Step 3.1: The Inbound HTTP Payload (At 14:30:00 UTC)
Alice swipes her card at SuperMart. The payment switch dispatches an HTTP POST payload to `bank-transaction-ingestor`:

```json
{
  "transaction_id": "TX-20261118-984210",
  "account_id": "ACC-1001",
  "customer_id": "CUST-ALICE-01",
  "amount": 150.00,
  "currency": "USD",
  "transaction_type": "PURCHASE",
  "channel": "POS",
  "merchant_id": "MERCH-SUPERMART-99",
  "merchant_category_code": "5411",
  "location_city": "Chicago",
  "location_country": "US",
  "transaction_timestamp": "2026-11-18T14:30:00Z"
}
```

#### What the Ingestor Does:
1. Validates that `amount = 150.00` is strictly positive.
2. Checks that required keys (`transaction_id`, `account_id`, `amount`) are present.
3. Encodes the JSON to UTF-8 bytes and pushes it to Pub/Sub topic `bank-transactions-stream-dev`.
4. Returns HTTP 202 Accepted in **64 milliseconds**.

---

### Step 3.2: Streaming Fraud Scoring in Dataflow (At 14:30:01 UTC)
The Apache Beam pipeline (`streaming_fraud_detector.py`) consumes the event:
1. Puts the event into a 5-minute sliding window (`SlidingWindows(size=300, period=60)`).
2. Groups by `account_id = "ACC-1001"`.
3. Evaluates velocity: How many transactions has Alice made in the last 5 minutes?
   - *Result*: 1 transaction for \$150.00. Velocity is low, location matches home country (`US`). Fraud score = `0.02`.
4. The pipeline routes the transaction to BigQuery Bronze table: `bank_raw_dev.stg_transactions_stream`.

---

### Step 3.3: Operational CDC in PostgreSQL & Datastream (At 14:30:03 UTC)
The bank's core banking system updates the primary database (Cloud SQL PostgreSQL):
```sql
UPDATE public.accounts 
SET balance = balance - 150.00, updated_at = '2026-11-18 14:30:00' 
WHERE account_id = 'ACC-1001';
```
1. PostgreSQL writes this update to its Write-Ahead Log (`pg_wal`).
2. Google Datastream reads the LSN cursor from `datastream_cdc_slot`.
3. Datastream outputs an immutable change event into BigQuery:
   ```json
   {
     "account_id": "ACC-1001",
     "customer_id": "CUST-ALICE-01",
     "balance": 850.0000,
     "currency": "USD",
     "status": "ACTIVE",
     "_metadata_change_type": "UPDATE",
     "_metadata_timestamp": "2026-11-18 14:30:03.112 UTC"
   }
   ```
4. This record lands in `bank_raw_public.accounts` in **3.8 seconds**.

---

### Step 3.4: Serving Layer Query (At 14:30:05 UTC)
Alice opens her mobile banking app. The app queries BigQuery view `v_lambda_realtime_account_balance`:

```sql
SELECT account_id, batch_reconciled_balance, pending_speed_delta, real_time_available_balance
FROM `bank_marts.v_lambda_realtime_account_balance`
WHERE account_id = 'ACC-1001';
```

#### BigQuery Computes on the Fly:
$$\begin{aligned}
\text{Batch Reconciled Balance (Settled as of yesterday)} &= \$1,000.00 \\
\text{Pending Speed Delta (Intraday streaming debit)} &= -\$150.00 \\
\mathbf{Real\text{-}Time\ Available\ Balance} &= \mathbf{\$850.00}
\end{aligned}$$

Alice sees her updated balance of **\$850.00** immediately, even though the banking day has not yet closed!

---

### Step 3.5: The Incremental Data Load Process (At 15:00:00 UTC)

Instead of waiting for the midnight batch to update dimensions and facts, the platform runs two **micro-level incremental load pipelines**:

#### Stream A: Incremental CDC Consolidation & SCD Type 2 Updates
When Alice's KYC risk tier changes (e.g., from `LOW` to `MEDIUM` due to an international transfer) or when a new customer registers in PostgreSQL:
1. **CDC Landing (Bronze)**: Google Datastream appends the mutated record to `bank_raw_public.customers` with `_metadata_change_type = 'UPDATE'` and an incremental timestamp watermark.
2. **Watermark-Bounded Staging Filter**:
   The incremental load does **not** scan the entire history of customers. It queries only records where `_metadata_timestamp` is greater than the last processed checkpoint:
   ```sql
   CREATE TEMP TABLE incremental_customers AS
   SELECT *
   FROM `bank_raw_public.customers`
   WHERE _metadata_timestamp > (SELECT MAX(last_watermark) FROM `bank_dwh.etl_watermark_checkpoint` WHERE pipeline_name = 'scd2_customers')
   QUALIFY ROW_NUMBER() OVER(PARTITION BY customer_id ORDER BY _metadata_timestamp DESC) = 1;
   ```
3. **Attribute Checksum Change Detection**:
   Computes an MD5 hash across tracked columns (`kyc_status`, `risk_tier`, `customer_segment`).
4. **Two-Phase Incremental Apply**:
   - **Phase 1 (Expire Current Record)**: Matches on `customer_id` where `checksum != new_checksum` and sets `valid_to = CURRENT_TIMESTAMP(), is_current = FALSE`.
   - **Phase 2 (Append New Version)**: Inserts the new record with `valid_from = CURRENT_TIMESTAMP(), valid_to = NULL, is_current = TRUE`.
5. **Update Checkpoint**:
   Updates `etl_watermark_checkpoint` with `CURRENT_TIMESTAMP()`. The entire incremental load processes in **1.4 seconds** and scans less than 50 KB of data!

#### Stream B: Incremental Micro-Batch Transaction Merging
Every 15 minutes, the streaming buffer in Bronze (`stg_transactions_stream`) is incrementally merged into Silver (`fact_transactions`):
```sql
MERGE INTO `bank_dwh.fact_transactions` T
USING (
  SELECT * EXCEPT(rn)
  FROM (
    SELECT *,
      ROW_NUMBER() OVER(
        PARTITION BY transaction_id 
        ORDER BY ingested_at DESC
      ) AS rn
    FROM `bank_raw.stg_transactions_stream`
    -- Incremental Lookback Window: Only scan the last 30 minutes to cover late arrivals
    WHERE ingested_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 MINUTE)
  )
  WHERE rn = 1
) S
ON T.transaction_id = S.transaction_id
WHEN NOT MATCHED THEN
  INSERT (transaction_id, account_id, customer_id, amount, currency, transaction_type, status, transaction_timestamp, ingested_at)
  VALUES (S.transaction_id, S.account_id, S.customer_id, S.amount, S.currency, S.transaction_type, S.status, S.transaction_timestamp, S.ingested_at);
```
- **Why this is efficient**: By pruning on `ingested_at >= NOW - 30 MIN`, BigQuery scans only the newly arrived streaming partition, completely avoiding a full-table scan of historical billions of transactions.

---

### Step 3.6: The Vertex AI Intelligence Layer (Predictive ML & Generative AI)

In this platform, **Google Vertex AI** is employed for two mission-critical financial crime capabilities:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                            VERTEX AI INTEGRATION                            │
├─────────────────────────────────────────┬───────────────────────────────────┤
│ 1. Vertex AI Online Prediction          │ 2. Vertex AI Generative AI        │
│    (Predictive ML - XGBoost Endpoint)   │    (Gemini 1.5 Pro / Flash)       │
│                                         │                                   │
│ • Sub-50ms latency scoring              │ • LLM Regulatory Compliance       │
│ • Invoked by Dataflow streaming DoFns   │ • Drafts legal FinCEN SAR Form 111│
│ • Detects credit card fraud & theft     │ • Turns circular graphs to prose  │
└─────────────────────────────────────────┴───────────────────────────────────┘
```

#### Capability 1: Sub-50ms Real-Time Fraud Scoring (Vertex AI Endpoints)
- **Source Code**: [`vertex_ai/inference/online_scoring_client.py`](file:///c:/Users/vikas/gcp-project/vertex_ai/inference/online_scoring_client.py)
- **Model Training**: [`vertex_ai/models/train_fraud_model.py`](file:///c:/Users/vikas/gcp-project/vertex_ai/models/train_fraud_model.py) trains an **XGBoost Classifier** on historical data extracted directly from BigQuery (`fact_transactions` joined with `mart_customer_risk_features`).
- **Feature Vector**:
  ```python
  instance = [
      amount,              # Transaction dollar value
      is_international,    # 1 if outside US, 0 otherwise
      is_online,           # 1 if e-commerce, 0 if physical POS
      is_atm,              # 1 if cash withdrawal
      lifetime_tx_count,   # Historical customer transaction count
      avg_tx_amount,       # Historical 90-day moving average
      stddev_tx_amount,    # Standard deviation of customer spending
      intl_tx_ratio        # Percentage of international spending
  ]
  ```
- **How It Runs in the Flow**:
  1. When Cloud Dataflow processes Alice's transaction in the streaming window, it calls the `VertexFraudScoringClient`.
  2. The client dispatches a low-latency gRPC call to the Vertex AI Endpoint: `projects/.../endpoints/fraud-detector-v1`.
  3. The model returns a fraud probability between `0.00` and `1.00` in **< 35ms**.
  4. If `probability > 0.85`, an automated freeze is triggered, and an alert is published to Pub/Sub topic `bank-fraud-alerts-dev`.

#### Capability 2: Automated AML SAR Narrative Generation (Vertex AI Gemini 1.5 Pro)
- **Source Code**: [`vertex_ai/genai/sar_narrative_generator.py`](file:///c:/Users/vikas/gcp-project/vertex_ai/genai/sar_narrative_generator.py)
- **The Financial Problem**: Under the Bank Secrecy Act (BSA) and FinCEN regulations, banks must investigate suspicious activity and draft complex multi-page legal documents called **Suspicious Activity Reports (SAR - Form 111)**. Compliance officers spend 4 to 6 hours writing each narrative manually.
- **How Generative AI Automates This**:
  1. Overnight, the Dataproc PySpark job (`aml_graph_analysis.py`) detects circular money routing and structuring (smurfing: multiple deposits just under the \$10,000 reporting threshold) and flags candidate accounts in `mart_aml_suspicious_activity`.
  2. The `SARNarrativeGenerator` reads the flagged account features from BigQuery:
     - Customer KYC status, risk tier, PEP (Politically Exposed Person) flag.
     - Graph metrics (circular fund flows, distinct beneficiaries, smurfing transaction counts).
  3. Passes the structured telemetry into **Vertex AI Gemini 1.5 Pro** using the regulatory prompt template (`SAR_PROMPT_TEMPLATE`).
  4. Gemini generates a structured, legal, audit-compliant SAR Narrative with:
     - Section 1: Summary of Suspicious Activity
     - Section 2: Subject Background & Account Profile
     - Section 3: Chronological Transaction Analysis (Layering & Smurfing)
     - Section 4: Inconsistencies with Declared Business Purpose
     - Section 5: Law Enforcement Recommendation
  5. The output narrative is saved into `bank_marts_dev.mart_aml_sar_narratives` for one-click review and submission by the Bank's Financial Crimes Investigation Unit!

---

### Step 3.7: End-of-Day Batch Reconciliation (At 00:00:00 UTC Next Day)
The mainframe cuts off the day and exports two files to Google Cloud Storage landing bucket `gs://<project_id>-landing-dev`:

#### 1. The Data File: `core_tx_20261118.csv.gz`
Compressed gzip archive containing all 2,500,000 settled transactions for the date.

#### 2. The Companion Control File: `core_tx_20261118.ctl`
```text
FILE_NAME=core_tx_20261118.csv.gz
RECORD_COUNT=2500000
COMPRESSED_MD5=e10adc3949ba59abbe56e057f20f883e
SOURCE_SYSTEM=CORE_BANKING_MAINFRAME
CUTOFF_TIMESTAMP=2026-11-18T23:59:59Z
```

#### What Happens in the Cloud:
1. **GCS Eventarc** triggers Cloud Function `bank-gcs-batch-reconciler`.
2. The function calculates the MD5 checksum of `core_tx_20261118.csv.gz` and verifies it matches `e10adc39...`.
3. It decompresses the stream in memory, counts lines, and verifies that `actual_rows == 2500000`.
4. It moves the verified archive to the Bronze bucket:
   `gs://<project_id>-lake-bronze-dev/reconciliation_dumps/year=2026/month=11/day=18/core_tx_20261118.csv`.
5. Cloud Dataproc launches a PySpark cluster using autoscaling Spot VMs.
6. PySpark job `eod_ledger_reconciliation.py` parses the file, deduplicates against existing records, formats to Parquet, and atomically overwrites the Silver partition:
   `bank_dwh_dev.fact_transactions` partition `2026-11-18`.
7. BigQuery executes stored procedure `sp_reconcile_daily_ledger('2026-11-18')`:
   - Asserts: $\text{Starting Balance} + \sum \text{Credits} - \sum \text{Debits} = \text{Closing Balance}$.
   - Discrepancy is **\$0.0000**.
   - Audit status is set to `BALANCED` in `audit_reconciliation_log`.
8. Once the batch layer settles, the unified Lambda view automatically flips `layer_priority = 1 (BATCH)`, seamlessly replacing Alice's preliminary streaming record with the finalized accounting record.

---

## 4. 24-Hour Production Scheduling Calendar

Here is the exact schedule governing continuous streaming, periodic micro-batches, and overnight heavy compute:

| Time (UTC) | Trigger Type | Technology | Job Name / Resource | Purpose |
|---|---|---|---|---|
| **Continuous (24/7)** | Real-Time HTTP | Cloud Functions (Gen 2) | `bank-transaction-ingestor` | Ingests real-time credit/debit transactions with < 100ms latency. |
| **Continuous (24/7)** | Event-Driven (Pub/Sub) | Cloud Functions (Gen 2) | `bank-dlq-remediator` | Triages failed/corrupt poison payloads into GCS `quarantine/`. |
| **Continuous (24/7)** | Event-Driven (GCS Eventarc) | Cloud Functions (Gen 2) | `bank-gcs-batch-reconciler` | Validates EOD `.csv.gz` + `.ctl` control files, verifies MD5 checksums, decompressing to Bronze. |
| **Continuous (24/7)** | Continuous WAL Stream | Google Datastream | `banking-cdc-stream-dev` | Streams customer and account table changes from PostgreSQL to BigQuery (< 5s lag). |
| **01:00:00 (Nightly)** | Scheduled Cron (`0 1 * * *`) | Cloud Scheduler | `daily-eod-banking-trigger-dev` | Triggers Cloud Workflows orchestrator via HTTP POST + OAuth2 token. |
| **01:00:05 (Orchestrated)** | Workflow Execution Step 1 | Cloud Workflows | `check_cdc_health` | Checks Datastream replication health via REST API. |
| **01:00:15 (Orchestrated)** | Workflow Execution Step 2 | Cloud Workflows + Dataproc | `trigger_dataproc_eod_batch` | Submits PySpark `eod_ledger_reconciliation.py` job on Dataproc cluster. |
| **01:15:00 (Orchestrated)** | Workflow Execution Step 3 | Cloud Workflows + BigQuery | `run_bigquery_dq_circuit_breaker` | Executes `CALL bank_dwh.sp_execute_data_quality_suite(run_date)`. Halts pipeline if critical check fails. |
| **01:25:00 (Orchestrated)** | Workflow Execution Step 4 | Cloud Workflows + BigQuery | `execute_scd2_merge` | Executes `CALL bank_dwh.sp_merge_customer_scd2()`, versioning mutated customer profiles. |
| **01:30:00 (Post-Batch)** | Agentic AI Trigger | Vertex AI Gemini 1.5 Pro | `Autonomous AML Agent` | Autonomous ReAct agent investigates flagged accounts and drafts FinCEN SAR Form 111 narratives. |
| **04:00:00** | Cron Schedule (`0 4 * * *`) | BigQuery BI Engine | Materialized View Refresh | Refreshes Looker Studio caching layers and financial reports ready for executive morning market open. |

---

## 5. Architectural Deep-Dive: Why Cloud Scheduler AND Cloud Workflows?

A common question in enterprise cloud data architecture is: **Why are two separate scheduling/orchestration services used instead of one?**

They fulfill two distinct responsibilities that work together as **an alarm clock** and **a chef**:

```mermaid
sequenceDiagram
    autonumber
    participant Timer as ⏰ Cloud Scheduler<br>(daily-eod-banking-trigger-dev)
    participant Orchestrator as ⚡ Cloud Workflows<br>(daily-banking-pipeline-dev)
    participant CDC as Datastream API
    participant Dataproc as Dataproc (PySpark EOD)
    participant BQ as BigQuery (DQ & SCD-2)
    participant AI as Vertex AI (FinCEN SAR Agent)

    Note over Timer: 01:00:00 AM UTC (Cron: 0 1 * * *)
    Timer->>Orchestrator: 1. HTTP POST /executions (Wake up!)
    
    rect rgb(240, 248, 255)
    Note over Orchestrator: Multi-step Orchestration Workflow
    Orchestrator->>CDC: Step 1: Check Datastream Health
    CDC-->>Orchestrator: Healthy
    Orchestrator->>Dataproc: Step 2: Run PySpark EOD Batch Job
    Dataproc-->>Orchestrator: Batch Reconciled
    Orchestrator->>BQ: Step 3: Run DQ Suite (Circuit Breaker)
    BQ-->>Orchestrator: Invariants Validated
    Orchestrator->>BQ: Step 4: Run SCD-2 Customer Merge
    BQ-->>Orchestrator: Dimensions Updated
    Orchestrator->>AI: Step 5: Trigger Autonomous AML Investigator
    AI-->>Orchestrator: SAR Form 111 Drafted
    end

    Orchestrator-->>Timer: Pipeline Status: "SUCCESS"
```

### 5.1 The Fundamental Differences

| Capability / Attribute | Cloud Scheduler (The Timer) | Cloud Workflows (The Orchestrator) | Combined Architecture |
| :--- | :---: | :---: | :---: |
| **Cron Scheduling (`0 1 * * *`)** | **Native** | None (Waits for triggers) | Triggers daily on schedule |
| **Multi-Step DAG Execution** | None (Single action only) | **Native** | Orchestrates all 5 daily phases |
| **Step-to-Step Data Passing** | None | **Native** | Passes runtime variables & IDs |
| **Branching & Conditional Logic** | None | **Native** (`switch`, `if/else`) | Stops on fatal DQ breach |
| **Retry & Error Recovery** | Blind HTTP retries | **Native** (`try/except/retry`) | Gracefully catches transient errors |
| **Idle Cost & Server Footprint** | **\$0.00** (Free tier: 3 jobs) | **\$0.00** (Serverless, dormant) | 100% Serverless, \$0 idle cost |

### 5.2 Why Cloud Scheduler Cannot Do It Alone
- **Single Action Only**: Cloud Scheduler can fire only one HTTP target or publish one Pub/Sub message. It cannot sequentially trigger Datastream $\rightarrow$ Dataproc $\rightarrow$ BigQuery $\rightarrow$ Vertex AI.
- **No Dependency Tracking**: It cannot wait for Dataproc PySpark reconciliation to complete before triggering BigQuery data quality procedures.
- **No Circuit Breakers**: It cannot inspect the result of a SQL stored procedure to halt execution if financial invariants fail.

### 5.3 Why Cloud Workflows Cannot Do It Alone
- **No Temporal Engine**: Cloud Workflows is a stateful execution engine, not a clock. It has no built-in time daemon or cron parser. It requires an external event or API invocation to begin executing.
- **Security Decoupling**: By placing Cloud Scheduler as the caller with a dedicated Service Account (`sa-workflows-orchestrator-dev`), Cloud Workflows endpoints remain completely private, unexposed to public traffic, and only triggerable by authenticated IAM identities.

---

## 6. Failure Scenarios & Self-Healing Behaviors

### Scenario A: Network Outage at 15:00 UTC (10,000 Messages Dropped)
- **Behavior**: Cloud Functions fail to connect to downstream databases.
- **Self-Healing**: Pub/Sub buffers all messages up to **7 days**. When downstream services recover, consumer workers pull the backlog. No transactions are lost.

### Scenario B: Poison Message (Corrupt JSON Syntax) at 16:15 UTC
- **Behavior**: Ingestor cannot parse JSON.
- **Self-Healing**: The ingestor catches `json.JSONDecodeError`, routes raw bytes directly to `bank-transactions-dlq-dev`, and returns HTTP 400. The DLQ remediator writes the malformed body to GCS quarantine. Main pipeline throughput is unaffected.

### Scenario C: EOD Batch File Upload has Corrupted Bytes (MD5 Mismatch) at 00:05 UTC
- **Behavior**: `bank-gcs-batch-reconciler` computes `actual_md5 != expected_md5`.
- **Self-Healing**: Function throws an exception, halts ingestion into Bronze, marks the batch as `REJECTED`, and fires an immediate P0 PagerDuty alert to the Mainframe Operations team to re-transmit the archive. BigQuery continues serving intraday balances via the speed layer until the clean batch is provided.
