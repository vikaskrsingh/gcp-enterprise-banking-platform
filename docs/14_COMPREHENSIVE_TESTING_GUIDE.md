# Enterprise Banking Data Platform - Comprehensive Testing Master Guide
> **Subject**: Unit Testing, End-to-End Regression Testing, Chaos Engineering, & High-Throughput Stress Testing  
> **Environment**: Google Cloud Platform (GCP) & Local Python Test Runner  
> **Test Coverage**: 41/41 Passing Tests (`pytest tests/`)  

---

## 1. Testing Strategy & Architectural Pyramid

In mission-critical core banking and financial lakehouse systems, data corruption or dropped transactions result in regulatory penalties, audit failures (SOX 404), and financial loss. 

To ensure **zero-loss data integrity**, the platform employs a four-tiered testing hierarchy:

```
                  ▲
                 / \         Tier 4: Stress & Load Testing (Peak TPS, Concurrency & Quotas)
                /   \        -----------------------------------------------------------------
               /     \       Tier 3: Chaos & Resilience Testing (Poison Pills, DLQ, Outages)
              /       \      -----------------------------------------------------------------
             /         \     Tier 2: Live Integration & Regression Testing (Multi-Vector CDC & Batch)
            /___________\    Tier 1: Unit & Component Testing (Local Mocks, Invariants, < 2s Execution)
```

| Tier | Category | Scope / Focus | Required Infrastructure | Typical Execution Time | Command |
|---|---|---|---|---|---|
| **Tier 1** | **Unit Testing** | Deterministic business rules, PII masking, cryptographic MD5 checks, SQL parsing | ❌ **Local Machine Only** (Mocked) | **< 2 seconds** | `pytest tests/` |
| **Tier 2** | **Regression Testing** | End-to-end multi-vector data flow (HTTP + GCS + CDC), SCD-2 dimension versioning | ✅ **Live GCP Project** | **3 to 5 minutes** | `python scripts/run_full_lifecycle_demo.py` |
| **Tier 3** | **Chaos Testing** | Poison pill triage, malformed JSON, negative amounts, late-arriving streaming events | ✅ **Live GCP Project** | **1 to 2 minutes** | `python scripts/test_chaos_dlq.py` |
| **Tier 4** | **Stress Testing** | Cloud Run auto-scaling, Pub/Sub saturation, high-concurrency async load (10,000+ TPS) | ✅ **Live GCP Project** | **2 to 10 minutes** | `python scripts/stress_test_streaming_load.py` |

---

## 2. Tier 1: Unit Testing (Local & Fast)

Unit tests validate isolated algorithms and business logic without interacting with live Google Cloud networks or incurring billing. All external dependencies (Google Pub/Sub, Cloud Storage, BigQuery, Vertex AI) are mocked using `unittest.mock`.

### 2.1 Test Suite Structure

The unit test suite resides in [`tests/`](file:///c:/Users/vikas/gcp-project/tests) and comprises **41 automated test cases**:

| Test File | Modules Tested | Key Assertions / Invariants Tested |
|---|---|---|
| [`test_cloud_functions.py`](file:///c:/Users/vikas/gcp-project/tests/test_cloud_functions.py) | Ingestor, DLQ Remediator, Batch Reconciler | PII masking (Credit cards $\rightarrow$ `XXXX-XXXX-XXXX-1234`), HMAC signature validation, strictly positive amount enforcement (`amount > 0`), dead-letter queue routing. |
| [`test_control_file_and_decompression.py`](file:///c:/Users/vikas/gcp-project/tests/test_control_file_and_decompression.py) | GCS Batch Ingestion Engine | MD5 checksum computation (`actual_md5 == expected_md5`), row count matching against `.ctl` manifest, gzip streaming decompression in memory. |
| [`test_data_quality.py`](file:///c:/Users/vikas/gcp-project/tests/test_data_quality.py) | Data Quality Suite & Invariants | Mathematical balance invariant: $\text{Opening Balance} + \sum \text{Credits} - \sum \text{Debits} == \text{Closing Balance}$. Fatal circuit breaker assertions. |
| [`test_beam_pipeline.py`](file:///c:/Users/vikas/gcp-project/tests/test_beam_pipeline.py) | Apache Beam (Dataflow) | 5-minute sliding window aggregations, velocity-based anomaly heuristics, serialization/deserialization. |
| [`test_pyspark_jobs.py`](file:///c:/Users/vikas/gcp-project/tests/test_pyspark_jobs.py) | Dataproc PySpark Batch Jobs | Deduplication via window functions (`ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY timestamp DESC)`), Parquet column type casting. |
| [`test_cdc_stream.py`](file:///c:/Users/vikas/gcp-project/tests/test_cdc_stream.py) | Datastream CDC Ingestion | PostgreSQL Write-Ahead Log (WAL) event formatting, timestamp extraction, change type identification (`INSERT`, `UPDATE`, `DELETE`). |
| [`test_sar_generator.py`](file:///c:/Users/vikas/gcp-project/tests/test_sar_generator.py) | Vertex AI & GenAI Narrative Engine | Gemini 1.5 Pro prompt structure, legal section generation (Summary, Subject Background, Transaction Analysis, Law Enforcement Recommendations). |
| [`test_advanced_enterprise_extensions.py`](file:///c:/Users/vikas/gcp-project/tests/test_advanced_enterprise_extensions.py) | Enterprise Orchestrator & Lakehouse | Cloud Workflows schema checks, BigLake external Iceberg DDL validity, BigQuery SQL stored procedure contracts. |
| [`test_ci_cd_config.py`](file:///c:/Users/vikas/gcp-project/tests/test_ci_cd_config.py) | Infrastructure as Code (IaC) | Terraform module boundaries, Cloud SQL logical decoding flags, Pub/Sub retention rules. |

### 2.2 How to Run Unit Tests

```bash
# 1. Run the complete unit test suite
pytest tests/

# 2. Run with detailed test-by-test breakdown (Verbose)
pytest tests/ -v

# 3. Run a specific test module
pytest tests/test_cloud_functions.py -v

# 4. Run tests matching a specific keyword (e.g. "reconciliation")
pytest tests/ -k "reconciliation" -v
```

**Expected Output**:
```text
============================= test session starts =============================
platform win32 -- Python 3.11.9, pytest-9.1.1, pluggy-1.6.0
collected 41 items

tests\test_advanced_enterprise_extensions.py ....                        [  9%]
tests\test_beam_pipeline.py ....                                         [ 19%]
tests\test_cdc_stream.py .....                                           [ 31%]
tests\test_ci_cd_config.py .......                                       [ 48%]
tests\test_cloud_functions.py .........                                  [ 70%]
tests\test_control_file_and_decompression.py .....                       [ 82%]
tests\test_data_quality.py ..                                            [ 87%]
tests\test_pyspark_jobs.py ....                                          [ 97%]
tests\test_sar_generator.py .                                            [100%]

======================== 41 passed, 1 warning in 1.49s ========================
```

---

## 3. Tier 2: Integration & Regression Testing (Live Cloud Verification)

Regression tests verify that all independently deployed Google Cloud services function cohesively as an integrated financial pipeline without dropping records or corrupting partitions.

### 3.1 Pre-Flight Check: Smoke Test
Before executing full lifecycle scenarios, run the automated health check across all deployed endpoints:
```bash
python scripts/ci_smoke_test.py
```
- **Check 1**: Validates HTTP 202 on `bank-transaction-ingestor` endpoint.
- **Check 2**: Verifies Pub/Sub topic `bank-transactions-raw-dev` accepts live messages.
- **Check 3**: Probes Cloud SQL PostgreSQL port `5432` and asserts database connectivity.
- **Check 4**: Asserts BigQuery dataset presence (`bank_raw_dev`, `bank_dwh_dev`, `bank_marts_dev`).
- **Check 5**: Validates GCS lake bucket accessibility (`landing`, `bronze`, `silver`, `gold`, `artifacts`).
- **Check 6**: Tests Datastream CDC replication endpoint health.

---

### 3.2 Multi-Vector Integration Test
Executes all 3 data paths in parallel:
```bash
python scripts/run_live_e2e_simulation.py
```
1. **Speed Path**: Submits 3 credit/debit card swipe payloads to the live Cloud Run Ingestor. Asserts message arrival in Pub/Sub and real-time streaming fraud score evaluation.
2. **Batch Path**: Creates a simulated mainframe gzip settlement file `core_tx_20261122.csv.gz` and companion `.ctl` checksum file, drops them into `gs://<project_id>-lake-landing-dev`, and asserts that Eventarc triggers the reconciler Cloud Function.
3. **CDC Path**: Directly updates customer records in Cloud SQL PostgreSQL (`UPDATE accounts SET current_balance = current_balance - 50.00`) and asserts replication into BigQuery dataset `bank_raw_public` in **< 5 seconds**.

---

### 3.3 Full Lifecycle Master Regression Demo
To validate the entire platform from ingestion through GenAI FinCEN compliance:
```bash
python scripts/run_full_lifecycle_demo.py
```
- **Stage 1**: Ingestion of live transactions.
- **Stage 2**: Streaming fraud detection and scoring.
- **Stage 3**: Mainframe EOD batch settlement & cryptographic verification.
- **Stage 4**: Stored procedure execution: `sp_execute_data_quality_suite()`.
- **Stage 5**: BigQuery SCD Type 2 dimension merge: `sp_apply_scd2_customers()`.
- **Stage 6**: Autonomous AML Investigator execution (ReAct Agent exploring graph anomalies).
- **Stage 7**: GenAI drafting of FinCEN Form 111 Suspicious Activity Report (SAR) narrative using Gemini 1.5 Pro.

---

## 4. Tier 3: Chaos & Resilience Testing (Poison Pills & Edge Cases)

Financial platforms must gracefully isolate bad actors, network drops, and corrupted data without crashing the pipeline.

### 4.1 Poison Pill & Dead Letter Queue (DLQ) Injection
```bash
python scripts/test_chaos_dlq.py
```
This script attacks the ingestion gateway with 5 deliberate corruption vectors:
1. **Negative Transaction Amount**:
   - Payload: `{"amount": -250.00}`
   - *Expected Behavior*: Ingestor returns HTTP 400 Bad Request; rejects invalid balance decrement.
2. **Corrupted JSON Syntax (Broken Bytes)**:
   - Payload: `{"transaction_id": "TX-123", "amount": 100.00,` *(Malformed unclosed JSON)*
   - *Expected Behavior*: Ingestor catches `json.JSONDecodeError`, routes raw bytes directly to `bank-transactions-dlq-dev`, and triggers `bank-dlq-remediator` to quarantine payload into GCS `quarantine/`. Main streaming pipeline remains unaffected.
3. **Missing Mandatory Fields**:
   - Payload: Omits `account_id` and `customer_id`.
   - *Expected Behavior*: Schema validator flags missing primary keys; routes to DLQ.
4. **Invalid Currency Code**:
   - Payload: `{"currency": "XYZ"}`
   - *Expected Behavior*: Fails ISO-4217 validation.
5. **Oversized Payload (> 10MB Bomb)**:
   - *Expected Behavior*: Gateway rejects payload with HTTP 413 (Payload Too Large).

---

### 4.2 Late-Arriving Event & Watermark Boundary Testing
```bash
python scripts/test_late_arriving_stream.py
```
- Injects a backdated transaction timestamp **36 hours in the past**.
- *Expected Behavior*:
  - Dataflow event-time watermark has already closed for that window.
  - Apache Beam's side-output routes the event to `stg_transactions_late_arriving` in BigQuery rather than dropping it.
  - The subsequent nightly EOD PySpark batch reconciliation job picks up the late-arriving event and merges it into the historical partition without data loss.

---

## 5. Tier 4: Stress & High-Throughput Load Testing

Stress testing verifies system autoscaling behavior, cold-start latency, queue buffering, and BigQuery write throughput under extreme transaction volume (e.g., Black Friday peaks).

### 5.1 High-Concurrency Asynchronous Streaming Load Blast
Uses `aiohttp` and `asyncio` to flood the ingestion endpoint with concurrent HTTP POST traffic:
```bash
# Moderate Load: 1,000 transactions at 50 concurrent workers
python scripts/stress_test_streaming_load.py --concurrency 50 --requests 1000

# High-Intensity Stress: 10,000 transactions at 200 concurrent workers
python scripts/stress_test_streaming_load.py --concurrency 200 --requests 10000
```

#### What to monitor during the test:
1. **Latency Distribution**:
   - `p50 Latency`: Target `< 35ms`
   - `p95 Latency`: Target `< 85ms`
   - `p99 Latency`: Target `< 150ms` (Cold-start threshold)
2. **Cloud Run Autoscaling**:
   - Open [Cloud Run Console](https://console.cloud.google.com/run). Watch active container instances scale dynamically from 1 to 10+ instances without manual intervention.
3. **Error & Drop Rate**:
   - HTTP 202 Accepted rate must remain **`100.0%`**.
   - Pub/Sub backlog metrics in Cloud Monitoring must show instant ingestion into topic `bank-transactions-raw-dev`.

---

### 5.2 High-Volume Mainframe Batch Stress Test (BigLake Stress)
Simulates a multi-million row end-of-day mainframe settlement export:
```bash
python scripts/generate_high_volume_batch.py --rows 5000000 --output-dir ./sample_data/stress_test
```
- Generates **5,000,000 rows** of synthetic credit/debit records.
- Creates compressed `.csv.gz` and companion `.ctl` control file with expected MD5 hash and row count.
- Uploads to `gs://<project_id>-lake-landing-dev/` to test Dataproc cluster memory management, Spot VM autoscaling policies, shuffle partitioning, and BigQuery partition overwrite speeds.

---

## 6. End-to-End Orchestration Testing (Cloud Workflows)

To test the entire scheduled nightly batch pipeline on demand:
```bash
# Trigger the live Cloud Workflow
gcloud workflows run daily-banking-pipeline-dev --location=us-central1 --project=uplifted-logic-425918-a7

# Check status of the latest execution
gcloud workflows executions list daily-banking-pipeline-dev --location=us-central1 --project=uplifted-logic-425918-a7
```

To test the Cloud Scheduler cron trigger:
```bash
gcloud scheduler jobs run daily-eod-banking-trigger-dev --location=us-central1 --project=uplifted-logic-425918-a7
```

---

## 7. Operational Testing Quick Reference

| Action | Command | Purpose |
| :--- | :--- | :--- |
| **Run All Unit Tests** | `pytest tests/` | Rapid local verification of all 41 test cases (< 2s). |
| **Verify Live GCP Health** | `python scripts/ci_smoke_test.py` | Validates reachability of Cloud Functions, Pub/Sub, Cloud SQL, BigQuery, and GCS. |
| **Execute Poison Pill Suite** | `python scripts/test_chaos_dlq.py` | Injects 5 corrupt payload scenarios to verify DLQ quarantine. |
| **Test Late Events** | `python scripts/test_late_arriving_stream.py` | Injects 36h backdated event to verify watermark boundaries. |
| **Run Concurrency Load Test** | `python scripts/stress_test_streaming_load.py --concurrency 50 --requests 1000` | Blasts Cloud Run Gateway with 1,000 async HTTP transactions. |
| **Run Full E2E LifeCycle** | `python scripts/run_full_lifecycle_demo.py` | Executes all 7 stages from Ingestion to GenAI FinCEN SAR narrative. |
| **Trigger Daily Pipeline** | `gcloud workflows run daily-banking-pipeline-dev --location=us-central1` | Runs the scheduled nightly orchestrator. |
