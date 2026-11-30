# Enterprise Banking Platform - Business Logic & Data Quality Framework

This document details the financial validation rules, anti-money laundering (AML) detection patterns, OFAC sanctions filtering, and automated BigQuery circuit breakers enforced across the platform.

---

## 1. Enterprise Data Quality Rules Matrix (10 Core Rules)

Every transaction passing through streaming ingestion (Python Engine) or batch reconciliation (BigQuery Stored Procedure) is evaluated against **10 banking rules**:

| Rule ID | Rule Identifier | Evaluation Dimension | Criticality | Condition Expression | Action on Failure |
|---|---|---|---|---|---|
| **DQ-01** | `PK_COMPLETENESS` | Completeness | **FATAL** | `transaction_id IS NOT NULL AND LENGTH(TRIM(transaction_id)) > 0` | Hard quarantine; HTTP 400 rejection. |
| **DQ-02** | `AMOUNT_RANGE_CHECK` | Business Invariant | **FATAL** | `amount > 0.00 AND amount <= 10000000.00` | Rejects negative debits and single transactions exceeding \$10M wire cap. |
| **DQ-03** | `CURRENCY_ISO_VALID` | Domain Validity | **HIGH** | `currency IN ('USD', 'EUR', 'GBP', 'CAD', 'JPY', 'SGD', 'CHF', 'AUD')` | Routes to quarantine; prevents foreign exchange currency drift. |
| **DQ-04** | `VALID_CHANNEL` | Referential Domain | **HIGH** | `channel IN ('ONLINE', 'MOBILE', 'ATM', 'POS', 'WIRE', 'BRANCH')` | Blocks unauthorized gateway identifiers. |
| **DQ-05** | `FUTURE_DATE_REJECTION` | Temporal Validity | **FATAL** | `transaction_timestamp <= TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 5 MINUTE)` | Rejects transactions claiming to occur in the future beyond 5m clock skew. |
| **DQ-06** | `ACCOUNT_DORMANT_TRANSFER`| Core OLTP State | **FATAL** | `account_status NOT IN ('FROZEN', 'DORMANT', 'CLOSED')` | **Regulatory Mandate**: Debiting or crediting frozen/dormant accounts is illegal. |
| **DQ-07** | `STRUCTURING_SMURFING` | AML / FinCEN | **WARN** | `NOT (transaction_type = 'DEPOSIT' AND amount >= 9000.00 AND amount < 10000.00)` | **Bank Secrecy Act**: Flags cash structuring just under \$10,000 threshold. |
| **DQ-08** | `VELOCITY_BURST_ABUSE` | Cyber / Card-Not-Present | **HIGH** | `velocity_1m <= 5` | Flags card testing attacks (> 5 swipes in 60s per card). |
| **DQ-09** | `SANCTIONED_JURISDICTION` | OFAC Sanctions | **FATAL** | `location_country NOT IN ('IR', 'KP', 'SY', 'CU')` | **Zero-Tolerance**: Blocks transfers involving sanctioned states. |
| **DQ-10** | `MCC_CROSS_BORDER_VELOCITY`| Geo-Temporal Impossibility| **WARN** | `NOT (channel = 'POS' AND is_international = TRUE AND speed_kmh > 900)` | Flags impossible physical card presence across continents within hours. |

---

## 2. Multi-Tiered Data Quality Architecture

Data quality validation is enforced at two layers to balance real-time latency with batch auditability:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│ 1. EDGE & STREAMING DATA QUALITY (data_quality/dq_validator.py)             │
│    • Evaluates Pandas / PyArrow streaming micro-batches in Python.          │
│    • Splits clean records from contaminated records.                        │
│    • Clean records proceed to BigQuery Bronze / PubSub.                      │
│    • Contaminated records are decorated with failure reason arrays and      │
│      routed to 'bank_raw.quarantine_transactions'.                          │
├─────────────────────────────────────────────────────────────────────────────┤
│ 2. WAREHOUSE BATCH DATA QUALITY (bigquery/sql/06_data_quality_framework.sql)│
│    • BigQuery Stored Procedure: sp_execute_data_quality_suite(run_date).    │
│    • Executes parallel SQL assertion queries against fact_transactions.      │
│    • Logs rule pass rates, evaluated count, and status into dq_audit_log.   │
│    • Circuit Breaker: If fatal failures (DQ-01, DQ-02, DQ-09) > 0, the      │
│      procedure throws a RAISE EXCEPTION, halting Gold mart publication!    │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 3. The BigQuery Circuit Breaker Implementation

From [`bigquery/sql/06_data_quality_framework.sql`](file:///c:/Users/vikas/gcp-project/bigquery/sql/06_data_quality_framework.sql):

```sql
CREATE OR REPLACE PROCEDURE `bank_dwh.sp_execute_data_quality_suite`(run_date DATE)
BEGIN
  DECLARE v_total_tx INT64;
  DECLARE v_failed_pk INT64;
  DECLARE v_failed_amt INT64;
  DECLARE v_failed_ofac INT64;
  DECLARE v_eval_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP();

  -- Evaluate fatal rule violations
  SET v_failed_pk = (SELECT COUNT(*) FROM `fact_transactions` WHERE DATE(transaction_timestamp) = run_date AND (transaction_id IS NULL OR TRIM(transaction_id) = ''));
  SET v_failed_amt = (SELECT COUNT(*) FROM `fact_transactions` WHERE DATE(transaction_timestamp) = run_date AND (amount <= 0.0 OR amount > 10000000.0));
  SET v_failed_ofac = (SELECT COUNT(*) FROM `fact_transactions` WHERE DATE(transaction_timestamp) = run_date AND location_country IN ('IR', 'KP', 'SY', 'CU'));

  -- Log metrics into audit table
  INSERT INTO `bank_dwh.dq_audit_log` (rule_id, rule_name, table_name, records_evaluated, records_failed, pass_rate, status, execution_timestamp)
  VALUES
    ('DQ-01', 'PK_COMPLETENESS', 'fact_transactions', v_total_tx, v_failed_pk, (v_total_tx - v_failed_pk)/v_total_tx, IF(v_failed_pk=0, 'PASS', 'FAIL'), v_eval_time),
    ('DQ-02', 'AMOUNT_RANGE_CHECK', 'fact_transactions', v_total_tx, v_failed_amt, (v_total_tx - v_failed_amt)/v_total_tx, IF(v_failed_amt=0, 'PASS', 'FAIL'), v_eval_time),
    ('DQ-09', 'SANCTIONED_JURISDICTION_BLOCK', 'fact_transactions', v_total_tx, v_failed_ofac, (v_total_tx - v_failed_ofac)/v_total_tx, IF(v_failed_ofac=0, 'PASS', 'FAIL'), v_eval_time);

  -- THE CIRCUIT BREAKER:
  IF v_failed_pk > 0 OR v_failed_amt > 0 OR v_failed_ofac > 0 THEN
    RAISE USING MESSAGE = FORMAT('DATA QUALITY FATAL FAILURE: %d critical rule failures detected on %t', (v_failed_pk + v_failed_amt + v_failed_ofac), run_date);
  END IF;
END;
```

---

## 4. Quarantine Table Schema (`bank_raw.quarantine_transactions`)

When records fail quality assertions, they are decorated with audit metadata and stored in an isolated quarantine table:

| Column Name | Type | Description |
|---|---|---|
| `quarantine_id` | `STRING` | Unique UUIDv4 identifier for the quarantine incident |
| `transaction_id` | `STRING` | Rejected transaction ID (if present) |
| `account_id` | `STRING` | Originating account ID |
| `raw_payload` | `STRING` | Complete verbatim raw JSON string |
| `failure_reasons` | `ARRAY<STRING>` | List of failed rule codes (e.g., `["FAIL_AMOUNT_RANGE", "FAIL_OFAC_SANCTIONED_JURISDICTION"]`) |
| `quarantine_timestamp` | `TIMESTAMP` | Timestamp when the record was quarantined |

---

## 5. End-to-End Error Handling Architecture & Isolation Strategy

In mission-critical banking platforms, error records cannot be discarded or ignored. The platform adheres to an ironclad financial invariant:
> **"Never silently drop a bad record, and never allow a corrupted record to taint downstream financial accounting."**

The platform intercepts and remediates error records across **5 defensive layers**:

```
[Inbound Stream / Batch Payload]
           │
           ├──▶ Layer 1: Ingestor API Gate (HTTP 400 + DLQ Topic)
           ├──▶ Layer 2: Automated DLQ Remediator (GCS Quarantine + Diagnostics)
           ├──▶ Layer 3: Beam Dataflow Stream (Side-Output Dead-Letter Routing)
           ├──▶ Layer 4: Enterprise DQ Validator (Quarantine Table Split)
           └──▶ Layer 5: BigQuery Fatal Circuit Breaker (Halt Orchestrator DAG)
```

### 5.1 Layer 1: Ingestion API Error Triage (Cloud Function)
- **Source**: [`cloud_functions/transaction_ingestor/main.py`](file:///c:/Users/vikas/gcp-project/cloud_functions/transaction_ingestor/main.py)
- **Malformed JSON Syntax**: Catches `json.JSONDecodeError` on corrupted bytes. Returns HTTP 400 Bad Request to caller and immediately dispatches raw bytes to `bank-transactions-dlq-dev`.
- **Non-Positive Financial Amounts**: Rejects `amount <= 0.00` to prevent unauthorized balance manipulation.
- **PII Masking Protection**: Credit card numbers and Tax IDs are masked into `XXXX-XXXX-XXXX-1234` *before* reaching error logs to guarantee PCI-DSS compliance.

### 5.2 Layer 2: Automated DLQ Remediator & GCS Quarantine
- **Source**: [`cloud_functions/dlq_remediator/main.py`](file:///c:/Users/vikas/gcp-project/cloud_functions/dlq_remediator/main.py)
- Acts as an **automated triage nurse** triggered by Pub/Sub eventarc on `bank-transactions-dlq-dev`.
- Diagnoses failure root cause automatically:
  - `MALFORMED_JSON_PAYLOAD` $\rightarrow$ Recommendation: `INSPECT_UPSTREAM_CLIENT_SERIALIZATION`
  - `MISSING_PRIMARY_KEY` $\rightarrow$ Recommendation: `DROP_OR_REGENERATE_UUID`
  - `UNASSIGNED_ACCOUNT` $\rightarrow$ Recommendation: `RETRY_AFTER_ACCOUNT_PROVISIONING`
  - `NON_POSITIVE_AMOUNT` $\rightarrow$ Recommendation: `CORRECT_TRANSACTION_SIGN`
- Persists raw payload and JSON diagnostics into **GCS Quarantine**:
  `gs://${PROJECT_ID}-lake-landing-dev/quarantine/year=YYYY/month=MM/day=DD/poison_payload_*.json`.
- Fires a metric counter in Cloud Monitoring for SRE on-call alerting.

### 5.3 Layer 3: Streaming Pipeline Dead-Letter Side Outputs (Apache Beam / Dataflow)
- **Source**: [`dataflow/streaming_fraud_detector.py`](file:///c:/Users/vikas/gcp-project/dataflow/streaming_fraud_detector.py)
- **Beam Tagged Side Outputs (`beam.pvalue.TaggedOutput`)**:
  - Valid transactions continue down the main PCollection for 5-minute sliding window velocity scoring.
  - Serialization or schema failures are routed via `OUTPUT_TAG_DEADLETTER` directly to BigQuery error table `bank_raw_dev.streaming_dead_letter`.
  - **Late-Arriving Events (> 3h lag)**: Routed via side-output to `bank_raw_dev.stg_transactions_late_arriving`. They are prevented from polluting real-time velocity calculations and absorbed during the midnight batch reconciliation.

### 5.4 Layer 4: Data Quality Validator & Row-Level Quarantine Split
- **Source**: [`data_quality/dq_validator.py`](file:///c:/Users/vikas/gcp-project/data_quality/dq_validator.py)
- Splits micro-batches into `(clean_df, quarantined_df, audit_metrics)`.
- Contaminated records are saved in `bank_raw_dev.quarantine_transactions` with detailed error arrays (`failure_reasons`).
- Metric summaries (Total, Clean, Quarantined, Pass Rate %) are recorded in `bank_dwh_dev.dq_audit_log`.

### 5.5 Layer 5: BigQuery Fatal Circuit Breaker
- **Source**: [`bigquery/sql/06_data_quality_framework.sql`](file:///c:/Users/vikas/gcp-project/bigquery/sql/06_data_quality_framework.sql)
- If financial discrepancy $> \$0.0000$ or critical OFAC sanction breaches are detected, stored procedure `sp_execute_data_quality_suite` raises an unhandled SQL exception.
- Cloud Workflows halts immediately, locking the accounting day and preventing publication of corrupted Gold marts or Looker BI dashboards.

---

### 5.6 Enterprise Error Handling & Remediation Matrix

| Failure Scenario | Intercepting Layer | Immediate Action | Error Storage Target | Recovery / SRE Playbook |
|---|---|---|---|---|
| **Corrupted JSON syntax** | Ingestor (HTTP) | HTTP 400 rejected; raw payload sent to DLQ | GCS `quarantine/poison_*.json` | Upstream API client serialization fix |
| **Negative Amount (`-$50`)** | Ingestor & DQ Validator | HTTP 400 rejected; flagged non-positive | `bank_raw_dev.quarantine_transactions` | Client balance adjustment |
| **Dataflow Stream Processing Error** | Apache Beam Dataflow | Diverted via Beam Side-Output | `bank_raw_dev.streaming_dead_letter` | Inspect Dataflow worker logs |
| **Late Streaming Event (> 36h)** | Beam Event Watermark | Diverted via Watermark Side-Output | `bank_raw_dev.stg_transactions_late_arriving` | Merged into historical partition during EOD batch |
| **Mainframe MD5 Checksum Mismatch** | GCS Batch Reconciler | Batch rejected; halts GCS ingestion | GCS `landing/` (`REJECTED`) | P0 PagerDuty alert to Mainframe Ops to re-transmit |
| **OFAC Sanctioned Jurisdiction** | DQ Validator Engine | Transfer blocked; compliance hold | `bank_raw_dev.quarantine_transactions` | AML / FinCEN Investigation Unit escalation |
| **Ledger Discrepancy ($0.01 mismatch)** | BigQuery DQ Framework | Fatal SQL Circuit Breaker raised | `bank_dwh_dev.audit_reconciliation_log` | Halts Cloud Workflows DAG; locks accounting day |

