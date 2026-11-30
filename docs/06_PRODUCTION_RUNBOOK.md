# Enterprise Banking Data Platform - Production Runbook

**Document Owner**: Cloud Platform & Data Engineering  
**Environment**: `dev` / `prod`  
**GCP Project ID**: `uplifted-logic-425918-a7`  
**Region**: `us-central1`  
**SLA**: 99.95% Availability | RPO: < 5 seconds | RTO: < 15 minutes  

---

## 1. System Overview & Component Directory

| Component | GCP Service | Resource Name / Identifier | Primary Responsibility |
|---|---|---|---|
| **Realtime Ingest** | Cloud Functions (Gen 2) | `bank-transaction-ingestor` | Ingests HTTPS transactions, validates, publishes to Pub/Sub |
| **Dead-Letter Triage** | Cloud Functions (Gen 2) | `bank-dlq-remediator` | Processes invalid/poison messages from DLQ topic |
| **Batch Landing Reconciler** | Cloud Functions (Gen 2) | `bank-gcs-batch-reconciler` | Validates `.csv.gz` against `.ctl` control files on upload |
| **Message Broker** | Cloud Pub/Sub | `bank-transactions-stream-dev` | High-throughput streaming buffer |
| **Poison Queue** | Cloud Pub/Sub | `bank-transactions-dlq-dev` | Quarantines unprocessable payloads |
| **Operational DB** | Cloud SQL | `bank-cloudsql-dev` (PostgreSQL 15) | Core banking transactional ledger |
| **CDC Pipeline** | Google Datastream | `banking-cdc-stream-dev` | WAL logical replication from Cloud SQL to BigQuery |
| **Object Lake (Bronze)** | Cloud Storage | `gs://uplifted-logic-425918-a7-lake-bronze-dev` | Immutable raw data landing & EOD archives |
| **Object Lake (Silver)** | Cloud Storage | `gs://uplifted-logic-425918-a7-lake-silver-dev` | Cleaned columnar Parquet files |
| **Data Warehouse** | BigQuery | `bank_raw_dev`, `bank_dwh_dev`, `bank_marts_dev` | ACID Lakehouse with Medallion architecture |
| **Batch Compute** | Cloud Dataproc | Cluster with autoscaling policy `dataproc-high-volume-asp-dev` | PySpark EOD ledger reconciliation & AML graph jobs |
| **Key Vault** | Secret Manager | Database & API credentials | Automated secret rotation & IAM protection |

---

## 2. Standard Operating Procedures (SOPs)

### SOP-01: Daily Health Check & Status Inspection

Run the consolidated health check script every morning at 06:00 UTC or immediately after deployments:
```bash
python scripts/ci_smoke_test.py
```

#### Individual Component Checks:
1. **Check Cloud Functions Health**:
   ```bash
   gcloud functions list --regions=us-central1 --project=uplifted-logic-425918-a7
   ```
   *Expected State*: All functions report `ACTIVE`.

2. **Check Google Datastream CDC Pipeline**:
   ```bash
   gcloud datastream streams describe banking-cdc-stream-dev --location=us-central1 --format="value(state)"
   ```
   *Expected State*: `RUNNING`.

3. **Check Cloud SQL Instance & Storage**:
   ```bash
   gcloud sql instances describe bank-cloudsql-dev --format="yaml(state, settings.dataDiskSizeGb, currentDiskSize)"
   ```
   *Expected State*: `state: RUNNABLE`. Ensure `currentDiskSize` is below 80% of `dataDiskSizeGb`.

4. **Check Pub/Sub Dead-Letter Backlog**:
   ```bash
   gcloud pubsub subscriptions describe bank-transactions-dlq-dev-sub --format="value(numUndeliveredMessages)"
   ```
   *Expected State*: `0` (Zero). If > 0, follow Incident Procedure INC-02.

---

### SOP-02: Executing End-of-Day (EOD) Batch Reconciliation

When upstream core banking pushes EOD files to `gs://uplifted-logic-425918-a7-landing-dev`:
1. Verify batch files landed in Bronze:
   ```bash
   gcloud storage ls gs://uplifted-logic-425918-a7-lake-bronze-dev/reconciliation_dumps/
   ```
2. Trigger the BigQuery Daily Reconciliation Stored Procedure:
   ```bash
   bq query --use_legacy_sql=false "CALL \`uplifted-logic-425918-a7.bank_dwh_dev.sp_reconcile_daily_ledger\`(CURRENT_DATE());"
   ```
3. Inspect audit reconciliation results:
   ```bash
   bq query --use_legacy_sql=false "SELECT * FROM \`uplifted-logic-425918-a7.bank_dwh_dev.audit_reconciliation_log\` ORDER BY reconciled_at DESC LIMIT 5;"
   ```
   *Success Criterion*: `status = 'BALANCED'` and `discrepancy_amount = 0.00`.

---

### SOP-03: Submitting Batch PySpark Analytics Jobs on Dataproc

To run the AML circular transaction graph detection or Customer Risk 360 scoring:

```bash
# Submit AML Graph Analysis PySpark job
gcloud dataproc jobs submit pyspark gs://uplifted-logic-425918-a7-lake-artifacts-dev/pyspark/jobs/aml_graph_analysis.py \
  --cluster=bank-dataproc-cluster-dev \
  --region=us-central1 \
  --properties="spark.executor.memory=4g,spark.driver.memory=2g" \
  -- \
  --input_path="gs://uplifted-logic-425918-a7-lake-silver-dev/transactions/" \
  --output_table="uplifted-logic-425918-a7.bank_marts_dev.mart_aml_suspicious_activity"
```

---

## 3. Incident Management & Recovery Procedures

### INC-01: Google Datastream Replication Stalled or Failed
- **Severity**: P1 / High
- **Symptoms**: CDC updates in Cloud SQL are not reflecting in BigQuery `bank_raw_public`; Datastream state shows `NOT_STARTED` or `FAILED`.
- **Diagnostic Steps**:
  1. Retrieve stream errors:
     ```bash
     gcloud datastream streams describe banking-cdc-stream-dev --location=us-central1 --format="yaml(state, errors)"
     ```
  2. Verify PostgreSQL logical replication slot on Cloud SQL:
     ```python
     python -c "import pg8000.native; conn = pg8000.native.Connection('postgres', host='<CLOUD_SQL_IP>', password='<PW>', database='banking_oltp'); print(conn.run('SELECT slot_name, active, restart_lsn FROM pg_replication_slots;'))"
     ```
- **Remediation**:
  1. If `active = false`, restart the stream:
     ```bash
     gcloud datastream streams pause banking-cdc-stream-dev --location=us-central1 --quiet
     gcloud datastream streams start banking-cdc-stream-dev --location=us-central1 --quiet
     ```
  2. If the slot was dropped or corrupted, pause the stream, re-run `python scripts/setup_datastream_postgres.py`, and trigger a backfill:
     ```bash
     gcloud datastream streams backfill banking-cdc-stream-dev --location=us-central1
     ```

---

### INC-02: High Dead-Letter Queue (DLQ) Message Volume
- **Severity**: P2 / Medium
- **Symptoms**: Alert `DLQ Message Backlog > 10` triggers in Cloud Monitoring.
- **Diagnostic Steps**:
  1. Inspect `bank-dlq-remediator` logs in Cloud Logging:
     ```bash
     gcloud logging read "resource.type=cloud_run_revision AND resource.labels.service_name=bank-dlq-remediator" --limit=20 --format="value(textPayload)"
     ```
  2. Identify rejection cause (e.g., `MALFORMED_JSON`, `UNAUTHORIZED_HMAC`, `MISSING_ACCOUNT_ID`).
- **Remediation**:
  1. If an upstream service deployed a breaking schema change without incrementing API version, contact the Core Banking API team immediately.
  2. The DLQ remediator writes all raw messages to `gs://uplifted-logic-425918-a7-lake-bronze-dev/quarantine/`.
  3. Once upstream resolves schema parsing, replay quarantined records using the batch reconciler.

---

### INC-03: Cloud SQL Storage Exhaustion (Replication Slot Lag)
- **Severity**: P0 / Critical
- **Symptoms**: Cloud SQL disk utilization exceeds 90%; database in danger of going read-only.
- **Root Cause**: An inactive or orphaned replication slot prevents PostgreSQL from purging WAL logs (`pg_wal`).
- **Remediation**:
  1. Check WAL lag:
     ```sql
     SELECT slot_name, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS replication_lag
     FROM pg_replication_slots;
     ```
  2. If Datastream cannot be recovered within 30 minutes, drop the slot to safeguard the transactional database:
     ```sql
     SELECT pg_drop_replication_slot('datastream_cdc_slot');
     ```
  3. *Post-action*: Trigger full table backfill in Datastream once disk space is stabilized.

---

## 4. Key Metrics & Alert Thresholds

| Metric | Source | Warning Threshold | Critical Threshold | Escalation Target |
|---|---|---|---|---|
| Ingestion HTTP 5xx Error Rate | Cloud Functions | > 1% over 5m | > 5% over 5m | On-Call Data Engineer |
| DLQ Unread Message Count | Pub/Sub Subscription | > 5 messages | > 50 messages | On-Call Data Engineer |
| Datastream Replication Lag | Datastream Metrics | > 30 seconds | > 120 seconds | Lead Data Platform Eng |
| Cloud SQL Disk Usage | Cloud SQL Metrics | > 80% capacity | > 90% capacity | Lead DBA / Platform Ops |
| Daily Reconciliation Status | BigQuery Audit Table | `DISCREPANCY > $0` | `DISCREPANCY > $10,000` | Finance / Compliance Team |
