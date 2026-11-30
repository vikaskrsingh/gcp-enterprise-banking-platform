# Enterprise Banking Platform - Advanced Testing Guide
## Incremental Loads, Late-Arriving Records, High Volume Data, & Message Spikes

This comprehensive guide details how to test, validate, and benchmark production data scenarios in this platform:
1. **Incremental Batch Loading & CDC Ingestion**
2. **Late-Arriving Records & Out-Of-Order Events**
3. **High-Volume Data Lake Batch Load (PySpark / BigQuery)**
4. **High-Throughput Streaming & Message Spikes (Pub/Sub / Cloud Functions)**
5. **Chaos & Resilience Testing (Poison Payloads & DLQ Routing)**

---

## 1. Incremental Load Testing

### Concept
An incremental load updates only the delta (new inserts and updates) since the last execution watermark without scanning or rewriting the entire historical dataset.

### Test 1.1: Incremental CDC via Datastream (SCD Type 1 & Type 2)
1. **Baseline State**: Ensure initial customer and account rows are present.
2. **Execute Delta Mutation**: Inject updates and new records into Cloud SQL:
   ```python
   # scripts/test_incremental_cdc.py
   import pg8000.native
   import time

   conn = pg8000.native.Connection('postgres', host='<CLOUD_SQL_IP>', password='<PASSWORD>', database='banking_oltp')

   # 1. Insert brand new customer
   conn.run("INSERT INTO public.customers (customer_id, full_name, risk_tier, kyc_status) VALUES ('CUST-INC-01', 'Alice Green', 'LOW', 'VERIFIED');")

   # 2. Mutate existing customer (triggering SCD Type 2 expiry and versioning)
   conn.run("UPDATE public.customers SET risk_tier = 'HIGH', customer_segment = 'WEALTH' WHERE customer_id = 'CUST-001';")

   # 3. Update account balance (triggering SCD Type 1 update)
   conn.run("UPDATE public.accounts SET balance = balance + 5000.00 WHERE account_id = 'ACC-001';")
   conn.close()
   print("Mutations committed to Cloud SQL OLTP.")
   ```
3. **Verify Near-Real-Time Delta in BigQuery**:
   Wait 5–10 seconds for Datastream WAL replication, then run:
   ```sql
   -- Verify CDC captured both events
   SELECT customer_id, risk_tier, _metadata_change_type, _metadata_timestamp
   FROM `bank_raw_public.customers`
   WHERE customer_id IN ('CUST-INC-01', 'CUST-001')
   ORDER BY _metadata_timestamp DESC;
   ```
4. **Verify SCD Type 2 History Creation**:
   Execute the Silver merge procedure and assert that `CUST-001` now has two rows (one expired with `is_current = FALSE`, one active with `is_current = TRUE`):
   ```sql
   CALL `bank_dwh.sp_apply_scd2_customers`();

   SELECT customer_id, risk_tier, valid_from, valid_to, is_current
   FROM `bank_dwh.dim_customers_scd2`
   WHERE customer_id = 'CUST-001'
   ORDER BY valid_from ASC;
   ```

---

## 2. Late-Arriving Records & Out-Of-Order Testing

### Concept
Events occurring at time $T_0$ arrive at the system at time $T_0 + \Delta$ (hours or days later) due to network disconnects, mobile offline transactions, or payment switch batch delays.

### Test 2.1: Late-Arriving Streaming Transactions in BigQuery Serving Layer
1. **Inject a Transaction Backdated by 36 Hours**:
   ```python
   # scripts/test_late_arriving_stream.py
   import requests
   from datetime import datetime, timezone, timedelta

   INGESTOR_URL = "https://bank-transaction-ingestor-tlmwqfn6pq-uc.a.run.app"
   late_time = (datetime.now(timezone.utc) - timedelta(hours=36)).isoformat()

   payload = {
       "transaction_id": "TX-LATE-36H-999",
       "account_id": "ACC-001",
       "customer_id": "CUST-001",
       "amount": 250.75,
       "currency": "USD",
       "transaction_type": "PURCHASE",
       "transaction_timestamp": late_time,
       "channel": "MOBILE_OFFLINE"
   }

   resp = requests.post(INGESTOR_URL, json=payload)
   print("Ingestion response:", resp.status_code, resp.json())
   ```
2. **Verify Lookback Window Capture**:
   Query the unified Lambda serving view in BigQuery:
   ```sql
   SELECT transaction_id, transaction_timestamp, source_layer
   FROM `bank_marts.v_lambda_unified_transactions`
   WHERE transaction_id = 'TX-LATE-36H-999';
   ```
   *Expected Result*: Even though the transaction occurred 36 hours ago, it appears immediately in the view because `v_lambda_unified_transactions` scans `ingestion_timestamp >= CURRENT_TIMESTAMP() - INTERVAL 48 HOUR`.

### Test 2.2: Reconciling Late Stream Records with Subsequent Batch Dumps
1. After the late streaming record arrives, upload an EOD reconciliation batch file that includes the identical transaction ID `TX-LATE-36H-999` with status `SETTLED`.
2. Query `v_lambda_unified_transactions`:
   *Expected Result*: The `rn = 1` deduplication logic automatically prioritizes `layer_priority = 1 (BATCH)` over `layer_priority = 2 (SPEED)`, replacing the preliminary streaming record with the finalized ledger entry.

---

## 3. High-Volume Batch Data Testing (PySpark on Dataproc)

### Concept
Stress-test the end-of-day reconciliation and AML pipelines with hundreds of thousands or millions of records to evaluate Dataproc autoscaling and memory stability.

### Test 3.1: Synthetic Batch Generator (1 Million Records)
Use a multi-threaded Python generator to create a compressed `.csv.gz` payload and companion `.ctl` file:

```python
# scripts/generate_high_volume_batch.py
import gzip
import hashlib
import uuid
import random
from datetime import datetime

NUM_RECORDS = 500_000 # Scale up to 2,000,000+
filename = f"core_tx_stress_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.csv.gz"
ctl_name = filename.replace(".csv.gz", ".ctl")

print(f"Generating {NUM_RECORDS} synthetic banking transactions...")

hasher = hashlib.md5()
with gzip.open(filename, "wb") as gz:
    header = b"transaction_id,account_id,customer_id,amount,currency,transaction_type,status,transaction_timestamp\n"
    gz.write(header)
    hasher.update(header)
    
    for i in range(NUM_RECORDS):
        tx_id = f"TX-STRESS-{i:08d}"
        acc_id = f"ACC-{random.randint(1000, 9999)}"
        cust_id = f"CUST-{random.randint(100, 999)}"
        amt = round(random.uniform(5.0, 15000.0), 2)
        ttype = random.choice(["TRANSFER", "PURCHASE", "ATM_WITHDRAWAL", "DEPOSIT"])
        status = "COMPLETED"
        ts = "2026-11-18 10:00:00"
        
        line = f"{tx_id},{acc_id},{cust_id},{amt},USD,{ttype},{status},{ts}\n".encode("utf-8")
        gz.write(line)
        hasher.update(line)

md5_checksum = hasher.hexdigest()

with open(ctl_name, "w") as ctl:
    ctl.write(f"FILE_NAME={filename}\n")
    ctl.write(f"RECORD_COUNT={NUM_RECORDS}\n")
    ctl.write(f"COMPRESSED_MD5={md5_checksum}\n")
    ctl.write("SOURCE_SYSTEM=CORE_BANKING_STRESS_TEST\n")

print(f"Created {filename} and {ctl_name} (MD5: {md5_checksum})")
```

### Test 3.2: Execution & Monitoring
1. Upload both files to the landing bucket:
   ```bash
   gcloud storage cp core_tx_stress_* gs://<project_id>-landing-dev/
   ```
2. **Observe Eventarc Trigger**:
   Monitor Cloud Function execution logs:
   ```bash
   gcloud logging read "resource.labels.service_name=bank-gcs-batch-reconciler" --limit=20
   ```
3. **Submit PySpark EOD Job on Dataproc**:
   ```bash
   gcloud dataproc jobs submit pyspark gs://<project_id>-lake-artifacts-dev/pyspark/jobs/eod_ledger_reconciliation.py \
     --cluster=bank-dataproc-cluster-dev \
     --region=us-central1 \
     --properties="spark.executor.memory=4g,spark.dynamicAllocation.enabled=true"
   ```
4. **Evaluate Metrics**:
   - Verify that the Autoscaling Policy (`dataproc-high-volume-asp-dev`) scales workers up (using Spot VMs) to handle load.
   - Inspect job duration and partition skew in the Spark Web UI.

---

## 4. High-Throughput Streaming & Message Spike Testing (Pub/Sub & Ingestor)

### Concept
Simulate peak banking loads (e.g., Black Friday or morning market open) by pushing thousands of concurrent HTTP requests and Pub/Sub messages to test Cloud Functions auto-concurrency and Pub/Sub backlog scaling.

### Test 4.1: Asynchronous Concurrency Load Generator
Use Python `asyncio` and `aiohttp` to blast the Cloud Function endpoint:

```python
# scripts/stress_test_streaming_load.py
import asyncio
import aiohttp
import time
import uuid
import random

ENDPOINT = "https://bank-transaction-ingestor-tlmwqfn6pq-uc.a.run.app"
TOTAL_REQUESTS = 10_000
CONCURRENCY = 100

async def send_tx(session, sem, idx):
    async with sem:
        payload = {
            "transaction_id": f"TX-PEAK-{uuid.uuid4()}",
            "account_id": f"ACC-{random.randint(1000, 9999)}",
            "customer_id": f"CUST-{random.randint(100, 999)}",
            "amount": round(random.uniform(1.0, 2500.0), 2),
            "currency": "USD",
            "transaction_type": "PURCHASE",
            "channel": "POS_ONLINE"
        }
        try:
            async with session.post(ENDPOINT, json=payload, timeout=10) as resp:
                return resp.status
        except Exception:
            return 500

async def run_load():
    sem = asyncio.Semaphore(CONCURRENCY)
    print(f"Blasting {TOTAL_REQUESTS} transactions with {CONCURRENCY} concurrent workers...")
    start = time.time()
    
    async with aiohttp.ClientSession() as session:
        tasks = [send_tx(session, sem, i) for i in range(TOTAL_REQUESTS)]
        results = await asyncio.gather(*tasks)
        
    duration = time.time() - start
    success_count = sum(1 for r in results if r == 200 or r == 202)
    rps = round(TOTAL_REQUESTS / duration, 2)
    
    print(f"\n--- LOAD TEST RESULTS ---")
    print(f"Total Requests: {TOTAL_REQUESTS}")
    print(f"Successful:     {success_count} ({round(success_count/TOTAL_REQUESTS*100, 2)}%)")
    print(f"Duration:       {round(duration, 2)} seconds")
    print(f"Throughput:     {rps} Requests/sec")

if __name__ == "__main__":
    asyncio.run(run_load())
```

### Test 4.2: Pub/Sub Backlog & Quota Monitoring
1. Monitor Cloud Run concurrency and Pub/Sub delivery rates in Cloud Monitoring:
   ```bash
   gcloud monitoring dashboards list
   ```
2. Inspect undelivered message backlog on subscriptions:
   ```bash
   gcloud pubsub subscriptions describe bank-transactions-raw-sub-dev --format="value(numUndeliveredMessages)"
   ```
   *Expected Behavior*: Backlog spikes during the blast, then rapidly drains to 0 as consumers process the stream.

---

## 5. Chaos & Resilience Testing (Poison Payloads & DLQ)

### Test 5.1: Poison Message Injection
Send corrupt, truncated, or unauthenticated payloads to ensure that bad data never crashes the streaming pipeline and routes cleanly into the Dead Letter Queue:

```python
# scripts/test_chaos_dlq.py
import requests

ENDPOINT = "https://bank-transaction-ingestor-tlmwqfn6pq-uc.a.run.app"

poison_cases = [
    {"name": "Missing Required Fields", "payload": {"foo": "bar"}},
    {"name": "Negative Transaction Amount", "payload": {"transaction_id": "TX-ERR-1", "amount": -500.00}},
    {"name": "Malformed JSON Syntax", "raw_data": b"{'unclosed_json': true,"},
    {"name": "SQL Injection Attempt", "payload": {"transaction_id": "TX-SQLI'; DROP TABLE users;--", "amount": 100.00}}
]

for case in poison_cases:
    print(f"Testing chaos case: {case['name']}")
    if "raw_data" in case:
        resp = requests.post(ENDPOINT, data=case["raw_data"], headers={"Content-Type": "application/json"})
    else:
        resp = requests.post(ENDPOINT, json=case["payload"])
    print(f"  Response Code: {resp.status_code}")
```

### Test 5.2: Verify DLQ Quarantine
1. Verify that `bank-dlq-remediator` catches the failed messages:
   ```bash
   gcloud logging read "resource.labels.service_name=bank-dlq-remediator" --limit=10
   ```
2. Verify quarantine storage in GCS:
   ```bash
   gcloud storage ls gs://<project_id>-lake-bronze-dev/quarantine/
   ```
   *Expected Result*: Rejected transactions are serialized into `.json` error receipts with reason codes (e.g., `SCHEMA_VALIDATION_FAILURE`) ready for replay after upstream bug fixes.
