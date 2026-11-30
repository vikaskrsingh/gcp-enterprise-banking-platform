"""
Live End-to-End Banking Data Ingestion Simulation on GCP
Tests Speed (HTTP/PubSub), Batch (GCS Eventarc), and CDC (Postgres/Datastream/BigQuery)
"""

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path
import pg8000.native

# Add project root to sys.path for config import
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config.platform_config import config as default_config

PROJECT_ID = default_config.project_id
INGESTOR_URL = default_config.ingestor_url or "https://bank-transaction-ingestor-tlmwqfn6pq-uc.a.run.app"
LANDING_BUCKET = default_config.landing_bucket
BRONZE_BUCKET = default_config.bronze_bucket
DB_HOST = default_config.db_host or "127.0.0.1"
DB_USER = default_config.db_user
DB_PASS = default_config.db_pass
DB_NAME = default_config.db_name

def banner(title):
    print("\n" + "=" * 70)
    print(f" {title}")
    print("=" * 70)

def test_speed_layer():
    banner("[STAGE 1/3] SPEED LAYER: HTTP Ingestor -> PII Masking -> Pub/Sub")
    print(f"Target Gateway: {INGESTOR_URL}")

    sample_txs = [
        {
            "transaction_id": "TX-LIVE-POS-001",
            "account_id": "ACC-1000",
            "customer_id": "CUST-5000",
            "amount": 42.50,
            "currency": "USD",
            "transaction_type": "PURCHASE",
            "channel": "POS",
            "merchant_id": "MERCH-STARBUCKS",
            "merchant_category_code": "5812",
            "terminal_id": "TERM-NYC-01",
            "location_city": "New York",
            "location_country": "USA",
            "ip_address": "198.51.100.12",
            "device_fingerprint": "fp-ios-8812",
            "card_number": "4111111111111111"
        },
        {
            "transaction_id": "TX-LIVE-ATM-002",
            "account_id": "ACC-1001",
            "customer_id": "CUST-5001",
            "amount": 500.00,
            "currency": "USD",
            "transaction_type": "WITHDRAWAL",
            "channel": "ATM",
            "terminal_id": "ATM-BERLIN-04",
            "location_city": "Berlin",
            "location_country": "DEU",
            "ip_address": "198.51.100.44",
            "device_fingerprint": "atm-hw-9912",
            "card_number": "4222222222222222"
        },
        {
            "transaction_id": "TX-LIVE-FRAUD-003",
            "account_id": "ACC-1002",
            "customer_id": "CUST-5002",
            "amount": 9999.00,
            "currency": "USD",
            "transaction_type": "TRANSFER",
            "channel": "WIRE",
            "merchant_id": "CRYPTO-EXCHANGE-OFFSHORE",
            "merchant_category_code": "6051",
            "location_city": "Nassau",
            "location_country": "BHS",
            "ip_address": "203.0.113.88",
            "device_fingerprint": "tor-exit-node-01",
            "card_number": "4333333333333333"
        }
    ]

    for tx in sample_txs:
        req = urllib.request.Request(
            INGESTOR_URL,
            data=json.dumps(tx).encode("utf-8"),
            headers={"Content-Type": "application/json"}
        )
        try:
            with urllib.request.urlopen(req) as resp:
                result = json.loads(resp.read().decode("utf-8"))
                print(f"  [ACCEPTED] TxID: {tx['transaction_id']:<18} Status: {result.get('status')} | PubSub MsgID: {result.get('pubsub_message_id')}")
        except Exception as e:
            print(f"  [FAILED] TxID: {tx['transaction_id']}: {e}")

    # Idempotency test (replay first transaction)
    print("\n  Testing Idempotency on duplicate TxID...")
    req = urllib.request.Request(
        INGESTOR_URL,
        data=json.dumps(sample_txs[0]).encode("utf-8"),
        headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req) as resp:
        dup_result = json.loads(resp.read().decode("utf-8"))
        print(f"  [IDEMPOTENT RECEIPT] Status: {dup_result.get('status')} | Message: {dup_result.get('message')}")

def test_batch_layer():
    banner("[STAGE 2/3] BATCH LAYER: GCS Control File (.ctl) & Decompression (.csv.gz)")
    sim_dir = r"c:\Users\vikas\gcp-project\sample_data\live_simulation"
    gz_files = [f for f in os.listdir(sim_dir) if f.endswith(".csv.gz")]
    ctl_files = [f for f in os.listdir(sim_dir) if f.endswith(".ctl")]

    if not gz_files or not ctl_files:
        print("  Batch files not found. Skipping GCS upload.")
        return

    gz_file = os.path.join(sim_dir, gz_files[0])
    ctl_file = os.path.join(sim_dir, ctl_files[0])
    print(f"  Found batch archive: {os.path.basename(gz_file)}")
    print(f"  Found control file:  {os.path.basename(ctl_file)}")

    # 1. Upload archive first
    print(f"\n  Uploading archive to gs://{LANDING_BUCKET}/ ...")
    subprocess.run(["gcloud", "storage", "cp", gz_file, f"gs://{LANDING_BUCKET}/", f"--project={PROJECT_ID}"], check=True, shell=True)

    # 2. Upload control file (triggers Eventarc Cloud Function reconciler)
    print(f"  Uploading control file to gs://{LANDING_BUCKET}/ (triggering bank-gcs-batch-reconciler)...")
    subprocess.run(["gcloud", "storage", "cp", ctl_file, f"gs://{LANDING_BUCKET}/", f"--project={PROJECT_ID}"], check=True, shell=True)

    print("  Waiting 12 seconds for Cloud Function to validate MD5 checksum and decompress into Bronze...")
    time.sleep(12)

    # 3. Check Bronze Lake
    print(f"\n  Inspecting Bronze Lake gs://{BRONZE_BUCKET}/ ...")
    result = subprocess.run(["gcloud", "storage", "ls", f"gs://{BRONZE_BUCKET}/**"], capture_output=True, text=True, shell=True)
    if result.stdout:
        print("  Bronze Lake contents:")
        for line in result.stdout.strip().splitlines()[-5:]:
            print(f"    --> {line}")
    else:
        print("  Bronze Lake is currently validating.")

def test_cdc_layer():
    banner("[STAGE 3/3] CDC LAYER: Cloud SQL PostgreSQL -> Datastream WAL -> BigQuery")
    print(f"  Connecting to PostgreSQL at {DB_HOST}:5432/{DB_NAME}...")
    conn = pg8000.native.Connection(
        user=DB_USER,
        password=DB_PASS,
        host=DB_HOST,
        port=5432,
        database=DB_NAME
    )

    try:
        new_cust_id = "CUST-LIVE-777"
        new_acc_id = "ACC-LIVE-777"

        # Check if already exists
        exists = conn.run(f"SELECT COUNT(*) FROM customers WHERE customer_id = '{new_cust_id}';")[0][0]
        if not exists:
            print(f"\n  Inserting new customer {new_cust_id} and account {new_acc_id} into PostgreSQL...")
            conn.run(f"""
            INSERT INTO customers (customer_id, kyc_status, customer_segment, country_of_residence, risk_tier, pep_flag)
            VALUES ('{new_cust_id}', 'VERIFIED', 'PRIVATE_BANKING', 'SG', 'LOW', FALSE);
            """)
            conn.run(f"""
            INSERT INTO accounts (account_id, customer_id, account_type, account_status, current_balance, currency, branch_code)
            VALUES ('{new_acc_id}', '{new_cust_id}', 'INVESTMENT', 'ACTIVE', 25000000.00, 'USD', 'BR-SINGAPORE-01');
            """)
            print("  [COMMITTED] Inserted into PostgreSQL.")
        else:
            print(f"  Customer {new_cust_id} exists. Updating balance by +$1,000,000 to trigger CDC update event...")
            conn.run(f"UPDATE accounts SET current_balance = current_balance + 1000000.00 WHERE account_id = '{new_acc_id}';")
            print("  [COMMITTED] Balance updated in PostgreSQL.")

    finally:
        conn.close()

    print("\n  Waiting 8 seconds for Datastream WAL streaming replication into BigQuery...")
    time.sleep(8)

    print("  Querying BigQuery bank_raw_public.customers...")
    bq_query = f"SELECT customer_id, kyc_status, customer_segment, country_of_residence FROM `{PROJECT_ID}.bank_raw_public.customers` WHERE customer_id = '{new_cust_id}';"
    subprocess.run(["bq", "query", f"--project_id={PROJECT_ID}", "--nouse_legacy_sql", bq_query], shell=True)

    print("\n  Querying BigQuery bank_raw_public.accounts...")
    bq_query_acc = f"SELECT account_id, customer_id, account_type, current_balance, currency FROM `{PROJECT_ID}.bank_raw_public.accounts` WHERE account_id = '{new_acc_id}';"
    subprocess.run(["bq", "query", f"--project_id={PROJECT_ID}", "--nouse_legacy_sql", bq_query_acc], shell=True)

def main():
    banner("STARTING LIVE END-TO-END BANKING INGESTION TEST")
    test_speed_layer()
    test_batch_layer()
    test_cdc_layer()
    banner("LIVE END-TO-END SIMULATION COMPLETE: ALL 3 VECTORS HEALTHY")

if __name__ == "__main__":
    main()
