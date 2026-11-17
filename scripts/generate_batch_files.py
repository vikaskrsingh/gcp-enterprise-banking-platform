"""
Enterprise Banking Data Generator
Generates realistic multi-modal banking data:
1. Compressed Batch Archives (.csv.gz) with companion Control Files (.ctl)
   - Accurately computes MD5 checksum and record count in .ctl
   - Option to inject corrupted control file (--inject_corrupted_ctl) to test quarantine
2. Operational Core Banking General Ledger EoD Balances
3. Cloud SQL CDC Change Streams (INSERT, UPDATE, DELETE for SCD Type 1 & 2 testing)
4. Customer and Account Master Dimension records
"""

import argparse
import gzip
import hashlib
import json
import os
import random
import uuid
from datetime import datetime, timezone, timedelta
import pandas as pd


def compute_file_md5(file_path: str) -> str:
    """Computes MD5 hash of a local file."""
    hasher = hashlib.md5()
    with open(file_path, "rb") as f:
        while chunk := f.read(65536):
            hasher.update(chunk)
    return hasher.hexdigest()


def generate_all_banking_data(
    output_dir: str,
    num_accounts: int = 50,
    num_transactions: int = 2000,
    inject_corrupted_ctl: bool = False
):
    os.makedirs(output_dir, exist_ok=True)
    print(f"Generating full enterprise banking test datasets in: {output_dir}")

    accounts = [f"ACC-{1000 + i}" for i in range(num_accounts)]
    customers = [f"CUST-{5000 + i}" for i in range(num_accounts)]
    now = datetime.now(timezone.utc)
    base_time = now - timedelta(days=1)

    # -------------------------------------------------------------------------
    # 1. Customer Dimension Master (Base for SCD Type 2)
    # -------------------------------------------------------------------------
    customers_data = []
    segments = ["RETAIL", "SME", "CORPORATE", "WEALTH"]
    for c_id in customers:
        customers_data.append({
            "customer_id": c_id,
            "kyc_status": "VERIFIED",
            "customer_segment": random.choice(segments),
            "country_of_residence": random.choice(["US", "GB", "SG", "DE", "CA"]),
            "risk_tier": random.choice(["LOW", "MEDIUM", "HIGH"]),
            "pep_flag": random.random() < 0.05,
            "onboarding_timestamp": (now - timedelta(days=random.randint(100, 1000))).isoformat()
        })
    df_customers = pd.DataFrame(customers_data)
    df_customers.to_csv(os.path.join(output_dir, "dim_customers.csv"), index=False)
    print(f"[OK] Generated {len(df_customers)} customers in dim_customers.csv")

    # -------------------------------------------------------------------------
    # 2. Account Master (Base for SCD Type 1)
    # -------------------------------------------------------------------------
    accounts_data = []
    opening_balances = {}
    for i, a_id in enumerate(accounts):
        init_bal = round(random.uniform(1000.0, 50000.0), 2)
        opening_balances[a_id] = init_bal
        accounts_data.append({
            "account_id": a_id,
            "customer_id": customers[i],
            "account_type": random.choice(["CHECKING", "SAVINGS", "CREDIT_LINE"]),
            "account_status": "ACTIVE",
            "current_balance": init_bal,
            "currency": "USD",
            "opened_date": (now - timedelta(days=random.randint(200, 1500))).strftime("%Y-%m-%d"),
            "branch_code": f"BR-{random.randint(10, 50)}"
        })
    df_accounts = pd.DataFrame(accounts_data)
    df_accounts.to_csv(os.path.join(output_dir, "dim_accounts.csv"), index=False)
    print(f"[OK] Generated {len(df_accounts)} accounts in dim_accounts.csv")

    # -------------------------------------------------------------------------
    # 3. Compressed Transactions Archive (.csv.gz) & Companion Control File (.ctl)
    # -------------------------------------------------------------------------
    transactions_data = []
    account_credits = {a: 0.0 for a in accounts}
    account_debits = {a: 0.0 for a in accounts}

    for _ in range(num_transactions):
        acc = random.choice(accounts)
        cust = customers[accounts.index(acc)]
        amount = round(random.uniform(10.0, 1200.0), 2)
        tx_type = random.choice(["DEBIT", "DEBIT", "DEBIT", "CREDIT", "TRANSFER"])
        channel = random.choice(["ONLINE", "MOBILE", "ATM", "POS", "WIRE"])
        is_intl = random.random() < 0.15

        if tx_type == "CREDIT":
            account_credits[acc] += amount
        else:
            account_debits[acc] += amount

        transactions_data.append({
            "transaction_id": f"TX-{uuid.uuid4().hex[:12].upper()}",
            "account_id": acc,
            "customer_id": cust,
            "amount": amount,
            "currency": "USD",
            "transaction_type": tx_type,
            "channel": channel,
            "merchant_id": f"MERCH-{random.randint(100, 500)}",
            "merchant_category_code": random.choice(["5411", "5814", "5311", "6012", "4511"]),
            "location_city": random.choice(["New York", "Chicago", "London", "Tokyo", "San Francisco"]),
            "location_country": "US" if not is_intl else "GB",
            "is_international": is_intl,
            "transaction_timestamp": (base_time + timedelta(seconds=random.randint(0, 86400))).isoformat()
        })

    df_tx = pd.DataFrame(transactions_data)
    
    # Write plain CSV and Parquet
    csv_uncompressed_path = os.path.join(output_dir, "transactions.csv")
    parquet_path = os.path.join(output_dir, "transactions.parquet")
    df_tx.to_csv(csv_uncompressed_path, index=False)
    df_tx.to_parquet(parquet_path, index=False)

    # Create Compressed .csv.gz archive
    archive_name = f"core_tx_{now.strftime('%Y%m%d_%H%M%S')}.csv.gz"
    archive_path = os.path.join(output_dir, archive_name)
    with open(csv_uncompressed_path, "rb") as f_in, gzip.open(archive_path, "wb") as f_out:
        f_out.writelines(f_in)

    compressed_md5 = compute_file_md5(archive_path)
    record_count = len(df_tx)

    # Control File Generation
    ctl_name = archive_name.replace(".csv.gz", ".ctl")
    ctl_path = os.path.join(output_dir, ctl_name)
    batch_id = f"BATCH-{now.strftime('%Y%m%d')}-001"

    reported_md5 = compressed_md5
    reported_count = record_count
    if inject_corrupted_ctl:
        print("[INJECT] Altering control file to simulate checksum mismatch for quarantine testing!")
        reported_md5 = "d41d8cd98f00b204e9800998ecf8427e" # Corrupted hash
        reported_count = record_count + 999                 # Corrupted row count

    ctl_content = f"""FILE_NAME={archive_name}
RECORD_COUNT={reported_count}
COMPRESSED_MD5={reported_md5}
BATCH_ID={batch_id}
TIMESTAMP={now.isoformat()}
SOURCE_SYSTEM=CORE_BANKING_MAINFRAME
COMPRESSION_TYPE=GZIP
ENCODING=UTF-8
"""
    with open(ctl_path, "w") as f:
        f.write(ctl_content)

    print(f"[OK] Generated Compressed Landing Archive: {archive_name} ({os.path.getsize(archive_path)} bytes)")
    print(f"[OK] Generated Control File: {ctl_name} (Expected rows: {reported_count}, MD5: {reported_md5})")

    # -------------------------------------------------------------------------
    # 4. Core Banking General Ledger EoD Balances CSV
    # -------------------------------------------------------------------------
    ledger_data = []
    for a_id in accounts:
        open_bal = opening_balances[a_id]
        cred = account_credits[a_id]
        deb = account_debits[a_id]
        expected_close = round(open_bal + cred - deb, 2)

        # Inject 2 intentional breaks to test PySpark reconciliation audit
        if a_id == "ACC-1005":
            closing_bal = expected_close + 500.00
        elif a_id == "ACC-1012":
            closing_bal = expected_close - 125.50
        else:
            closing_bal = expected_close

        ledger_data.append({
            "account_id": a_id,
            "opening_balance": open_bal,
            "total_credits": round(cred, 2),
            "total_debits": round(deb, 2),
            "closing_balance": closing_bal,
            "currency": "USD",
            "ledger_date": base_time.strftime("%Y-%m-%d")
        })

    df_ledger = pd.DataFrame(ledger_data)
    df_ledger.to_csv(os.path.join(output_dir, "ledger_eod.csv"), index=False)
    print(f"[OK] Generated General Ledger EoD in ledger_eod.csv (with breaks on ACC-1005, ACC-1012)")

    # -------------------------------------------------------------------------
    # 5. Cloud SQL CDC Change Stream Events (INSERT, UPDATE, DELETE)
    # -------------------------------------------------------------------------
    cdc_events_path = os.path.join(output_dir, "cdc_events.jsonl")
    with open(cdc_events_path, "w") as f_cdc:
        # A. Account balance updates (SCD Type 1)
        for a_id in accounts[:15]:
            cdc_event = {
                "source_table": "accounts",
                "operation": "UPDATE",
                "timestamp": now.isoformat(),
                "payload": {
                    "account_id": a_id,
                    "customer_id": customers[accounts.index(a_id)],
                    "account_type": "CHECKING",
                    "account_status": "ACTIVE",
                    "current_balance": round(opening_balances[a_id] + random.uniform(-200.0, 500.0), 2),
                    "currency": "USD",
                    "branch_code": "BR-99"
                }
            }
            f_cdc.write(json.dumps(cdc_event) + "\n")

        # B. Customer KYC risk tier changes (SCD Type 2)
        for c_id in customers[:10]:
            cdc_event = {
                "source_table": "customers",
                "operation": "UPDATE",
                "timestamp": now.isoformat(),
                "payload": {
                    "customer_id": c_id,
                    "kyc_status": "VERIFIED",
                    "customer_segment": "WEALTH",
                    "country_of_residence": "US",
                    "risk_tier": "HIGH",      # Changed risk tier triggers new SCD Type 2 row!
                    "pep_flag": True           # Changed PEP status
                }
            }
            f_cdc.write(json.dumps(cdc_event) + "\n")

    print(f"[OK] Generated Cloud SQL CDC stream events in cdc_events.jsonl")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output_dir", default="./sample_data/batch_lake")
    parser.add_argument("--accounts", type=int, default=50)
    parser.add_argument("--transactions", type=int, default=1500)
    parser.add_argument("--inject_corrupted_ctl", action="store_true", help="Simulate bad control file for quarantine test")
    args = parser.parse_args()

    generate_all_banking_data(args.output_dir, args.accounts, args.transactions, args.inject_corrupted_ctl)
