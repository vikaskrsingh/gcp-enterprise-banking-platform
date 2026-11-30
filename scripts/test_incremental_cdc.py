#!/usr/bin/env python3
"""
Test 1.1: Incremental CDC via Datastream (SCD Type 1 & Type 2)
Usage:
    python scripts/test_incremental_cdc.py [--host <CLOUD_SQL_IP>] [--password <DB_PASSWORD>]

Description:
    Injects incremental changes into Cloud SQL PostgreSQL:
    1. Inserts a brand new customer (new record insertion).
    2. Updates an existing customer's risk_tier (triggering SCD Type 2 history versioning).
    3. Updates an account balance (triggering SCD Type 1 in-place update).
    Validates subsequent replication in BigQuery `bank_raw_public`.
"""

import sys
import os
import argparse
import time
import subprocess

try:
    import pg8000.native
except ImportError:
    print("Error: pg8000 library not found. Install via: pip install pg8000")
    sys.exit(1)

PROJECT_ID = "uplifted-logic-425918-a7"
DEFAULT_DB = "core_banking"
DEFAULT_USER = "postgres"


def get_cloud_sql_ip(project_id):
    """Retrieves Cloud SQL public IP via gcloud CLI if not provided."""
    try:
        cmd = f"gcloud sql instances describe bank-oltp-postgres-dev --project={project_id} --format=\"value(ipAddresses[0].ipAddress)\""
        res = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        return res.stdout.strip()
    except Exception:
        return None


def main():
    parser = argparse.ArgumentParser(description="Test Incremental CDC and SCD tracking.")
    parser.add_argument("--host", default=None, help="Cloud SQL Public IP")
    parser.add_argument("--password", default="DevPassword123!", help="PostgreSQL postgres password")
    args = parser.parse_args()

    host = args.host or get_cloud_sql_ip(PROJECT_ID)
    if not host:
        print("[ERROR] Cloud SQL public IP could not be resolved. Please specify --host.")
        sys.exit(1)

    print(f"Connecting to Cloud SQL PostgreSQL at {host}...")
    try:
        conn = pg8000.native.Connection(
            user=DEFAULT_USER,
            password=args.password,
            host=host,
            database=DEFAULT_DB,
            timeout=10,
        )
    except Exception as e:
        print(f"[ERROR] Failed to connect to PostgreSQL: {e}")
        sys.exit(1)

    timestamp_suffix = int(time.time())
    new_cust_id = f"CUST-INC-{timestamp_suffix % 10000}"
    existing_cust_id = "CUST-001"
    existing_acc_id = "ACC-001"

    print("\n--- STEP 1: Inserting new customer ---")
    conn.run(
        f"INSERT INTO public.customers (customer_id, kyc_status, customer_segment, country_of_residence, risk_tier) "
        f"VALUES ('{new_cust_id}', 'VERIFIED', 'RETAIL', 'USA', 'LOW') "
        f"ON CONFLICT (customer_id) DO UPDATE SET risk_tier = 'LOW';"
    )
    print(f"[SUCCESS] Inserted new customer: {new_cust_id}")

    print("\n--- STEP 2: Updating existing customer (SCD Type 2 trigger) ---")
    conn.run(
        f"UPDATE public.customers "
        f"SET risk_tier = 'HIGH', customer_segment = 'WEALTH' "
        f"WHERE customer_id = '{existing_cust_id}';"
    )
    print(f"[SUCCESS] Updated {existing_cust_id} to HIGH risk & WEALTH segment.")

    print("\n--- STEP 3: Updating existing account balance (SCD Type 1 trigger) ---")
    conn.run(
        f"UPDATE public.accounts "
        f"SET current_balance = current_balance + 5000.00 "
        f"WHERE account_id = '{existing_acc_id}';"
    )
    print(f"[SUCCESS] Incremented current_balance on account {existing_acc_id} by +$5,000.00.")

    conn.close()

    print("\n=======================================================")
    print(" CDC MUTATIONS COMMITTED TO CLOUD SQL OLTP")
    print("=======================================================")
    print("Next validation steps:")
    print("1. Wait ~5-10 seconds for Google Datastream WAL replication.")
    print("2. Run the following BigQuery query to verify CDC arrival:")
    print(f"   SELECT customer_id, risk_tier, _metadata_change_type, _metadata_timestamp")
    print(f"   FROM `{PROJECT_ID}.bank_raw_public.customers`")
    print(f"   WHERE customer_id IN ('{new_cust_id}', '{existing_cust_id}')")
    print(f"   ORDER BY _metadata_timestamp DESC;")
    print("3. Execute SCD Type 2 stored procedure in BigQuery:")
    print(f"   CALL `{PROJECT_ID}.bank_dwh_dev.sp_apply_scd2_customers`();")


if __name__ == "__main__":
    main()
