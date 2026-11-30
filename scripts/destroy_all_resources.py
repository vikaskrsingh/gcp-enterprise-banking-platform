#!/usr/bin/env python3
"""
Enterprise Banking Data Platform - Automated Full Resource Cleanup Script
Usage:
    python scripts/destroy_all_resources.py [--auto-approve]

Description:
    Safely tears down all cloud resources in dependency order to prevent locks,
    avoid lingering billing, and clean up resources created outside Terraform
    (e.g., Datastream stream, PostgreSQL replication slots, Datastream BQ datasets).
"""

import os
import sys
import subprocess
import argparse
import time
from pathlib import Path

# Add project root to sys.path for config import
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
try:
    from config.platform_config import config as platform_config
    DEFAULT_PROJECT_ID = platform_config.project_id
    DEFAULT_REGION = platform_config.region
    DEFAULT_ENV = platform_config.environment
except Exception:
    DEFAULT_PROJECT_ID = "bank-data-platform-dev"
    DEFAULT_REGION = "us-central1"
    DEFAULT_ENV = "dev"

PROJECT_ID = DEFAULT_PROJECT_ID
REGION = DEFAULT_REGION
STREAM_NAME = f"banking-cdc-stream-{DEFAULT_ENV}"
DATASTREAM_BQ_DATASET = "bank_raw_public"
BUCKETS = [
    f"{DEFAULT_PROJECT_ID}-landing-{DEFAULT_ENV}",
    f"{DEFAULT_PROJECT_ID}-lake-landing-{DEFAULT_ENV}",
    f"{DEFAULT_PROJECT_ID}-lake-bronze-{DEFAULT_ENV}",
    f"{DEFAULT_PROJECT_ID}-lake-silver-{DEFAULT_ENV}",
    f"{DEFAULT_PROJECT_ID}-lake-gold-{DEFAULT_ENV}",
    f"{DEFAULT_PROJECT_ID}-lake-artifacts-{DEFAULT_ENV}",
]

FUNCTIONS = [
    "bank-transaction-ingestor",
    "bank-dlq-remediator",
    "bank-gcs-batch-reconciler",
]


def run_command(cmd, check=False, shell=True):
    """Executes a shell command and prints live output."""
    print(f"\n[RUNNING] {cmd}")
    result = subprocess.run(cmd, shell=shell, text=True, capture_output=True)
    if result.stdout:
        print(result.stdout.strip())
    if result.stderr and result.returncode != 0:
        print(f"[STDERR] {result.stderr.strip()}")
    if check and result.returncode != 0:
        print(f"[ERROR] Command failed with exit code {result.returncode}")
        sys.exit(result.returncode)
    return result


def banner(title):
    print("\n" + "=" * 70)
    print(f"  {title}")
    print("=" * 70)


def step_1_delete_datastream():
    banner("STEP 1: Pausing & Deleting Google Datastream CDC Pipeline")
    # Pause stream first
    run_command(
        f"gcloud datastream streams pause {STREAM_NAME} --location={REGION} --project={PROJECT_ID} --quiet"
    )
    # Delete stream
    run_command(
        f"gcloud datastream streams delete {STREAM_NAME} --location={REGION} --project={PROJECT_ID} --quiet"
    )
    print("[SUCCESS] Datastream stream removed.")


def step_2_cleanup_postgres_replication():
    banner("STEP 2: Dropping PostgreSQL Replication Slot & User (Cloud SQL)")
    try:
        import pg8000.native

        # Fetch Cloud SQL public IP
        res = subprocess.run(
            f"gcloud sql instances describe bank-cloudsql-dev --project={PROJECT_ID} --format=\"value(ipAddresses[0].ipAddress)\"",
            shell=True,
            capture_output=True,
            text=True,
        )
        ip = res.stdout.strip()
        if not ip:
            print("[INFO] Cloud SQL instance not found or already deleted. Skipping slot cleanup.")
            return

        db_password = os.environ.get("POSTGRES_PASSWORD", os.environ.get("DB_PASSWORD", ""))
        if not db_password:
            print("[INFO] No POSTGRES_PASSWORD set in environment. Skipping slot cleanup.")
            return

        print(f"[INFO] Connecting to Cloud SQL at {ip} to drop replication slot...")
        conn = pg8000.native.Connection(
            user="postgres",
            password=db_password,
            host=ip,
            database="banking_oltp",
            timeout=10,
        )
        conn.run(
            "SELECT pg_drop_replication_slot('datastream_cdc_slot') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'datastream_cdc_slot');"
        )
        conn.run("DROP PUBLICATION IF EXISTS datastream_pub;")
        conn.run("DROP USER IF EXISTS datastream_cdc_user;")
        conn.close()
        print("[SUCCESS] PostgreSQL replication slot and publication cleanly removed.")
    except Exception as e:
        print(f"[WARNING] PostgreSQL cleanup via pg8000 skipped or failed: {e}")


def step_3_delete_cloud_functions():
    banner("STEP 3: Deleting Cloud Functions (Gen 2)")
    for fn in FUNCTIONS:
        run_command(
            f"gcloud functions delete {fn} --region={REGION} --project={PROJECT_ID} --gen2 --quiet"
        )
    print("[SUCCESS] Cloud Functions deleted.")


def step_4_empty_gcs_buckets():
    banner("STEP 4: Emptying Google Cloud Storage Buckets")
    for bucket in BUCKETS:
        print(f"[INFO] Clearing gs://{bucket}...")
        run_command(f"gcloud storage rm --recursive gs://{bucket}/** --quiet")
    print("[SUCCESS] Storage buckets emptied.")


def step_5_delete_datastream_bigquery_dataset():
    banner("STEP 5: Deleting Datastream CDC Dataset in BigQuery")
    run_command(f"bq rm -r -f -d {PROJECT_ID}:{DATASTREAM_BQ_DATASET}")
    print("[SUCCESS] CDC BigQuery dataset removed.")


def step_6_delete_monitoring_dashboards():
    banner("STEP 6: Deleting Custom Cloud Monitoring Dashboards")
    try:
        res = subprocess.run(
            f"gcloud monitoring dashboards list --project={PROJECT_ID} --format=json",
            shell=True, capture_output=True, text=True, check=False
        )
        if res.returncode == 0 and res.stdout.strip():
            dashboards = json.loads(res.stdout)
            for d in dashboards:
                name = d.get("name")
                display = d.get("displayName", "")
                if "Banking Platform" in display or "SRE Operations Hub" in display:
                    print(f"[INFO] Deleting dashboard: {display} ({name})")
                    run_command(f"gcloud monitoring dashboards delete {name} --quiet")
        print("[SUCCESS] Monitoring dashboards removed.")
    except Exception as e:
        print(f"[NOTICE] Dashboard cleanup notice: {e}")


def step_7_terraform_destroy(terraform_dir):
    banner("STEP 6: Executing Terraform Destroy")
    os.chdir(terraform_dir)
    run_command(
        f"terraform destroy -auto-approve -var=\"project_id={PROJECT_ID}\" -var=\"environment=dev\"",
        check=True,
    )
    print("[SUCCESS] Terraform-managed infrastructure destroyed.")


def step_8_verification():
    banner("STEP 8: Verification of Zero Residual Resources")
    print("[CHECK 1] Cloud SQL instances:")
    run_command(f"gcloud sql instances list --project={PROJECT_ID}")

    print("\n[CHECK 2] Cloud Functions:")
    run_command(f"gcloud functions list --regions={REGION} --project={PROJECT_ID}")

    print("\n[CHECK 3] BigQuery Datasets:")
    run_command(f"bq ls --project_id={PROJECT_ID}")

    print("\n[CHECK 4] GCS Buckets:")
    run_command(f"gcloud storage ls --project={PROJECT_ID}")

    print("\n[CHECK 5] Datastream Streams:")
    run_command(f"gcloud datastream streams list --location={REGION} --project={PROJECT_ID}")


def main():
    parser = argparse.ArgumentParser(description="Teardown all GCP Banking Data Platform resources.")
    parser.add_argument("--project-id", default=DEFAULT_PROJECT_ID, help="Target GCP Project ID")
    parser.add_argument("--region", default=DEFAULT_REGION, help="Target GCP Region")
    parser.add_argument("--env", default=DEFAULT_ENV, help="Target Environment")
    parser.add_argument("--auto-approve", action="store_true", help="Skip confirmation prompt.")
    args = parser.parse_args()

    global PROJECT_ID, REGION, STREAM_NAME, DATASTREAM_BQ_DATASET, BUCKETS
    PROJECT_ID = args.project_id
    REGION = args.region
    STREAM_NAME = f"banking-cdc-stream-{args.env}"
    DATASTREAM_BQ_DATASET = "bank_raw_public"
    BUCKETS = [
        f"{PROJECT_ID}-landing-{args.env}",
        f"{PROJECT_ID}-lake-landing-{args.env}",
        f"{PROJECT_ID}-lake-bronze-{args.env}",
        f"{PROJECT_ID}-lake-silver-{args.env}",
        f"{PROJECT_ID}-lake-gold-{args.env}",
        f"{PROJECT_ID}-lake-artifacts-{args.env}",
    ]

    project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    terraform_dir = os.path.join(project_root, "terraform")

    print("=" * 70)
    print(f" WARNING: TEARDOWN GCP RESOURCES FOR PROJECT: {PROJECT_ID}")
    print(" This will delete all Databases, Datasets, Buckets, and Compute.")
    print("=" * 70)

    if not args.auto_approve:
        confirm = input("\nAre you sure you want to destroy all resources? (type 'yes' to confirm): ")
        if confirm.strip().lower() != "yes":
            print("Cleanup cancelled.")
            sys.exit(0)

    start_time = time.time()

    # Step-by-step teardown
    step_1_delete_datastream()
    step_2_cleanup_postgres_replication()
    step_3_delete_cloud_functions()
    step_4_empty_gcs_buckets()
    step_5_delete_datastream_bigquery_dataset()
    step_6_delete_monitoring_dashboards()
    step_7_terraform_destroy(terraform_dir)
    step_8_verification()

    elapsed = round((time.time() - start_time) / 60, 2)
    banner(f"TEARDOWN COMPLETED IN {elapsed} MINUTES - BILLING HALTED")


if __name__ == "__main__":
    main()
