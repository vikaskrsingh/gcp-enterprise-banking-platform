#!/usr/bin/env python3
"""
Enterprise Banking Data Platform - Master One-Click End-to-End Deployer
Usage:
    python scripts/deploy_all_resources.py [--project-id uplifted-logic-425918-a7] [--region us-central1] [--env dev]

Description:
    Fully automated single-command provisioning of the entire Banking Data Platform:
      Step 1: Terraform Infrastructure as Code (GCS, BigQuery, Pub/Sub, Cloud SQL, Secret Manager, Dataplex, Workflows, Cloud Scheduler)
      Step 2: BigLake Object Storage Connection & IAM binding
      Step 3: All 9 BigQuery SQL Schema Migrations & Stored Procedures
      Step 4: Cloud SQL PostgreSQL Logical Replication & Datastream Bootstrap (CDC)
      Step 5: Datastream Destination BigQuery Dataset (`bank_raw_public`)
      Step 6: Deploy all 3 Cloud Functions Gen 2 (Ingestor, DLQ Remediator, GCS Batch Reconciler)
      Step 7: Upload Dataproc PySpark jobs & artifacts to GCS
      Step 8: Automated Verification & Health Checks (ci_smoke_test.py)
"""

import os
import sys
import subprocess
import argparse
import time

# Add project root to sys.path for config import
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
try:
    from config.platform_config import config as platform_config
    DEFAULT_PROJECT_ID = platform_config.project_id
    DEFAULT_REGION = platform_config.region
    DEFAULT_ENV = platform_config.environment
except Exception:
    DEFAULT_PROJECT_ID = "bank-data-platform-dev"
    DEFAULT_REGION = "us-central1"
    DEFAULT_ENV = "dev"

def banner(title):
    print("\n" + "=" * 80)
    print(f"  {title}")
    print("=" * 80)

def run_command(cmd, check=True, shell=True, env=None):
    """Executes a shell command and displays output live."""
    print(f"\n[RUNNING] {cmd}")
    run_env = os.environ.copy()
    if env:
        run_env.update(env)
    result = subprocess.run(cmd, shell=shell, text=True, env=run_env, capture_output=True)
    if result.stdout:
        print(result.stdout.strip())
    if result.stderr:
        if result.returncode != 0:
            print(f"[STDERR] {result.stderr.strip()}")
        else:
            # Informational stderr from gcloud/terraform
            lines = [l for l in result.stderr.strip().splitlines() if "warning" in l.lower() or "error" in l.lower()]
            if lines:
                print(f"[NOTICE] {lines[0]}")
    if check and result.returncode != 0:
        print(f"\n[FATAL ERROR] Command failed with exit code {result.returncode}")
        sys.exit(result.returncode)
    return result

def step_1_terraform_apply(terraform_dir, project_id, region, environment):
    banner("STEP 1: Deploying Terraform Infrastructure as Code")
    os.chdir(terraform_dir)
    run_command("terraform init")
    run_command(
        f'terraform apply -auto-approve -var="project_id={project_id}" -var="region={region}" -var="environment={environment}"'
    )
    print("[SUCCESS] Core Terraform infrastructure provisioned.")

def step_2_biglake_connection(project_id):
    banner("STEP 2: Configuring BigQuery BigLake External GCS Connection")
    # Check if connection exists
    check_conn = run_command(f"bq show --connection {project_id}.US.biglake-gcs-connection", check=False)
    if check_conn.returncode != 0:
        run_command(
            f"bq mk --connection --location=US --project_id={project_id} --connection_type=CLOUD_RESOURCE biglake-gcs-connection"
        )
    # Grant service account access
    sa_res = run_command(
        f"bq show --format=json --connection {project_id}.US.biglake-gcs-connection",
        check=True
    )
    import json
    conn_data = json.loads(sa_res.stdout)
    sa_email = conn_data.get("cloudResource", {}).get("serviceAccountId")
    if sa_email:
        print(f"[INFO] Granting roles/storage.objectViewer to BigLake SA: {sa_email}")
        run_command(
            f'gcloud projects add-iam-policy-binding {project_id} --member="serviceAccount:{sa_email}" --role="roles/storage.objectViewer" --quiet'
        )
    print("[SUCCESS] BigLake external connection configured.")

def step_3_deploy_bigquery_sql(project_root):
    banner("STEP 3: Deploying BigQuery Lakehouse SQL Migrations & Stored Procedures")
    os.chdir(project_root)
    run_command("python scripts/deploy_bigquery_sql.py")
    print("[SUCCESS] All 9 BigQuery SQL migrations deployed.")

def step_4_setup_datastream_postgres(project_root, project_id):
    banner("STEP 4: Bootstrapping Cloud SQL PostgreSQL CDC & Replication Slots")
    os.chdir(project_root)
    # Ensure bank_raw_public dataset exists for Datastream destination
    run_command(f"bq mk --dataset --location=US {project_id}:bank_raw_public", check=False)
    # Run postgres setup
    run_command("python scripts/setup_datastream_postgres.py")
    print("[SUCCESS] PostgreSQL CDC logical replication slot & publication active.")

def step_5_deploy_cloud_functions(project_root, project_id, region, environment):
    banner("STEP 5: Deploying All 3 Cloud Functions (Gen 2)")
    os.chdir(project_root)

    # 1. Transaction Ingestor (HTTP)
    print("\n---> Deploying 1/3: bank-transaction-ingestor (HTTP Gateway)...")
    run_command(
        f'gcloud functions deploy bank-transaction-ingestor '
        f'--gen2 --runtime=python311 --region={region} --project={project_id} '
        f'--source=cloud_functions/transaction_ingestor '
        f'--entry-point=ingest_transaction --trigger-http --allow-unauthenticated '
        f'--set-env-vars=GCP_PROJECT={project_id},TRANSACTIONS_TOPIC=bank-transactions-raw-{environment},DLQ_TOPIC=bank-transactions-dlq-{environment}'
    )

    # 2. DLQ Remediator (Pub/Sub)
    print("\n---> Deploying 2/3: bank-dlq-remediator (Pub/Sub Trigger)...")
    run_command(
        f'gcloud functions deploy bank-dlq-remediator '
        f'--gen2 --runtime=python311 --region={region} --project={project_id} '
        f'--source=cloud_functions/dlq_remediator '
        f'--entry-point=remediate_dlq_message '
        f'--trigger-topic=bank-transactions-dlq-{environment} '
        f'--set-env-vars=GCP_PROJECT={project_id},QUARANTINE_BUCKET={project_id}-lake-landing-{environment}'
    )

    # 3. GCS Batch Reconciler (Eventarc GCS Finalized)
    print("\n---> Deploying 3/3: bank-gcs-batch-reconciler (Eventarc GCS Trigger)...")
    run_command(
        f'gcloud functions deploy bank-gcs-batch-reconciler '
        f'--gen2 --runtime=python311 --region={region} --project={project_id} '
        f'--source=cloud_functions/gcs_batch_reconciler '
        f'--entry-point=process_landing_file '
        f'--trigger-event-filters=type=google.cloud.storage.object.v1.finalized '
        f'--trigger-event-filters=bucket={project_id}-lake-landing-{environment} '
        f'--service-account=sa-functions-{environment}@{project_id}.iam.gserviceaccount.com '
        f'--set-env-vars=GCP_PROJECT={project_id},BRONZE_BUCKET={project_id}-lake-bronze-{environment}'
    )
    print("[SUCCESS] All 3 Cloud Functions active and listening.")

def step_6_upload_dataproc_artifacts(project_root, project_id, environment):
    banner("STEP 6: Uploading PySpark Jobs to GCS Artifacts Bucket")
    os.chdir(project_root)
    artifacts_bucket = f"gs://{project_id}-lake-artifacts-{environment}"
    run_command(f"gcloud storage cp dataproc/jobs/*.py {artifacts_bucket}/jobs/")
    print("[SUCCESS] PySpark scripts staged in GCS.")

def step_7_deploy_monitoring_and_looker(project_root, project_id, environment):
    banner("STEP 7: Provisioning Cloud Monitoring & Looker BI Dashboards")
    os.chdir(project_root)
    run_command(f"python scripts/deploy_monitoring_dashboard.py --project_id={project_id} --environment={environment}")
    run_command(f"python scripts/generate_looker_studio_links.py --project_id={project_id} --environment={environment}")
    print("[SUCCESS] Operational and Looker BI dashboards active.")

def step_8_run_verification(project_root):
    banner("STEP 8: Executing Automated Smoke Test Verification")
    os.chdir(project_root)
    run_command("python scripts/ci_smoke_test.py")
    print("[SUCCESS] All CI smoke tests passed!")

def main():
    parser = argparse.ArgumentParser(description="One-Click Master Deployer for Banking Data Platform")
    parser.add_argument("--project-id", default=DEFAULT_PROJECT_ID, help="GCP Project ID")
    parser.add_argument("--region", default=DEFAULT_REGION, help="GCP Region")
    parser.add_argument("--env", default=DEFAULT_ENV, help="Environment (dev/prod)")
    args = parser.parse_args()

    project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    terraform_dir = os.path.join(project_root, "terraform")

    start_time = time.time()
    banner(f"STARTING 1-CLICK PLATFORM DEPLOYMENT ON GCP: {args.project_id}")

    # Sequential zero-friction deployment
    step_1_terraform_apply(terraform_dir, args.project_id, args.region, args.env)
    step_2_biglake_connection(args.project_id)
    step_3_deploy_bigquery_sql(project_root)
    step_4_setup_datastream_postgres(project_root, args.project_id)
    step_5_deploy_cloud_functions(project_root, args.project_id, args.region, args.env)
    step_6_upload_dataproc_artifacts(project_root, args.project_id, args.env)
    step_7_deploy_monitoring_and_looker(project_root, args.project_id, args.env)
    step_8_run_verification(project_root)

    total_mins = round((time.time() - start_time) / 60, 2)
    banner(f"ONE-CLICK DEPLOYMENT COMPLETE IN {total_mins} MINUTES! PLATFORM READY!")

if __name__ == "__main__":
    main()
