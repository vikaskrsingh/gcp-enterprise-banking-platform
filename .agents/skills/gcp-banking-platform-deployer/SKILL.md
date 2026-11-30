---
name: gcp-banking-platform-deployer
description: >-
  Use this skill whenever deploying, bootstrapping, or setting up the GCP Banking Data Platform,
  including Terraform infrastructure, BigLake connections, Cloud SQL CDC, BigQuery migrations,
  and Cloud Functions Gen 2.
---

# GCP Banking Data Platform - 1-Click Automated Deployer

This skill guides the automated, single-command provisioning of the entire Enterprise Banking Data Platform on Google Cloud Platform.

## Quick Start (1-Click Deployment)

To deploy all resources from the command line:

```bash
python scripts/deploy_all_resources.py --project-id uplifted-logic-425918-a7 --region us-central1 --env dev
```

Or on Windows:
```cmd
deploy.bat
```

## Step-by-Step Architecture Pipeline

```text
Step 1: Terraform Infrastructure as Code (GCS, Cloud SQL, Secret Mgr, Pub/Sub, Workflows, Scheduler)
Step 2: BigQuery BigLake External GCS Connection & IAM Binding
Step 3: All 9 BigQuery SQL Schema Migrations & Stored Procedures
Step 4: Cloud SQL PostgreSQL Logical Replication & Datastream Bootstrap (CDC)
Step 5: Datastream Destination BigQuery Dataset (`bank_raw_public`)
Step 6: Deploy all 3 Cloud Functions Gen 2 (Ingestor, DLQ Remediator, GCS Batch Reconciler)
Step 7: Upload Dataproc PySpark jobs & artifacts to GCS
Step 8: Automated Verification & Health Checks (ci_smoke_test.py)
```

## Helper Scripts
- Master Deployment Script: [deploy_all_resources.py](../../scripts/deploy_all_resources.py)
- BigQuery SQL Migrations: [deploy_bigquery_sql.py](../../scripts/deploy_bigquery_sql.py)
- PostgreSQL CDC Setup: [setup_datastream_postgres.py](../../scripts/setup_datastream_postgres.py)
- CI Smoke Test: [ci_smoke_test.py](../../scripts/ci_smoke_test.py)

## References
For micro-level deployment commands and IAM roles, read:
- [02_DEPLOYMENT_GUIDE.md](../../docs/02_DEPLOYMENT_GUIDE.md)
- [03_TROUBLESHOOTING_AND_FIXES.md](../../docs/03_TROUBLESHOOTING_AND_FIXES.md)
