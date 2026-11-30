# Enterprise Banking Data Platform on GCP - Troubleshooting & Root Cause Analysis

This document provides a comprehensive post-mortem and technical breakdown of all **21 real-world engineering bugs and operational blockers** encountered during the end-to-end design, provisioning, deployment, and testing of this GCP Banking Data Platform.

Each issue is structured with:
1. **Symptom & Error Signature**
2. **Component & Environment**
3. **Deep Technical Root Cause**
4. **Exact Code / Command Fix Applied**
5. **Architectural Prevention & Lesson Learned**

---

## 1. Infrastructure as Code & Terraform (Issues 01 – 05)

### Issue 01: Service Account Conflict (`409 alreadyExists`)
- **Component**: Terraform IAM Module / GCP Cloud IAM
- **Symptom**: `terraform apply` aborted with error:
  ```text
  Error: Error creating service account: googleapi: Error 409: Service account sa-functions-dev already exists within project projects/uplifted-logic-425918-a7.
  ```
- **Root Cause**: During an early manual proof-of-concept, the service account `sa-functions-dev` was created via `gcloud iam service-accounts create`. When Terraform was introduced, Terraform's local state file (`terraform.tfstate`) had no record of this identity. By default, Terraform attempts a `POST` create call, which GCP rejects with HTTP 409 Conflict.
- **Exact Fix**: Imported the existing GCP service account directly into Terraform's resource state tree:
  ```bash
  terraform import module.iam.google_service_account.function_sa projects/uplifted-logic-425918-a7/serviceAccounts/sa-functions-dev@uplifted-logic-425918-a7.iam.gserviceaccount.com
  ```
- **Architectural Lesson**: In enterprise migrations from manual deployments to IaC, always run automated resource discovery scripts or use Terraform `import` blocks before applying configuration.

---

### Issue 02: Datastream Connection Timeout to Cloud SQL (`CONNECTION_TIMEOUT`)
- **Component**: Google Datastream / Cloud SQL Networking
- **Symptom**: Testing the Datastream Connection Profile for PostgreSQL failed with `CONNECTION_TIMEOUT` after 60 seconds.
- **Root Cause**: Google Cloud SQL instances reject all public inbound traffic unless explicitly permitted in the instance's firewall. When Datastream replicates across Google Cloud in region `us-central1` without Private Service Connect or VPC Peering, it egresses through Google's regional NAT gateways with static public IP addresses.
- **Exact Fix**: Added the 5 Datastream `us-central1` public gateway CIDR blocks into the `authorized_networks` configuration within `terraform/modules/cloud_sql/main.tf`:
  ```hcl
  authorized_networks {
    name  = "datastream-us-central1-gw1"
    value = "35.192.152.122/32"
  }
  authorized_networks {
    name  = "datastream-us-central1-gw2"
    value = "35.193.18.232/32"
  }
  authorized_networks {
    name  = "datastream-us-central1-gw3"
    value = "35.202.93.99/32"
  }
  authorized_networks {
    name  = "datastream-us-central1-gw4"
    value = "35.224.238.163/32"
  }
  authorized_networks {
    name  = "datastream-us-central1-gw5"
    value = "35.225.20.158/32"
  }
  ```
- **Architectural Lesson**: Managed Google Cloud services communicating across product boundaries over public endpoints require explicit CIDR whitelisting unless private Service Networking VPC peering is configured.

---

### Issue 03: Data Catalog Tag Template API Deprecation (HTTP 404 Method Not Found)
- **Component**: Terraform Google Provider `~> 5.20.0` / Google Data Catalog API
- **Symptom**: Terraform failed creating `google_data_catalog_tag_template` with:
  ```text
  Error 404: Method not found for datacatalog.googleapis.com/v1/projects/.../tagTemplates
  ```
- **Root Cause**: Google Cloud restructured data governance APIs, migrating from legacy Data Catalog standalone tag templates toward unified Google Cloud Resource Manager Tags and Dataplex Governance taxonomies. Provider `~> 5.20.0` routed requests to deprecated endpoints.
- **Exact Fix**: Replaced the legacy Data Catalog resource with modern `google_tags_tag_key` and `google_tags_tag_value` resources in `terraform/modules/dataplex/main.tf`:
  ```hcl
  resource "google_tags_tag_key" "data_classification" {
    parent     = "projects/${var.project_id}"
    short_name = "data_classification_${var.environment}"
  }

  resource "google_tags_tag_value" "pci_restricted" {
    parent     = google_tags_tag_key.data_classification.id
    short_name = "PCI_RESTRICTED"
  }
  ```
- **Architectural Lesson**: Provider versions must be pinned along with modern API resource standards when Google refactors product suites (Data Catalog $\rightarrow$ Dataplex).

---

### Issue 04: Invalid Resource Type `google_dataplex_entry_group`
- **Component**: Terraform Provider Schema Validation
- **Symptom**: `terraform plan` failed with:
  ```text
  Error: Invalid resource type: The provider provider["registry.terraform.io/hashicorp/google"] does not support resource type "google_dataplex_entry_group".
  ```
- **Root Cause**: The resource `google_dataplex_entry_group` was only introduced in Google Provider version `5.30.0+`. The project root had locked the provider to `~> 5.20.0`.
- **Exact Fix**: Removed the unsupported resource and unified metadata tagging under `google_tags_tag_key`, which is natively supported in 5.20.0.
- **Architectural Lesson**: Always verify provider version compatibility against the official HashiCorp Terraform Registry documentation before introducing newer managed service resources.

---

### Issue 05: Datastream Stream `VALIDATION_FAILURE` During Terraform Apply
- **Component**: Terraform Google Provider / Google Datastream API
- **Symptom**: Terraform apply failed on resource `google_datastream_stream.banking_cdc` with:
  ```text
  VALIDATION_FAILURE: The replication slot 'datastream_cdc_slot' does not exist in the source database.
  ```
- **Root Cause**: Terraform executes in a single declarative pass. In a fresh environment, the Cloud SQL instance is newly created and completely empty. The replication slot (`datastream_cdc_slot`) and publication (`datastream_pub`) do not exist until SQL bootstrapping scripts run. Because the GCP Datastream API performs an immediate synchronous pre-flight check against PostgreSQL, Terraform crashed.
- **Exact Fix**: Decoupled the stream resource from Terraform. Kept the Connection Profiles in Terraform, and moved stream creation to an imperative CLI activation script (`scripts/datastream_activate.sh` and `gcloud datastream streams create`) executed post-database bootstrapping.
- **Architectural Lesson**: Streaming and replication pipelines that validate against live database runtime state should be provisioned after database schema bootstrapping.

---

## 2. Serverless & Cloud Functions Gen 2 (Issues 06 – 10)

### Issue 06: Cloud Build API Disabled on Function Deployment
- **Component**: Cloud Functions (Gen 2) / Cloud Build API
- **Symptom**: Deploying `bank-transaction-ingestor` failed with:
  ```text
  ERROR: (gcloud.functions.deploy) Cloud Build API has not been used in project uplifted-logic-425918-a7 before or it is disabled.
  ```
- **Root Cause**: Unlike Gen 1 Cloud Functions which deployed directly to legacy app engines, Gen 2 functions compile source code into an OCI container image using Google Cloud Build and store it in Google Artifact Registry before deploying to Cloud Run.
- **Exact Fix**: Enabled both foundational APIs:
  ```bash
  gcloud services enable cloudbuild.googleapis.com artifactregistry.googleapis.com
  ```
- **Architectural Lesson**: Gen 2 serverless runtimes inherently depend on container build and artifact storage infrastructure.

---

### Issue 07: Eventarc Trigger 403 Forbidden (`serviceUsageConsumer`)
- **Component**: Google Eventarc / Cloud Storage Triggers
- **Symptom**: The GCS batch reconciler function failed to deploy with:
  ```text
  Permission 'serviceusage.services.use' denied on service account sa-functions-dev@...
  ```
- **Root Cause**: Eventarc triggers act as event routing brokers between Google Cloud Storage and Cloud Run. The underlying service agents require authorization to consume project quota.
- **Exact Fix**: Granted `roles/serviceusage.serviceUsageConsumer` to `sa-functions-dev` and the Eventarc service agent:
  ```bash
  gcloud projects add-iam-policy-binding uplifted-logic-425918-a7 \
    --member="serviceAccount:sa-functions-dev@uplifted-logic-425918-a7.iam.gserviceaccount.com" \
    --role="roles/serviceusage.serviceUsageConsumer"
  ```
- **Architectural Lesson**: Event-driven cross-service triggers (Eventarc $\rightarrow$ Cloud Run) require service usage permissions across all participating service agents.

---

### Issue 08: Function Startup Healthcheck Failure (IndentationError)
- **Component**: Python 3.11 Runtime / Cloud Run Container Startup
- **Symptom**: Cloud Function failed deployment with container startup failure:
  ```text
  IndentationError: unexpected indent in cloud_functions/gcs_batch_reconciler/main.py, line 214
  ```
- **Root Cause**: A function alias `reconcile_gcs_batch = process_landing_file` was mistakenly indented inside the closing block of another helper function rather than at global module scope.
- **Exact Fix**: Moved the entrypoint alias to column 0 (root module scope) of `main.py`.
- **Architectural Lesson**: Run automated linting and syntax validation (`flake8` / `black` / `pytest`) in local pre-commit hooks prior to deploying serverless functions.

---

### Issue 09: Cloud Function Argument Mismatch (`TypeError: 1 given, 2 expected`)
- **Component**: Google Cloud Functions (Gen 2) Event Delivery
- **Symptom**: Function threw unhandled runtime error:
  ```text
  TypeError: process_landing_file() takes 1 positional argument but 2 were given
  ```
- **Root Cause**: Eventarc GCS triggers can deliver payloads either as modern CloudEvent objects (1 argument: `cloud_event`) or in legacy Gen 1 background format (2 arguments: `data, context`).
- **Exact Fix**: Updated the function signature to dynamically handle both formats:
  ```python
  def process_landing_file(event_or_data, context=None):
      if context is not None:
          # Legacy Gen 1 format
          data = event_or_data
      elif hasattr(event_or_data, "data"):
          # Modern CloudEvent format
          data = event_or_data.data
      else:
          data = event_or_data
  ```
- **Architectural Lesson**: Write resilient serverless event handlers capable of polymorphic event signature handling.

---

### Issue 10: Windows CLI Environment Variable Merging
- **Component**: Windows PowerShell / `gcloud` CLI Argument Parser
- **Symptom**: When passing `--set-env-vars "VAR1=a,VAR2=b"`, all variables were coalesced into a single invalid variable `VAR1=a,VAR2=b` inside the container.
- **Root Cause**: Windows PowerShell strips quotes and treats commas as array delimiters, mangling the argument string before passing it to `gcloud`.
- **Exact Fix**: Used the custom delimiter escape flag (`^:^`) natively supported by `gcloud`:
  ```bash
  --set-env-vars="^:^PROJECT_ID=uplifted-logic-425918-a7:PUBSUB_TOPIC=bank-transactions-stream-dev:ENVIRONMENT=dev"
  ```
- **Architectural Lesson**: Shell-specific escape sequences (especially on Windows PowerShell) must be sanitized using delimiter flags when setting container environment variables.

---

## 3. BigQuery SQL Dialects & Data Warehouse (Issues 11 – 16)

### Issue 11: `SELECT INTO` Syntax Error in Stored Procedure
- **Component**: BigQuery GoogleSQL Procedural Language
- **Symptom**: Script `04_reconciliation_stored_proc.sql` failed with:
  ```text
  Syntax error: Unexpected keyword INTO at [15:10]
  ```
- **Root Cause**: Unlike PostgreSQL, Oracle PL/SQL, or SQL Server T-SQL, GoogleSQL for BigQuery does not support `SELECT ... INTO variable`.
- **Exact Fix**: Refactored variable assignment to use `SET (var1, var2) = (SELECT AS STRUCT ...)`:
  ```sql
  SET (v_total_tx, v_total_amount) = (
    SELECT AS STRUCT 
      COUNT(*), 
      COALESCE(SUM(amount), 0)
    FROM `bank_dwh_dev.fact_transactions`
    WHERE DATE(transaction_timestamp) = v_recon_date
  );
  ```
- **Architectural Lesson**: Adapt procedural stored procedures to GoogleSQL's structural `SET` convention when migrating from relational enterprise databases.

---

### Issue 12: `ARRAY<STRING> NOT NULL` Element Constraint Error
- **Component**: BigQuery DDL Parser
- **Symptom**: Script `06_data_quality_framework.sql` failed with:
  ```text
  Array types cannot have NOT NULL element constraints at [8:25]
  ```
- **Root Cause**: BigQuery allows top-level column nullability constraints (`column_name STRING NOT NULL`), but strictly forbids declaring `NOT NULL` on individual elements inside `ARRAY<T>`.
- **Exact Fix**: Removed `NOT NULL` from array element definitions:
  ```sql
  -- Before: failed_rules ARRAY<STRING> NOT NULL
  -- After:
  failed_rules ARRAY<STRING>
  ```
- **Architectural Lesson**: BigQuery schema definitions treat arrays as repeating complex structures where element-level constraints are prohibited.

---

### Issue 13: Stored Procedure Missing Audit Table Reference
- **Component**: BigQuery Procedural Execution
- **Symptom**: Procedure execution failed: `Table not found: audit_reconciliation_log`.
- **Root Cause**: The audit log table was created conditionally in an external script that had not yet run when the procedure was called.
- **Exact Fix**: Made the stored procedure self-bootstrapping by embedding DDL at the start of `sp_reconcile_daily_ledger`:
  ```sql
  CREATE TABLE IF NOT EXISTS `bank_dwh_dev.audit_reconciliation_log` (
    reconciliation_id STRING,
    reconciliation_date DATE,
    reconciled_at TIMESTAMP,
    status STRING,
    discrepancy_amount NUMERIC
  );
  ```
- **Architectural Lesson**: Operational stored procedures responsible for audit logging should be idempotent and self-healing.

---

### Issue 14: Column Name Mismatch in Looker BI Views (`fraud_reasons`)
- **Component**: BigQuery Semantic Views / Looker BI
- **Symptom**: Script `08_looker_bi_dashboards.sql` threw error: `Field name fraud_reasons does not exist in table bank_marts_dev.mart_fraud_detection_realtime`.
- **Root Cause**: The underlying DDL table defined the column as `reason_codes`, but the reporting view queried `fraud_reasons`.
- **Exact Fix**: Updated the view to project `reason_codes AS fraud_reasons` and joined `fact_transactions` to enrich channel and location metadata.
- **Architectural Lesson**: Enforce an enterprise data dictionary to ensure semantic models stay aligned with base table DDL.

---

### Issue 15: Column Name Mismatch in Real-Time Liquidity Summary View
- **Component**: BigQuery Serving Layer
- **Symptom**: View compilation failed referencing non-existent columns `reconciled_batch_balance` and `currency`.
- **Root Cause**: The underlying view `v_lambda_realtime_account_balance` defined columns as `batch_reconciled_balance`, `pending_speed_delta`, and `real_time_available_balance`.
- **Exact Fix**: Re-aligned the column projections in the Looker view to match the exact output of the underlying Lambda view.
- **Architectural Lesson**: Validate intermediate view contracts before referencing them in public consumption layers.

---

### Issue 16: Missing Table Reference in AML Compliance View
- **Component**: BigQuery Gold Mart Views
- **Symptom**: View creation failed: `Table aml_sar_candidates not found`.
- **Root Cause**: The view referenced a planned AML table name that had been renamed to `mart_aml_suspicious_activity`.
- **Exact Fix**: Updated table reference to `bank_marts_dev.mart_aml_suspicious_activity` and correctly mapped `suspicious_reasons`.
- **Architectural Lesson**: Use centralized SQL variable replacement or dbt models to prevent hardcoded drift in table names.

---

## 4. PostgreSQL & Datastream CDC (Issues 17 – 20)

### Issue 17: Missing `psql` Client on Windows Environment
- **Component**: Deployment Host Tooling / Windows OS
- **Symptom**: Deployment failed: `'psql' is not recognized as an internal or external command`.
- **Root Cause**: The Windows development environment lacked native PostgreSQL client tools (`psql.exe`), preventing execution of `.sql` setup scripts against Cloud SQL.
- **Exact Fix**: Developed a pure-Python bootstrapping script (`scripts/setup_datastream_postgres.py`) using `pg8000`, which communicates over raw TCP/IP sockets without requiring local database binaries.
- **Architectural Lesson**: Use pure-Python database drivers in automated CI/CD pipelines to achieve cross-platform OS portability.

---

### Issue 18: Replication Slot Privilege Failure (`must be superuser or replication role`)
- **Component**: Cloud SQL PostgreSQL / Role-Based Access Control
- **Symptom**: `SELECT pg_create_logical_replication_slot('datastream_cdc_slot', 'pgoutput')` failed with:
  ```text
  ERROR: must be superuser or replication role to use replication slots
  ```
- **Root Cause**: In Google Cloud SQL, the default `postgres` user is a managed administrative role, not a physical Unix superuser. Creating replication slots requires explicit `REPLICATION` role grants.
- **Exact Fix**: Created a dedicated CDC user with the `REPLICATION` privilege:
  ```sql
  CREATE USER datastream_cdc_user WITH PASSWORD 'DevPassword123!' REPLICATION;
  GRANT SELECT ON ALL TABLES IN SCHEMA public TO datastream_cdc_user;
  ```
  And executed slot creation while logged in as `datastream_cdc_user`.
- **Architectural Lesson**: Cloud SQL abstracts superuser privileges; dedicated CDC service accounts with explicit `REPLICATION` attributes must manage replication slots.

---

### Issue 19: Datastream CLI Incorrect Source Flag (`--source-name`)
- **Component**: Google Cloud SDK (`gcloud datastream`)
- **Symptom**: `gcloud datastream streams create` failed with: `unrecognized argument: --source-name`.
- **Root Cause**: CLI flag syntax mismatch. Modern `gcloud` releases use `--source` and `--destination` to specify connection profile paths.
- **Exact Fix**: Updated the command arguments to:
  ```bash
  gcloud datastream streams create banking-cdc-stream-dev \
    --source=projects/.../connectionProfiles/bank-cloudsql-pg-profile-dev \
    --destination=projects/.../connectionProfiles/bank-bigquery-profile-dev
  ```
- **Architectural Lesson**: Validate CLI command definitions against current `gcloud` versions using `--help`.

---

### Issue 20: Datastream JSON Payload Escaping on Windows PowerShell
- **Component**: Windows PowerShell / `gcloud datastream`
- **Symptom**: Passing inline JSON configuration (`--postgresql-source-config='{"replicationSlot": "..."}'`) corrupted because PowerShell stripped quotes.
- **Root Cause**: PowerShell evaluates double quotes inside single quotes as string termination characters.
- **Exact Fix**: Extracted configuration into standalone JSON files (`scripts/datastream_pg_source.json`, `scripts/datastream_bq_dest.json`) and passed file references.
- **Architectural Lesson**: Pass file references (`--config-file=path.json`) rather than raw inline JSON strings in CLI commands on Windows.

---

## 5. Unit Testing & CI Verification (Issue 21)

### Issue 21: Unit Tests Asserting Deprecated Resources
- **Component**: Pytest Suite / IaC Validation
- **Symptom**: `pytest tests/` failed 2 assertions:
  - Expected `google_datastream_stream` in Terraform.
  - Expected `google_data_catalog_tag_template`.
- **Root Cause**: Unit tests in `tests/test_terraform.py` were written before Datastream was decoupled from Terraform and before Data Catalog was migrated to Resource Manager Tags.
- **Exact Fix**: Updated tests to assert the presence of Datastream connection profiles in Terraform and `google_tags_tag_key` resources.
- **Architectural Lesson**: Infrastructure unit test suites must be continuously refactored alongside IaC structural changes.

---

## 6. Live Validation, Functions & Cloud Workflows (Issues 22 – 26)

### Issue 22: Third Cloud Function (`bank-gcs-batch-reconciler`) Container Healthcheck Failure
- **Component**: Cloud Functions (Gen 2) / Cloud Run Service / Eventarc
- **Symptom**: Function failed during deployment with `Container failed to start and listen on port 8080. Healthcheck probe failed`.
- **Root Cause**:
  1. Service account `sa-functions-dev` lacked `roles/eventarc.eventReceiver` permissions to consume GCS bucket finalization events.
  2. The function CLI deployment specified `--entry-point=reconcile_batch_file`, but the code registered `@functions_framework.cloud_event def process_landing_file(cloud_event)`.
- **Exact Fix**:
  1. Granted event receiver role:
     ```bash
     gcloud projects add-iam-policy-binding uplifted-logic-425918-a7 \
       --member="serviceAccount:sa-functions-dev@uplifted-logic-425918-a7.iam.gserviceaccount.com" \
       --role="roles/eventarc.eventReceiver"
     ```
  2. Redeployed with the correct entrypoint: `--entry-point=process_landing_file`.
- **Architectural Lesson**: Cloud Functions Gen 2 CloudEvents entrypoints must match the exact decorated function name in Python, and Eventarc triggers require explicit receiver roles on the runtime identity.

---

### Issue 23: Cloud SQL Dynamic Ephemeral Public IP Shift
- **Component**: Google Cloud SQL PostgreSQL / End-to-End Simulation Scripts
- **Symptom**: `scripts/run_live_e2e_simulation.py` and `scripts/setup_datastream_postgres.py` hung and timed out after 30 seconds when attempting to connect to PostgreSQL.
- **Root Cause**: The Cloud SQL instance had been stopped or re-provisioned, which reassigned its ephemeral public IP from `34.135.x.x` to `35.226.212.181`. The test scripts were hardcoded to the old IP address.
- **Exact Fix**: Dynamic IP discovery or updating script constants with the active IP returned by:
  ```bash
  gcloud sql instances describe bank-oltp-postgres-dev --format="value(ipAddresses[0].ipAddress)"
  ```
  Updated `DB_HOST = "35.226.212.181"` in `run_live_e2e_simulation.py` and `setup_datastream_postgres.py`.
- **Architectural Lesson**: In production environments, use Cloud SQL Auth Proxy or internal VPC Private Service Access (RFC 1918) IP rather than ephemeral public IPs.

---

### Issue 24: Missing Datastream Target Dataset (`bank_raw_public`) in BigQuery
- **Component**: Google Datastream CDC / BigQuery Destination
- **Symptom**: BigQuery destination connection profile failed writing CDC streams, reporting dataset not found.
- **Root Cause**: Datastream replicates PostgreSQL schemas by mapping schema `public` directly to a BigQuery dataset named `<prefix>_public`. The DDL migrations had created `bank_raw_dev`, `bank_dwh_dev`, and `bank_marts_dev`, but not `bank_raw_public`.
- **Exact Fix**:
  ```bash
  bq mk --dataset --location=US uplifted-logic-425918-a7:bank_raw_public
  ```
- **Architectural Lesson**: Datastream BigQuery destinations require a target dataset formatted as `${prefix}_${postgres_schema_name}` to automatically place replicated CDC tables.

---

### Issue 25: Cloud Workflows Syntax Error (Multiple Actions in a Step)
- **Component**: Google Cloud Workflows / YAML Parser
- **Symptom**: `terraform apply` on Cloud Workflows failed with `invalid step: step cannot contain both 'call' and 'return'`.
- **Root Cause**: In `daily_banking_pipeline.yaml`, the final step `pipeline_complete` declared both `call: sys.log` and `return: "SUCCESS"` in the same step block. Cloud Workflows step schema strictly allows either a `call`, a `return`, or an `assign` in a single step.
- **Exact Fix**: Split the final action into two distinct sequential steps:
  ```yaml
  - log_pipeline_complete:
      call: sys.log
      args:
        text: '$${"Daily Banking Pipeline Completed Successfully for Date: " + run_date}'
        severity: "INFO"
  - pipeline_complete:
      return: "SUCCESS"
  ```
- **Architectural Lesson**: Cloud Workflows steps must be atomic; logging and returning require distinct DAG nodes.

---

### Issue 26: Cloud Workflows Dataproc Connector Symbol Not Found
- **Component**: Google Cloud Workflows / Dataproc Integration
- **Symptom**: Cloud Workflows compilation failed with `failed to build: error in step trigger_dataproc_eod_batch: symbol 'googleapis.dataproc.v1.projects.regions.jobs' not found`.
- **Root Cause**: The built-in connector syntax for Dataproc requires `googleapis.dataproc.v1.projects.regions.jobs.submitJob` or standard HTTP REST submission.
- **Exact Fix**: Refactored the step to execute a standard, resilient `http.post` call to the Dataproc REST API using OAuth2 authentication:
  ```yaml
  - trigger_dataproc_eod_batch:
      call: http.post
      args:
        url: '$${"https://dataproc.googleapis.com/v1/projects/" + project_id + "/regions/" + region + "/jobs:submit"}'
        auth:
          type: OAuth2
        body:
          job:
            placement:
              clusterName: "bank-dataproc-cluster-dev"
            pysparkJob:
              mainPythonFileUri: '$${"gs://" + project_id + "-lake-artifacts-dev/jobs/eod_ledger_reconciliation.py"}'
              args:
                - '$${"--run-date=" + run_date}'
      result: dataproc_job
  ```
- **Architectural Lesson**: Using `http.post` with `OAuth2` in Cloud Workflows provides complete control over payload headers, request bodies, and API version stability across all Google APIs.

