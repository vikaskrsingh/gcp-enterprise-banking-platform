# 17. Multi-Environment Configuration & Dynamic Parameterization

This document details the configuration architecture, environment resolution hierarchy, and dynamic parameterization mechanisms across **`dev`**, **`staging`**, and **`prod`** environments.

---

## 1. Architectural Philosophy: Zero Hardcoded Dependencies

In an enterprise banking platform:
- Codebases must **never** hardcode project IDs, connection strings, IPs, passwords, or bucket names.
- Pipeline artifacts, SQL migrations, Cloud Functions, and PySpark clusters must dynamically adjust their naming, sizing, and security posture according to the active execution target.
- The platform uses a centralized configuration resolver ([config/platform_config.py](../config/platform_config.py)) backed by declarative definitions in [config/project_config.yaml](../config/project_config.yaml).

---

## 2. Configuration Resolution Hierarchy

When any script, function, or CLI tool requests a parameter, it resolves hierarchically:

```mermaid
flowchart TD
    A["1. Explicit CLI Flag<br/>(--project-id, --env, --host)"] -->|Highest Priority| Z["Resolved Value"]
    B["2. Operating System Environment Variable<br/>($env:GCP_ENV, $env:GCP_PROJECT, $env:POSTGRES_HOST)"] -->|Second Priority| Z
    C["3. Active gcloud Default Context<br/>(gcloud config get-value project)"] -->|Third Priority| Z
    D["4. Declarative Environment Config<br/>(config/project_config.yaml)"] -->|Fourth Priority| Z
    E["5. Safe Fallback Default<br/>(bank-data-platform-dev)"] -->|Lowest Priority| Z
```

---

## 3. Environment Dimension Matrix

The table below summarizes how resource attributes automatically adjust across each tier:

| Infrastructure Dimension | `dev` (Development & CI) | `staging` (UAT / Mirror) | `prod` (Production SLA) |
| :--- | :--- | :--- | :--- |
| **BigQuery Raw Dataset** | `bank_raw_dev` | `bank_raw_staging` | `bank_raw_prod` |
| **BigQuery DWH Dataset** | `bank_dwh_dev` | `bank_dwh_staging` | `bank_dwh_prod` |
| **BigQuery Marts Dataset** | `bank_marts_dev` | `bank_marts_staging` | `bank_marts_prod` |
| **Storage Buckets** | `{project}-lake-*-dev` | `{project}-lake-*-staging` | `{project}-lake-*-prod` |
| **Pub/Sub Topics** | `bank-transactions-*-dev` | `bank-transactions-*-staging` | `bank-transactions-*-prod` |
| **Cloud SQL Tier** | `db-f1-micro` | `db-custom-2-7680` | `db-custom-4-15360` (High Avail.) |
| **SQL Deletion Protection** | `false` (Fast teardown) | `false` | `true` (Data loss safeguard) |
| **Dataproc Workers** | 2 workers | 3 workers | 6 workers |
| **Dataproc Spot VMs** | `true` (70–80% savings) | `true` | `false` (Dedicated SLA nodes) |
| **Dataflow Max Workers** | 2 workers | 10 workers | 50 workers |
| **Cloud Run Instances** | 0 to 5 (Scale-to-zero) | 1 to 30 | 2 to 100 (Warm standby) |

---

## 4. Usage Patterns

### A. Deploying to a Specific Environment via CLI

```powershell
# Deploying to Production
python scripts/deploy_all_resources.py --project-id my-bank-prod --env prod

# Deploying BigQuery Migrations to Staging
python scripts/deploy_bigquery_sql.py --project_id my-bank-staging --environment staging
```

### B. Setting Global Environment Context via Shell

```powershell
# Windows PowerShell
$env:GCP_ENV = "staging"
$env:GCP_PROJECT = "my-bank-staging"

# Linux / macOS Bash
export GCP_ENV=staging
export GCP_PROJECT=my-bank-staging
```

### C. Programmatic Python Usage

```python
from config.platform_config import PlatformConfig, config

# Use global auto-resolved config
print(config.project_id)
print(config.bronze_bucket)

# Or explicitly inspect another environment
prod_cfg = PlatformConfig(environment="prod")
print(prod_cfg.db_tier)              # -> 'db-custom-4-15360'
print(prod_cfg.db_deletion_protection) # -> True
```

---

## 5. Automated Verification

All dynamic environment parameter mappings are continuously validated by unit tests:
```powershell
pytest tests/test_environment_config.py
```
*(4/4 passing tests validating dev, staging, and prod resolution).*
