---
name: enterprise-finops-cost-optimizer
description: >-
  Use this skill whenever optimizing GCP cloud costs, auditing resource utilization,
  reviewing BigQuery slot allocations vs. on-demand scan pricing, configuring Spot/Preemptible Dataproc policies,
  or enforcing GCS lifecycle transitions.
---

# Enterprise FinOps & Cloud Cost Optimization Guide

This skill guides engineering decisions and automated policies to achieve the lowest Total Cost of Ownership (TCO) across GCP data infrastructure while preserving 99.99% availability.

## 1. Core FinOps Principles for Banking Lakehouses

```text
Rule 1: Never leave idle compute running (Favor 100% serverless event-driven architectures).
Rule 2: Never store uncompressed or unpartitioned analytical data.
Rule 3: Prune early at storage boundaries (Partitioning & Clustering) before scanning.
Rule 4: Leverage secondary Spot/Preemptible compute for stateless batch shuffles.
```

## 2. Service-by-Service Optimization Strategies

### A. Google BigQuery: Storage & Query FinOps
1. **Partition Pruning Enforcement**:
   - Always query tables using partition filters: `WHERE DATE(transaction_timestamp) = CURRENT_DATE()`.
   - Never run `SELECT *` in production queries or Looker views. Always specify exact projected columns to leverage Capacitor columnar compression.
2. **Clustering for Storage Block Pruning**:
   - Cluster on frequently filtered/joined high-cardinality keys: `CLUSTER BY customer_id, account_id`.
   - BigQuery skips reading ~1GB Capacitor blocks whose `[min, max]` metadata falls outside the query filter, cutting scanned bytes by up to **80%**.
3. **Physical Storage vs. Logical Billing**:
   - For historical partitions older than 90 days, set `dataset.storage_billing_model = "PHYSICAL"` when compression ratio $> 4:1$ to cut storage bills by **50%**.

### B. Cloud Dataproc: Spot VM Economics
1. **Primary vs. Secondary Node Segregation**:
   - Primary Master (Spark Driver / Yarn ResourceManager) + 2 Worker nodes run on standard **On-Demand VMs** to prevent cluster death.
   - All autoscaled processing nodes (up to 30 workers) run on **Preemptible / Spot VMs**, securing **60% to 91% compute discounts**.
2. **Autoscaling Policies**:
   - Configure policy `dataproc-high-volume-asp-dev` with aggressive scale-down timers (cool-down period: 2 minutes) so idle VMs terminate immediately when batch jobs finish.

### C. Google Cloud Storage: Automated Medallion Lifecycles
Configure GCS bucket lifecycle rules via Terraform:
- `lake-landing`: Delete files after **7 days** (Landing data is transient).
- `lake-bronze`: Transition from Standard $\rightarrow$ Nearline after **30 days** $\rightarrow$ Coldline after **90 days**.
- `lake-gold`: Standard for 90 days $\rightarrow$ Archive storage after **365 days** (meets 7-year regulatory retention at \$0.0012/GB/month).

### D. Serverless Orchestration vs. Managed Airflow
- Replaced Cloud Composer (\$400+/month base idle cluster cost) with **Cloud Scheduler + Cloud Workflows** (\$0.00 idle cost, paying fractions of a cent only during the 20-second nightly execution).

## 3. Automated FinOps Audit Checklist
Run this audit every month:
- [ ] Check BigQuery Information Schema for top 10 most expensive queries:
  ```sql
  SELECT project_id, job_id, user_email, total_bytes_billed / 1e12 AS tb_billed,
         (total_bytes_billed / 1e12) * 6.25 AS estimated_cost_usd
  FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
  ORDER BY total_bytes_billed DESC LIMIT 10;
  ```
- [ ] Check for orphaned Dataproc clusters or unattached persistent disks.
- [ ] Verify Datastream CDC replication slot lag to ensure WAL files aren't accumulating on Cloud SQL disk.

## References
- 3-Year TCO Strategy: [04_DATA_ENGINEER_INTERVIEW_QUESTIONS.md](../../docs/04_DATA_ENGINEER_INTERVIEW_QUESTIONS.md#12-enterprise-strategy-3-year-tco--cloud-finops-governance)
- Staff Architect Playbook: [15_STAFF_ARCHITECT_INTERVIEW_PLAYBOOK.md](../../docs/15_STAFF_ARCHITECT_INTERVIEW_PLAYBOOK.md)
