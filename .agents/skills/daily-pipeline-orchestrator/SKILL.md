---
name: daily-pipeline-orchestrator
description: >-
  Use this skill whenever running, inspecting, or debugging the daily banking orchestrator
  combining Cloud Scheduler (01:00 AM UTC cron) and Cloud Workflows (5-stage DAG pipeline).
---

# Enterprise Daily Banking Pipeline Orchestrator

This skill guides triggering, inspecting, and debugging the daily End-of-Day (EOD) banking orchestration pipeline.

## 1. Quick Triggers (CLI)

To manually trigger a live execution of the Cloud Workflows DAG:
```bash
gcloud workflows run daily-banking-pipeline-dev --location=us-central1 --project=uplifted-logic-425918-a7
```

To manually trigger the Cloud Scheduler cron job:
```bash
gcloud scheduler jobs run daily-eod-banking-trigger-dev --location=us-central1 --project=uplifted-logic-425918-a7
```

## 2. Inspecting Executions & Logs

To check recent execution history:
```bash
gcloud workflows executions list daily-banking-pipeline-dev --location=us-central1 --project=uplifted-logic-425918-a7
```

To describe a specific execution by ID:
```bash
gcloud workflows executions describe <EXECUTION_ID> --workflow=daily-banking-pipeline-dev --location=us-central1 --project=uplifted-logic-425918-a7
```

## 3. The 5 Orchestration Stages

```text
Step 1: check_cdc_health
        -> Probes Datastream replication health via REST API.
Step 2: trigger_dataproc_eod_batch
        -> Submits PySpark eod_ledger_reconciliation.py on Dataproc cluster.
Step 3: run_bigquery_dq_circuit_breaker
        -> Executes CALL bank_dwh_dev.sp_execute_data_quality_suite(run_date).
Step 4: execute_scd2_merge
        -> Executes CALL bank_dwh_dev.sp_apply_scd2_customers().
Step 5: pipeline_complete
        -> Returns "SUCCESS" and logs audit completion.
```

## References
- Application Flow & Scheduling: [08_APPLICATION_FLOW_AND_SCHEDULING.md](../../docs/08_APPLICATION_FLOW_AND_SCHEDULING.md)
- Workflow Source YAML: [daily_banking_pipeline.yaml](../../orchestration/workflows/daily_banking_pipeline.yaml)
- Terraform Module: [terraform/modules/workflows/main.tf](../../terraform/modules/workflows/main.tf)
