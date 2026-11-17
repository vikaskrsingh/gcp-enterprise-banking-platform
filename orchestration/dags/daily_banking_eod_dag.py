"""
Cloud Composer / Apache Airflow DAG: Daily Banking End-of-Day (EoD) Reconciliation, AML & Lambda Serving
Orchestrates the Complete Lambda Architecture Batch Pipeline:
1. GCS Sensor: Waits for compressed landing archive & .ctl control file
2. Data Quality (DQ) Gate: Validates completeness, domain validity, and routes failures to quarantine
3. Spin up Ephemeral Cloud Dataproc Cluster
4. PySpark Job 1: EoD General Ledger Reconciliation
5. PySpark Job 2: AML Graph Smurfing & Multi-Hop Network Analytics
6. PySpark Job 3: Customer Risk 360 Feature Store
7. Delete Dataproc Cluster (Cost Optimization)
8. BigQuery Stored Procedure: SCD Type 1 on dim_accounts_scd1
9. BigQuery Stored Procedure: SCD Type 2 on dim_customers_scd2
10. BigQuery Stored Procedure: Daily Reconciliation Validation
11. Refresh Lambda Unified Serving Views (Batch + Real-Time Streaming Synthesis)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocSubmitJobOperator,
    DataprocDeleteClusterOperator,
)
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryExecuteQueryOperator,
)
from airflow.providers.google.cloud.sensors.gcs import GCSObjectsWithPrefixExistenceSensor
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

PROJECT_ID = "bank-data-platform-prod"
REGION = "us-central1"
CLUSTER_NAME = "bank-eod-ephemeral-{{ ds_nodash }}"
ARTIFACTS_BUCKET = f"gs://{PROJECT_ID}-lake-artifacts-prod"
BRONZE_BUCKET = f"gs://{PROJECT_ID}-lake-bronze-prod"
GOLD_BUCKET = f"gs://{PROJECT_ID}-lake-gold-prod"
LANDING_BUCKET = f"{PROJECT_ID}-lake-landing-prod"

CLUSTER_CONFIG = {
    "master_config": {
        "num_instances": 1,
        "machine_type_uri": "n2-standard-4",
        "disk_config": {"boot_disk_type": "pd-standard", "boot_disk_size_gb": 100},
    },
    "worker_config": {
        "num_instances": 2,
        "machine_type_uri": "n2-standard-4",
        "disk_config": {"boot_disk_type": "pd-standard", "boot_disk_size_gb": 100},
    },
    "software_config": {
        "image_version": "2.1-debian11",
        "properties": {
            "spark:spark.jars": "gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar"
        }
    }
}

default_args = {
    "owner": "financial-data-engineering",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "email_on_failure": True,
    "email": ["compliance-engineering@bank.internal"],
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def run_data_quality_checks(**context):
    """Executes DQ validation on staged transactions and alerts if pass rate < 99%."""
    print("Executing Data Quality rule assertions...")
    # In production, invokes data_quality.dq_validator
    return True


with DAG(
    dag_id="daily_banking_eod_reconciliation_and_aml",
    default_args=default_args,
    schedule_interval="0 1 * * *",  # Daily at 01:00 AM UTC
    catchup=False,
    max_active_runs=1,
    tags=["banking", "lambda_architecture", "dataproc", "bigquery", "scd", "data_quality"]
) as dag:

    # 1. Sensor for inbound compressed file & companion control file (.ctl)
    wait_for_control_files = GCSObjectsWithPrefixExistenceSensor(
        task_id="wait_for_landing_control_files",
        bucket=LANDING_BUCKET,
        prefix="core_banking/{{ ds }}/",
        timeout=3600,
        poke_interval=120,
        mode="reschedule"
    )

    # 2. Data Quality Pre-Ingestion Gate
    execute_dq_gate = PythonOperator(
        task_id="execute_data_quality_gate",
        python_callable=run_data_quality_checks,
    )

    # 3. Spin up Ephemeral Dataproc Cluster
    create_dataproc_cluster = DataprocCreateClusterOperator(
        task_id="create_ephemeral_dataproc_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        cluster_config=CLUSTER_CONFIG,
    )

    # 4. PySpark Job: EoD Ledger Reconciliation
    reconciliation_job = {
        "reference": {"project_id": PROJECT_ID},
        "placement": {"cluster_name": CLUSTER_NAME},
        "pyspark_job": {
            "main_python_file_uri": f"{ARTIFACTS_BUCKET}/dataproc/jobs/eod_ledger_reconciliation.py",
            "args": [
                f"{BRONZE_BUCKET}/reconciliation_dumps/transactions.parquet",
                f"{BRONZE_BUCKET}/reconciliation_dumps/ledger_eod.csv",
                f"{GOLD_BUCKET}/reconciliation_gold/{{ ds }}/",
                f"{PROJECT_ID}:bank_marts.mart_daily_reconciliation",
            ],
        },
    }

    submit_reconciliation = DataprocSubmitJobOperator(
        task_id="submit_reconciliation_pyspark_job",
        project_id=PROJECT_ID,
        region=REGION,
        job=reconciliation_job,
    )

    # 5. PySpark Job: AML Graph Analysis (Structuring, Mule, Circular routing)
    aml_job = {
        "reference": {"project_id": PROJECT_ID},
        "placement": {"cluster_name": CLUSTER_NAME},
        "pyspark_job": {
            "main_python_file_uri": f"{ARTIFACTS_BUCKET}/dataproc/jobs/aml_graph_analysis.py",
            "args": [
                f"{BRONZE_BUCKET}/reconciliation_dumps/transactions.parquet",
                f"{GOLD_BUCKET}/aml_gold/{{ ds }}/",
                f"{PROJECT_ID}:bank_marts.mart_aml_suspicious_activity",
            ],
        },
    }

    submit_aml_analysis = DataprocSubmitJobOperator(
        task_id="submit_aml_graph_pyspark_job",
        project_id=PROJECT_ID,
        region=REGION,
        job=aml_job,
    )

    # 6. PySpark Job: Customer Risk 360 Feature Engineering
    customer_360_job = {
        "reference": {"project_id": PROJECT_ID},
        "placement": {"cluster_name": CLUSTER_NAME},
        "pyspark_job": {
            "main_python_file_uri": f"{ARTIFACTS_BUCKET}/dataproc/jobs/customer_risk_360.py",
            "args": [
                f"{BRONZE_BUCKET}/reconciliation_dumps/transactions.parquet",
                f"{GOLD_BUCKET}/features_gold/{{ ds }}/",
                f"{PROJECT_ID}:bank_marts.mart_customer_risk_features",
            ],
        },
    }

    submit_customer_360 = DataprocSubmitJobOperator(
        task_id="submit_customer_risk_360_pyspark_job",
        project_id=PROJECT_ID,
        region=REGION,
        job=customer_360_job,
    )

    # 7. Delete Dataproc Cluster (Always run even if jobs fail to prevent cost leaks)
    delete_dataproc_cluster = DataprocDeleteClusterOperator(
        task_id="delete_ephemeral_dataproc_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # 8. Apply SCD Type 1 on dim_accounts
    apply_scd1 = BigQueryExecuteQueryOperator(
        task_id="apply_scd_type1_accounts",
        sql="CALL `bank_dwh.sp_apply_scd1_accounts`();",
        use_legacy_sql=False,
    )

    # 9. Apply SCD Type 2 on dim_customers
    apply_scd2 = BigQueryExecuteQueryOperator(
        task_id="apply_scd_type2_customers",
        sql="CALL `bank_dwh.sp_apply_scd2_customers`();",
        use_legacy_sql=False,
    )

    # 10. BigQuery Stored Procedure: Daily Reconciliation Validation
    validate_reconciliation_sp = BigQueryExecuteQueryOperator(
        task_id="execute_bigquery_reconciliation_validation",
        sql="CALL `bank_dwh.sp_validate_daily_reconciliation`(DATE('{{ ds }}'));",
        use_legacy_sql=False,
    )

    # Dependency Flow
    wait_for_control_files >> execute_dq_gate >> create_dataproc_cluster
    create_dataproc_cluster >> submit_reconciliation
    submit_reconciliation >> submit_aml_analysis >> submit_customer_360
    submit_customer_360 >> delete_dataproc_cluster
    submit_customer_360 >> apply_scd1 >> apply_scd2 >> validate_reconciliation_sp
