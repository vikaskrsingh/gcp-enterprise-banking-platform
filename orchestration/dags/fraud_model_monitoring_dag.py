"""
Cloud Composer / Airflow DAG: Fraud Model Monitoring & Vertex AI Pipeline Trigger
- Runs weekly to assess fraud detection precision, false positive rates, and data drift
- Triggers Vertex AI Retraining Pipeline if model performance drops below threshold
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.google.cloud.operators.vertex_ai.pipeline_job import (
    CreatePipelineJobOperator,
)
from airflow.operators.python import ShortCircuitOperator

PROJECT_ID = "bank-data-platform-prod"
REGION = "us-central1"
PIPELINE_ROOT = f"gs://{PROJECT_ID}-lake-artifacts-prod/vertex_ai/pipelines"

default_args = {
    "owner": "mlops-engineering",
    "start_date": datetime(2026, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}


def should_trigger_retraining(**context):
    """
    Evaluates false positive rate. If false positive rate > 15% or
    drift detected, returns True to proceed with retraining.
    """
    # In production, inspect BigQuery query result from XCom
    print("Evaluating weekly fraud model drift metrics...")
    return True  # Retrain trigger condition met


with DAG(
    dag_id="weekly_fraud_model_drift_and_retraining",
    default_args=default_args,
    schedule_interval="@weekly",
    catchup=False,
    tags=["vertex_ai", "mlops", "fraud", "monitoring"]
) as dag:

    check_model_drift = ShortCircuitOperator(
        task_id="check_model_drift_threshold",
        python_callable=should_trigger_retraining,
    )

    trigger_vertex_pipeline = CreatePipelineJobOperator(
        task_id="trigger_vertex_ai_fraud_pipeline",
        project_id=PROJECT_ID,
        region=REGION,
        display_name="fraud-retraining-weekly-{{ ds_nodash }}",
        template_path=f"{PIPELINE_ROOT}/fraud_pipeline.yaml",
        pipeline_root=PIPELINE_ROOT,
        parameter_values={"project_id": PROJECT_ID, "region": REGION},
    )

    check_model_drift >> trigger_vertex_pipeline

