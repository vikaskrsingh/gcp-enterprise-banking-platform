"""
Standalone Cloud Monitoring Dashboard Deployer for GCP Banking Platform
Provisions the SRE & FinOps Operational Dashboard directly into Google Cloud Monitoring
so it is visible in the GCP Console under 'Monitoring -> Dashboards'.
"""

import argparse
import json
import subprocess
import sys
from pathlib import Path

# Add project root to sys.path for config import
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config.platform_config import config as default_config


def deploy_monitoring_dashboard(project_id: str = None, environment: str = None):
    project_id = project_id or default_config.project_id
    environment = environment or default_config.environment

    dashboard_json = {
        "displayName": f"Banking Platform SRE Operations Hub [{environment.upper()}]",
        "gridLayout": {
            "columns": "2",
            "widgets": [
                {
                    "title": "Pub/Sub Real-Time Transaction Ingestion Throughput (req/s)",
                    "xyChart": {
                        "dataSets": [{
                            "timeSeriesQuery": {
                                "timeSeriesFilter": {
                                    "filter": f'resource.type = "pubsub_topic" AND resource.labels.topic_id = "bank-transactions-raw-{environment}" AND metric.type = "pubsub.googleapis.com/topic/send_message_operation_count"',
                                    "aggregation": {
                                        "perSeriesAligner": "ALIGN_RATE",
                                        "alignmentPeriod": "60s"
                                    }
                                }
                            },
                            "plotType": "LINE"
                        }]
                    }
                },
                {
                    "title": "Cloud Functions Gen 2 / Cloud Run Request Latency",
                    "xyChart": {
                        "dataSets": [{
                            "timeSeriesQuery": {
                                "timeSeriesFilter": {
                                    "filter": 'resource.type = "cloud_run_revision" AND metric.type = "run.googleapis.com/request_latencies"',
                                    "aggregation": {
                                        "perSeriesAligner": "ALIGN_PERCENTILE_95",
                                        "alignmentPeriod": "60s"
                                    }
                                }
                            },
                            "plotType": "LINE"
                        }]
                    }
                },
                {
                    "title": "Dead Letter Queue (DLQ) Backlog Volume",
                    "xyChart": {
                        "dataSets": [{
                            "timeSeriesQuery": {
                                "timeSeriesFilter": {
                                    "filter": f'resource.type = "pubsub_subscription" AND metric.type = "pubsub.googleapis.com/subscription/num_undelivered_messages" AND resource.labels.subscription_id = "bank-transactions-dlq-{environment}-sub"',
                                    "aggregation": {
                                        "perSeriesAligner": "ALIGN_MAX",
                                        "alignmentPeriod": "60s"
                                    }
                                }
                            },
                            "plotType": "LINE"
                        }]
                    }
                },
                {
                    "title": "Core Banking PostgreSQL (Cloud SQL) CPU & Memory Load",
                    "xyChart": {
                        "dataSets": [{
                            "timeSeriesQuery": {
                                "timeSeriesFilter": {
                                    "filter": 'resource.type = "cloudsql_database" AND metric.type = "cloudsql.googleapis.com/database/cpu/utilization"',
                                    "aggregation": {
                                        "perSeriesAligner": "ALIGN_MEAN",
                                        "alignmentPeriod": "60s"
                                    }
                                }
                            },
                            "plotType": "LINE"
                        }]
                    }
                }
            ]
        }
    }

    temp_path = Path(__file__).resolve().parent / "_temp_dashboard.json"
    temp_path.write_text(json.dumps(dashboard_json, indent=2), encoding="utf-8")

    print("\n" + "=" * 80)
    print(f" DEPLOYING CLOUD MONITORING DASHBOARD TO GCP CONSOLE")
    print(f" Target Project: {project_id} ({environment})")
    print("=" * 80)

    try:
        cmd = [
            "gcloud", "monitoring", "dashboards", "create",
            f"--config-from-file={temp_path}",
            f"--project={project_id}"
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, check=False, shell=True)
        if result.returncode == 0:
            print("\n[SUCCESS] Cloud Monitoring Dashboard created successfully in GCP Console!")
            print(result.stdout.strip())
            print(f"\n👉 Direct GCP Console URL:")
            print(f"https://console.cloud.google.com/monitoring/dashboards?project={project_id}")
            return True
        else:
            print("\n[STDERR] Deployment output:")
            print(result.stderr.strip())
            return False
    finally:
        if temp_path.exists():
            temp_path.unlink()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Deploy Cloud Monitoring Dashboard")
    parser.add_argument("--project_id", default=None, help="Target GCP Project ID")
    parser.add_argument("--environment", default=None, help="Target Environment (dev, staging, prod)")
    args = parser.parse_args()

    success = deploy_monitoring_dashboard(project_id=args.project_id, environment=args.environment)
    sys.exit(0 if success else 1)
