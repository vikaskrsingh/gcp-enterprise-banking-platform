"""
Centralized Multi-Environment Configuration Loader for GCP Banking Platform
Resolves project IDs, regions, environments, and credentials dynamically from:
1. Explicit CLI arguments / Function parameters
2. Environment variables (GCP_ENV, GCP_PROJECT, GCP_REGION, POSTGRES_HOST, etc.)
3. Active gcloud config default project
4. config/project_config.yaml (dev, staging, prod blocks)
"""

import os
import subprocess
from pathlib import Path
from typing import Any, Dict, Optional
import yaml

CONFIG_DIR = Path(__file__).resolve().parent
PROJECT_CONFIG_PATH = CONFIG_DIR / "project_config.yaml"


def get_active_gcloud_project() -> Optional[str]:
    """Retrieve active GCP project from gcloud CLI if available."""
    try:
        res = subprocess.run(
            ["gcloud", "config", "get-value", "project"],
            capture_output=True,
            text=True,
            check=False,
            timeout=5
        )
        val = res.stdout.strip()
        if val and val != "(unset)":
            return val
    except Exception:
        pass
    return None


def load_yaml_config() -> dict:
    """Load config/project_config.yaml if present."""
    if PROJECT_CONFIG_PATH.exists():
        try:
            with open(PROJECT_CONFIG_PATH, "r", encoding="utf-8") as f:
                return yaml.safe_load(f) or {}
        except Exception:
            return {}
    return {}


class PlatformConfig:
    """
    Environment-aware configuration manager.
    Dynamically switches parameters (datasets, tiers, buckets, worker pools)
    based on the target environment: 'dev', 'staging', or 'prod'.
    """

    def __init__(
        self,
        project_id: Optional[str] = None,
        region: Optional[str] = None,
        environment: Optional[str] = None
    ):
        raw_yaml = load_yaml_config()
        envs = raw_yaml.get("environments", {})

        # 1. Resolve Environment ('dev', 'staging', or 'prod')
        cli_or_env_var = environment or os.environ.get("GCP_ENV") or os.environ.get("ENVIRONMENT")
        if cli_or_env_var:
            self.environment = cli_or_env_var.lower()
        else:
            active_proj = project_id or os.environ.get("GCP_PROJECT") or get_active_gcloud_project() or ""
            if "prod" in active_proj:
                self.environment = "prod"
            elif "staging" in active_proj:
                self.environment = "staging"
            else:
                self.environment = raw_yaml.get("default_environment", "dev")

        # Extract environment-specific block (fallback to dev if unknown)
        env_config: Dict[str, Any] = envs.get(self.environment, envs.get("dev", {}))
        yaml_proj = env_config.get("project", {})
        yaml_storage = env_config.get("storage", {})
        yaml_pubsub = env_config.get("pubsub", {})
        yaml_bq = env_config.get("bigquery", {})
        yaml_sql = env_config.get("cloud_sql", {})
        yaml_dataproc = env_config.get("dataproc", {})
        yaml_dataflow = env_config.get("dataflow", {})
        yaml_functions = env_config.get("functions", {})

        # 2. Resolve Project ID & Region
        self.project_id: str = (
            project_id
            or os.environ.get("GCP_PROJECT")
            or os.environ.get("GOOGLE_CLOUD_PROJECT")
            or get_active_gcloud_project()
            or yaml_proj.get("id")
            or f"bank-data-platform-{self.environment}"
        )

        self.region: str = (
            region
            or os.environ.get("GCP_REGION")
            or os.environ.get("GOOGLE_CLOUD_REGION")
            or yaml_proj.get("region")
            or "us-central1"
        )

        self.zone: str = yaml_proj.get("zone", f"{self.region}-a")

        # 3. Environment-Aware Storage Buckets
        self.landing_bucket: str = os.environ.get(
            "LANDING_BUCKET",
            yaml_storage.get("landing_bucket", "{project_id}-lake-landing-{env}").format(
                project_id=self.project_id, env=self.environment
            )
        )
        self.bronze_bucket: str = os.environ.get(
            "BRONZE_BUCKET",
            yaml_storage.get("bronze_bucket", "{project_id}-lake-bronze-{env}").format(
                project_id=self.project_id, env=self.environment
            )
        )
        self.silver_bucket: str = os.environ.get(
            "SILVER_BUCKET",
            yaml_storage.get("silver_bucket", "{project_id}-lake-silver-{env}").format(
                project_id=self.project_id, env=self.environment
            )
        )
        self.gold_bucket: str = os.environ.get(
            "GOLD_BUCKET",
            yaml_storage.get("gold_bucket", "{project_id}-lake-gold-{env}").format(
                project_id=self.project_id, env=self.environment
            )
        )
        self.artifacts_bucket: str = os.environ.get(
            "ARTIFACTS_BUCKET",
            yaml_storage.get("artifacts_bucket", "{project_id}-lake-artifacts-{env}").format(
                project_id=self.project_id, env=self.environment
            )
        )

        # 4. Environment-Aware Pub/Sub Topics
        self.transactions_topic_name: str = yaml_pubsub.get("transactions_topic", f"bank-transactions-raw-{self.environment}")
        self.dlq_topic_name: str = yaml_pubsub.get("dlq_topic", f"bank-transactions-dlq-{self.environment}")
        self.fraud_alerts_topic_name: str = yaml_pubsub.get("fraud_alerts_topic", f"bank-fraud-alerts-{self.environment}")

        self.transactions_topic: str = os.environ.get(
            "PUBSUB_TOPIC", f"projects/{self.project_id}/topics/{self.transactions_topic_name}"
        )
        self.dlq_topic: str = os.environ.get(
            "DLQ_TOPIC", f"projects/{self.project_id}/topics/{self.dlq_topic_name}"
        )
        self.fraud_alerts_topic: str = os.environ.get(
            "FRAUD_ALERTS_TOPIC", f"projects/{self.project_id}/topics/{self.fraud_alerts_topic_name}"
        )

        # 5. Environment-Aware BigQuery Datasets
        self.raw_dataset: str = os.environ.get("RAW_DATASET", yaml_bq.get("raw_dataset", f"bank_raw_{self.environment}"))
        self.dwh_dataset: str = os.environ.get("DWH_DATASET", yaml_bq.get("dwh_dataset", f"bank_dwh_{self.environment}"))
        self.marts_dataset: str = os.environ.get("MARTS_DATASET", yaml_bq.get("marts_dataset", f"bank_marts_{self.environment}"))
        self.bq_location: str = yaml_bq.get("location", "US")

        # 6. Environment-Aware Database Settings (Sizing changes by tier)
        self.db_instance: str = yaml_sql.get("instance_name", f"bank-oltp-postgres-{self.environment}")
        self.db_tier: str = yaml_sql.get("tier", "db-f1-micro" if self.environment == "dev" else "db-custom-4-15360")
        self.db_deletion_protection: bool = yaml_sql.get("deletion_protection", (self.environment == "prod"))
        self.db_host: Optional[str] = os.environ.get("POSTGRES_HOST")
        self.db_port: int = int(os.environ.get("POSTGRES_PORT", "5432"))
        self.db_name: str = os.environ.get("POSTGRES_DB", yaml_sql.get("database_name", "core_banking"))
        self.db_user: str = os.environ.get("POSTGRES_USER", "postgres")
        self.db_pass: str = os.environ.get("POSTGRES_PASSWORD", "SecurePostgresPassword2026!")

        # 7. Environment-Aware Compute & Cluster Sizing
        self.dataproc_num_workers: int = yaml_dataproc.get("num_workers", 2 if self.environment == "dev" else 6)
        self.dataproc_use_spot: bool = yaml_dataproc.get("use_spot_vms", (self.environment != "prod"))
        self.dataflow_max_workers: int = yaml_dataflow.get("max_num_workers", 2 if self.environment == "dev" else 50)
        self.functions_min_instances: int = yaml_functions.get("min_instances", 0 if self.environment == "dev" else 2)
        self.functions_max_instances: int = yaml_functions.get("max_instances", 5 if self.environment == "dev" else 100)

        # 8. Service URLs
        self.ingestor_url: Optional[str] = os.environ.get("INGESTOR_URL")

    def for_environment(self, environment: str) -> "PlatformConfig":
        """Instantiate configuration explicitly for a chosen environment."""
        return PlatformConfig(project_id=self.project_id, region=self.region, environment=environment)


# Global default instance
config = PlatformConfig()
