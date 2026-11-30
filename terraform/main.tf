terraform {
  required_version = ">= 1.5.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.20.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
  zone    = var.zone
}

# 1. IAM & Service Accounts Module
module "iam" {
  source      = "./modules/iam"
  project_id  = var.project_id
  environment = var.environment
}

# 2. GCS Multi-Tier Data Lake Module
module "gcs" {
  source                 = "./modules/gcs"
  project_id             = var.project_id
  region                 = var.region
  environment            = var.environment
  retention_days_bronze  = var.retention_days_bronze
  retention_days_landing = var.retention_days_landing
}

# 3. Cloud Pub/Sub Streaming Message Bus Module
module "pubsub" {
  source      = "./modules/pubsub"
  project_id  = var.project_id
  environment = var.environment
}

# 4. BigQuery Enterprise Data Warehouse Module
module "bigquery" {
  source      = "./modules/bigquery"
  project_id  = var.project_id
  region      = var.region
  environment = var.environment
}

# 5. Cloud SQL PostgreSQL Operational Store (OLTP & CDC Source)
module "cloud_sql" {
  source                        = "./modules/cloud_sql"
  project_id                    = var.project_id
  region                        = var.region
  environment                   = var.environment
  cloud_sql_app_password        = var.cloud_sql_app_password
  cloud_sql_datastream_password = var.cloud_sql_datastream_password
}

# 6. Dataproc Autoscaling Policy (High-Volume Batch Scalability)
module "dataproc" {
  source      = "./modules/dataproc"
  project_id  = var.project_id
  region      = var.region
  environment = var.environment
}

# 7. Google Cloud Datastream (Serverless Change Data Capture from Cloud SQL to BigQuery)
module "datastream" {
  source              = "./modules/datastream"
  project_id          = var.project_id
  region              = var.region
  environment         = var.environment
  cloud_sql_ip        = module.cloud_sql.database_ip
  cloud_sql_database  = module.cloud_sql.database_name
  bigquery_dataset_id = module.bigquery.raw_dataset_id
}

# 8. Secret Manager - Secure Credential Store
module "secret_manager" {
  source                           = "./modules/secret_manager"
  project_id                       = var.project_id
  environment                      = var.environment
  cloud_sql_app_password           = var.cloud_sql_app_password
  cloud_sql_datastream_password    = var.cloud_sql_datastream_password
  functions_service_account_email  = module.iam.function_sa_email
  datastream_service_account_email = module.iam.dataproc_sa_email
}

# 9. Cloud Monitoring & Alerting Module (DLQ, Dataflow, Cloud SQL & Dashboards)
module "monitoring" {
  source                   = "./modules/monitoring"
  project_id               = var.project_id
  environment              = var.environment
  dlq_subscription_name    = module.pubsub.dlq_sub
  cloud_sql_instance_name  = module.cloud_sql.instance_name
  alert_notification_email = "ops-alerts@bank-platform.internal"
}

# 10. Dataplex & Data Catalog Governance Module (Data Lineage & PCI-DSS Tagging)
module "dataplex" {
  source      = "./modules/dataplex"
  project_id  = var.project_id
  region      = var.region
  environment = var.environment
}

# 11. Workflows & Cloud Scheduler Orchestration Module (Nightly 01:00 AM UTC EOD Trigger)
module "workflows" {
  source      = "./modules/workflows"
  project_id  = var.project_id
  region      = var.region
  environment = var.environment
}

