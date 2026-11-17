# ==============================================================================
# Google Cloud Datastream: Serverless Change Data Capture (CDC)
# Continuously replicates Cloud SQL PostgreSQL changes to BigQuery with zero downtime
# ==============================================================================

# 1. Source Connection Profile (Cloud SQL PostgreSQL OLTP)
resource "google_datastream_connection_profile" "postgres_source" {
  connection_profile_id = "postgres-source-${var.environment}"
  location              = var.region
  display_name          = "Cloud SQL PostgreSQL Core Banking CDC Source"
  project               = var.project_id

  postgresql_profile {
    hostname = var.cloud_sql_ip
    port     = 5432
    username = var.db_username
    password = var.db_password
    database = var.cloud_sql_database
  }
}

# 2. Destination Connection Profile (BigQuery Lakehouse Layer)
resource "google_datastream_connection_profile" "bigquery_destination" {
  connection_profile_id = "bigquery-dest-${var.environment}"
  location              = var.region
  display_name          = "BigQuery Banking Lakehouse CDC Destination"
  project               = var.project_id

  bigquery_profile {}
}

# NOTE: google_datastream_stream is provisioned via post-apply script (scripts/datastream_activate.sh)
# GCP Datastream stream creation always validates PostgreSQL replication slot + publication existence.
# These must be created inside the source database first (scripts/datastream_postgres_setup.sql).
# Connection profiles (postgres_source + bigquery_destination) are managed by Terraform above.
