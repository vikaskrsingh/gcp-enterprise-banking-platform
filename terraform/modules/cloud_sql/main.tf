# Cloud SQL PostgreSQL Instance (Core Banking OLTP Operational Store)
resource "google_sql_database_instance" "banking_oltp" {
  name             = "bank-oltp-postgres-${var.environment}"
  database_version = "POSTGRES_15"
  region           = var.region
  project          = var.project_id
  deletion_protection = false

  settings {
    tier = "db-custom-2-7680"
    availability_type = "REGIONAL" # High Availability

    backup_configuration {
      enabled                        = true
      point_in_time_recovery_enabled = true
      start_time                     = "02:00"
    }

    ip_configuration {
      ipv4_enabled    = true
      require_ssl     = false # Datastream uses password auth over SSL-capable connection

      # Datastream public IP ranges for us-central1 (CDC connectivity)
      # See: https://cloud.google.com/datastream/docs/ip-allowlists-and-firewall-rules
      authorized_networks {
        name  = "datastream-us-central1-1"
        value = "34.72.28.29/32"
      }
      authorized_networks {
        name  = "datastream-us-central1-2"
        value = "34.67.234.134/32"
      }
      authorized_networks {
        name  = "datastream-us-central1-3"
        value = "34.67.6.157/32"
      }
      authorized_networks {
        name  = "datastream-us-central1-4"
        value = "34.72.239.218/32"
      }
      authorized_networks {
        name  = "datastream-us-central1-5"
        value = "34.71.242.81/32"
      }
    }

    database_flags {
      # Enable Logical Replication for Datastream CDC
      name  = "cloudsql.logical_decoding"
      value = "on"
    }
  }
}

# Core Banking Database
resource "google_sql_database" "banking_db" {
  name     = "core_banking"
  instance = google_sql_database_instance.banking_oltp.name
  project  = var.project_id
}

# Operational Application User
resource "google_sql_user" "app_user" {
  name     = "banking_app_user"
  instance = google_sql_database_instance.banking_oltp.name
  password = var.cloud_sql_app_password
  project  = var.project_id
}

# Datastream CDC User
resource "google_sql_user" "datastream_user" {
  name     = "datastream_cdc_user"
  instance = google_sql_database_instance.banking_oltp.name
  password = var.cloud_sql_datastream_password
  project  = var.project_id
}

