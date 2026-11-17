# 1. Datasets
resource "google_bigquery_dataset" "raw" {
  dataset_id                  = "bank_raw_${var.environment}"
  friendly_name               = "Bank Raw Streaming & Staging Lakehouse Layer"
  location                    = "US"
  project                     = var.project_id
  default_table_expiration_ms = 7776000000 # 90 days for transient staging
}

resource "google_bigquery_dataset" "dwh" {
  dataset_id    = "bank_dwh_${var.environment}"
  friendly_name = "Bank Enterprise Core Data Warehouse (DWH)"
  location      = "US"
  project       = var.project_id
}

resource "google_bigquery_dataset" "marts" {
  dataset_id    = "bank_marts_${var.environment}"
  friendly_name = "Bank Business & AML Regulatory Data Marts"
  location      = "US"
  project       = var.project_id
}

# 2. Raw Streaming Ingestion Table
resource "google_bigquery_table" "raw_streaming_transactions" {
  dataset_id          = google_bigquery_dataset.raw.dataset_id
  table_id            = "streaming_transactions"
  project             = var.project_id
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "ingestion_timestamp"
  }

  clustering = ["account_id", "channel"]

  schema = <<EOF
[
  {"name": "transaction_id", "type": "STRING", "mode": "REQUIRED"},
  {"name": "account_id", "type": "STRING", "mode": "REQUIRED"},
  {"name": "customer_id", "type": "STRING", "mode": "REQUIRED"},
  {"name": "amount", "type": "NUMERIC", "mode": "REQUIRED"},
  {"name": "currency", "type": "STRING", "mode": "REQUIRED"},
  {"name": "transaction_type", "type": "STRING", "mode": "REQUIRED"},
  {"name": "channel", "type": "STRING", "mode": "REQUIRED"},
  {"name": "merchant_id", "type": "STRING", "mode": "NULLABLE"},
  {"name": "merchant_category_code", "type": "STRING", "mode": "NULLABLE"},
  {"name": "terminal_id", "type": "STRING", "mode": "NULLABLE"},
  {"name": "location_city", "type": "STRING", "mode": "NULLABLE"},
  {"name": "location_country", "type": "STRING", "mode": "NULLABLE"},
  {"name": "ip_address", "type": "STRING", "mode": "NULLABLE"},
  {"name": "device_fingerprint", "type": "STRING", "mode": "NULLABLE"},
  {"name": "event_timestamp", "type": "TIMESTAMP", "mode": "REQUIRED"},
  {"name": "ingestion_timestamp", "type": "TIMESTAMP", "mode": "REQUIRED"}
]
EOF
}

# 3. Core DWH Fact Transactions Table
resource "google_bigquery_table" "fact_transactions" {
  dataset_id          = google_bigquery_dataset.dwh.dataset_id
  table_id            = "fact_transactions"
  project             = var.project_id
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "transaction_timestamp"
  }

  clustering = ["account_id", "merchant_category_code"]

  schema = <<EOF
[
  {"name": "transaction_id", "type": "STRING", "mode": "REQUIRED"},
  {"name": "account_id", "type": "STRING", "mode": "REQUIRED"},
  {"name": "customer_id", "type": "STRING", "mode": "REQUIRED"},
  {"name": "amount", "type": "NUMERIC", "mode": "REQUIRED"},
  {"name": "currency", "type": "STRING", "mode": "REQUIRED"},
  {"name": "transaction_type", "type": "STRING", "mode": "REQUIRED"},
  {"name": "channel", "type": "STRING", "mode": "REQUIRED"},
  {"name": "merchant_id", "type": "STRING", "mode": "NULLABLE"},
  {"name": "merchant_category_code", "type": "STRING", "mode": "NULLABLE"},
  {"name": "location_city", "type": "STRING", "mode": "NULLABLE"},
  {"name": "location_country", "type": "STRING", "mode": "NULLABLE"},
  {"name": "is_international", "type": "BOOLEAN", "mode": "REQUIRED"},
  {"name": "transaction_timestamp", "type": "TIMESTAMP", "mode": "REQUIRED"},
  {"name": "created_at", "type": "TIMESTAMP", "mode": "REQUIRED"}
]
EOF
}

# 4. Core DWH Fact Fraud Alerts Table
resource "google_bigquery_table" "fact_fraud_alerts" {
  dataset_id          = google_bigquery_dataset.dwh.dataset_id
  table_id            = "fact_fraud_alerts"
  project             = var.project_id
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "alert_timestamp"
  }

  clustering = ["account_id", "alert_type"]

  schema = <<EOF
[
  {"name": "alert_id", "type": "STRING", "mode": "REQUIRED"},
  {"name": "transaction_id", "type": "STRING", "mode": "REQUIRED"},
  {"name": "account_id", "type": "STRING", "mode": "REQUIRED"},
  {"name": "customer_id", "type": "STRING", "mode": "REQUIRED"},
  {"name": "alert_type", "type": "STRING", "mode": "REQUIRED"},
  {"name": "risk_score", "type": "FLOAT", "mode": "REQUIRED"},
  {"name": "velocity_count_5m", "type": "INTEGER", "mode": "NULLABLE"},
  {"name": "velocity_amount_5m", "type": "NUMERIC", "mode": "NULLABLE"},
  {"name": "reason_codes", "type": "STRING", "mode": "REPEATED"},
  {"name": "status", "type": "STRING", "mode": "REQUIRED"},
  {"name": "sar_generated", "type": "BOOLEAN", "mode": "NULLABLE"},
  {"name": "alert_timestamp", "type": "TIMESTAMP", "mode": "REQUIRED"}
]
EOF
}

