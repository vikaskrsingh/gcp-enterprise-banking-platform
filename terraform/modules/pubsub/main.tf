# 1. Dead Letter Queue Topic & Subscription
resource "google_pubsub_topic" "transactions_dlq" {
  name    = "bank-transactions-dlq-${var.environment}"
  project = var.project_id
}

resource "google_pubsub_subscription" "transactions_dlq_sub" {
  name    = "bank-transactions-dlq-sub-${var.environment}"
  topic   = google_pubsub_topic.transactions_dlq.name
  project = var.project_id

  message_retention_duration = "604800s" # 7 days
}

# 2. Main Raw Transactions Stream Topic
resource "google_pubsub_topic" "transactions_raw" {
  name    = "bank-transactions-raw-${var.environment}"
  project = var.project_id
}

# Subscription for Dataflow with Dead-Letter Policy
resource "google_pubsub_subscription" "transactions_raw_sub" {
  name    = "bank-transactions-raw-sub-${var.environment}"
  topic   = google_pubsub_topic.transactions_raw.name
  project = var.project_id

  ack_deadline_seconds       = 60
  message_retention_duration = "604800s" # 7 days
  retain_acked_messages      = false

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.transactions_dlq.id
    max_delivery_attempts = 5
  }
}

# 3. Real-Time Fraud & Anomaly Alerts Topic
resource "google_pubsub_topic" "fraud_alerts" {
  name    = "bank-fraud-alerts-${var.environment}"
  project = var.project_id
}

resource "google_pubsub_subscription" "fraud_alerts_sub" {
  name    = "bank-fraud-alerts-sub-${var.environment}"
  topic   = google_pubsub_topic.fraud_alerts.name
  project = var.project_id

  ack_deadline_seconds       = 30
  message_retention_duration = "604800s"
}

