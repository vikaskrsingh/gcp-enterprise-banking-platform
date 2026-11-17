# ==============================================================================
# Google Cloud Monitoring & Alerting Module for Banking Platform
# ==============================================================================

# 1. Notification Channel for Security & Operations Incident Response
resource "google_monitoring_notification_channel" "ops_email" {
  display_name = "Banking Platform SRE & FinOps Team (${var.environment})"
  project      = var.project_id
  type         = "email"

  labels = {
    email_address = var.alert_notification_email
  }
}

# 2. Alert Policy: Pub/Sub Dead Letter Queue (DLQ) Message Accumulation
resource "google_monitoring_alert_policy" "dlq_message_spike" {
  display_name = "CRITICAL: DLQ Backlog Detected [${var.environment}]"
  project      = var.project_id
  combiner     = "OR"
  severity     = "CRITICAL"

  conditions {
    display_name = "DLQ unacknowledged messages > 0"

    condition_threshold {
      filter          = "resource.type = \"pubsub_subscription\" AND resource.labels.subscription_id = \"${var.dlq_subscription_name}\" AND metric.type = \"pubsub.googleapis.com/subscription/num_undelivered_messages\""
      duration        = "60s"
      comparison      = "COMPARISON_GT"
      threshold_value = 0

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  notification_channels = [google_monitoring_notification_channel.ops_email.name]

  documentation {
    content   = "One or more malformed or corrupted transactions failed processing and landed in the Dead Letter Queue (DLQ). Immediate audit required in quarantine table."
    mime_type = "text/markdown"
  }
}

# 3. Alert Policy: Dataflow Streaming Pipeline System Lag (> 300s)
resource "google_monitoring_alert_policy" "dataflow_system_lag" {
  display_name = "WARNING: Dataflow Fraud Detector System Lag > 5m [${var.environment}]"
  project      = var.project_id
  combiner     = "OR"
  severity     = "WARNING"

  conditions {
    display_name = "Dataflow system lag exceeds 300 seconds"

    condition_threshold {
      filter          = "resource.type = \"dataflow_job\" AND metric.type = \"dataflow.googleapis.com/job/system_lag\""
      duration        = "180s"
      comparison      = "COMPARISON_GT"
      threshold_value = 300

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  notification_channels = [google_monitoring_notification_channel.ops_email.name]

  documentation {
    content   = "The streaming fraud detection pipeline is experiencing high watermark backlog. Check for upstream Pub/Sub spikes or BigQuery streaming buffer throttling."
    mime_type = "text/markdown"
  }
}

# 4. Alert Policy: Cloud SQL OLTP Database CPU Saturation (> 85%)
resource "google_monitoring_alert_policy" "cloud_sql_high_cpu" {
  display_name = "WARNING: Cloud SQL Core Banking CPU Saturation [${var.environment}]"
  project      = var.project_id
  combiner     = "OR"
  severity     = "WARNING"

  conditions {
    display_name = "Cloud SQL CPU utilization > 85%"

    condition_threshold {
      filter          = "resource.type = \"cloudsql_database\" AND resource.labels.database_id = \"${var.project_id}:${var.cloud_sql_instance_name}\" AND metric.type = \"cloudsql.googleapis.com/database/cpu/utilization\""
      duration        = "300s"
      comparison      = "COMPARISON_GT"
      threshold_value = 0.85

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MEAN"
      }
    }
  }

  notification_channels = [google_monitoring_notification_channel.ops_email.name]

  documentation {
    content   = "Core banking PostgreSQL instance CPU exceeds 85% for 5 minutes. Verify Datastream logical decoding slots and active OLTP connection pools."
    mime_type = "text/markdown"
  }
}

# 5. Alert Policy: Cloud Functions Ingestor Error Rate
resource "google_monitoring_alert_policy" "functions_error_rate" {
  display_name = "ERROR: Ingestion Cloud Functions Failure Rate [${var.environment}]"
  project      = var.project_id
  combiner     = "OR"
  severity     = "ERROR"

  conditions {
    display_name = "Execution failure count > 5 in 5m"

    condition_threshold {
      filter          = "resource.type = \"cloud_function\" AND metric.type = \"cloudfunctions.googleapis.com/function/execution_count\" AND metric.labels.status != \"ok\""
      duration        = "300s"
      comparison      = "COMPARISON_GT"
      threshold_value = 5

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_RATE"
      }
    }
  }

  notification_channels = [google_monitoring_notification_channel.ops_email.name]
}

# 6. Executive Cloud Monitoring Dashboard (JSON Grid)
resource "google_monitoring_dashboard" "banking_executive_dashboard" {
  project        = var.project_id
  dashboard_json = jsonencode({
    displayName = "Banking Platform Executive Health & Telemetry [${var.environment}]"
    gridLayout = {
      columns = "2"
      widgets = [
        {
          title = "Real-Time Streaming Transaction Throughput (Pub/Sub)"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"pubsub.googleapis.com/topic/send_message_operation_count\" resource.type=\"pubsub_topic\""
                  aggregation = {
                    perSeriesAligner   = "ALIGN_RATE"
                    alignmentPeriod    = "60s"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        },
        {
          title = "Dataflow Real-Time Fraud Detector Watermark Lag"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"dataflow.googleapis.com/job/system_lag\" resource.type=\"dataflow_job\""
                  aggregation = {
                    perSeriesAligner   = "ALIGN_MAX"
                    alignmentPeriod    = "60s"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        },
        {
          title = "Dead Letter Queue (DLQ) Undelivered Message Volume"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"pubsub.googleapis.com/subscription/num_undelivered_messages\" resource.type=\"pubsub_subscription\" resource.labels.subscription_id=\"${var.dlq_subscription_name}\""
                  aggregation = {
                    perSeriesAligner   = "ALIGN_MAX"
                    alignmentPeriod    = "60s"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        },
        {
          title = "Core Banking OLTP (Cloud SQL) CPU Utilization"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"cloudsql.googleapis.com/database/cpu/utilization\" resource.type=\"cloudsql_database\""
                  aggregation = {
                    perSeriesAligner   = "ALIGN_MEAN"
                    alignmentPeriod    = "60s"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        }
      ]
    }
  })
}
