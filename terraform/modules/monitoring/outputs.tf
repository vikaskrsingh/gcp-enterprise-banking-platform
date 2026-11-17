output "notification_channel_id" {
  description = "Monitoring notification channel ID"
  value       = google_monitoring_notification_channel.ops_email.id
}

output "dashboard_id" {
  description = "Monitoring executive dashboard ID"
  value       = google_monitoring_dashboard.banking_executive_dashboard.id
}

output "dlq_alert_policy_id" {
  description = "DLQ spike alert policy ID"
  value       = google_monitoring_alert_policy.dlq_message_spike.id
}

output "dataflow_lag_alert_policy_id" {
  description = "Dataflow system lag alert policy ID"
  value       = google_monitoring_alert_policy.dataflow_system_lag.id
}
