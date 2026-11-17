output "transactions_topic" {
  value = google_pubsub_topic.transactions_raw.name
}

output "transactions_topic_id" {
  value = google_pubsub_topic.transactions_raw.id
}

output "transactions_sub" {
  value = google_pubsub_subscription.transactions_raw_sub.name
}

output "fraud_alerts_topic" {
  value = google_pubsub_topic.fraud_alerts.name
}

output "fraud_alerts_topic_id" {
  value = google_pubsub_topic.fraud_alerts.id
}

output "dlq_topic" {
  value = google_pubsub_topic.transactions_dlq.name
}

output "dlq_sub" {
  value = google_pubsub_subscription.transactions_dlq_sub.name
}

