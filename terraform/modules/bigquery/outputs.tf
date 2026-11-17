output "raw_dataset_id" {
  value = google_bigquery_dataset.raw.dataset_id
}

output "dwh_dataset_id" {
  value = google_bigquery_dataset.dwh.dataset_id
}

output "marts_dataset_id" {
  value = google_bigquery_dataset.marts.dataset_id
}

output "raw_streaming_table_id" {
  value = "${google_bigquery_dataset.raw.dataset_id}.${google_bigquery_table.raw_streaming_transactions.table_id}"
}

output "fact_transactions_table_id" {
  value = "${google_bigquery_dataset.dwh.dataset_id}.${google_bigquery_table.fact_transactions.table_id}"
}

output "fact_fraud_alerts_table_id" {
  value = "${google_bigquery_dataset.dwh.dataset_id}.${google_bigquery_table.fact_fraud_alerts.table_id}"
}

