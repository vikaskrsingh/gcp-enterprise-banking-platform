output "gcs_landing_bucket" {
  value = module.gcs.landing_bucket_name
}

output "gcs_bronze_bucket" {
  value = module.gcs.bronze_bucket_name
}

output "gcs_silver_bucket" {
  value = module.gcs.silver_bucket_name
}

output "gcs_gold_bucket" {
  value = module.gcs.gold_bucket_name
}

output "gcs_artifacts_bucket" {
  value = module.gcs.artifacts_bucket_name
}

output "pubsub_transactions_topic" {
  value = module.pubsub.transactions_topic
}

output "pubsub_fraud_alerts_topic" {
  value = module.pubsub.fraud_alerts_topic
}

output "pubsub_transactions_dlq" {
  value = module.pubsub.dlq_topic
}

output "bigquery_raw_dataset" {
  value = module.bigquery.raw_dataset_id
}

output "bigquery_dwh_dataset" {
  value = module.bigquery.dwh_dataset_id
}

output "bigquery_marts_dataset" {
  value = module.bigquery.marts_dataset_id
}

output "cloud_sql_connection_name" {
  value = module.cloud_sql.connection_name
}

output "cloud_sql_database_name" {
  value = module.cloud_sql.database_name
}

output "dataproc_autoscaling_policy" {
  value = module.dataproc.autoscaling_policy_name
}

output "datastream_source_profile_id" {
  description = "Datastream PostgreSQL source connection profile (stream created post-apply)"
  value       = module.datastream.source_profile_id
}

output "datastream_destination_profile_id" {
  description = "Datastream BigQuery destination connection profile"
  value       = module.datastream.destination_profile_id
}

output "secret_manager_app_password_id" {
  value = module.secret_manager.app_password_secret_id
}

output "secret_manager_datastream_password_id" {
  value = module.secret_manager.datastream_password_secret_id
}

output "monitoring_dashboard_id" {
  value = module.monitoring.dashboard_id
}

output "monitoring_dlq_alert_id" {
  value = module.monitoring.dlq_alert_policy_id
}

output "dataplex_lake_id" {
  value = module.dataplex.dataplex_lake_id
}

output "data_catalog_tag_template_id" {
  value = module.dataplex.tag_template_id
}

