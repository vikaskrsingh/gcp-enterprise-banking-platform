output "app_password_secret_id" {
  description = "Secret Manager secret ID for Cloud SQL app password"
  value       = google_secret_manager_secret.cloud_sql_app_password.secret_id
}

output "datastream_password_secret_id" {
  description = "Secret Manager secret ID for Datastream CDC password"
  value       = google_secret_manager_secret.cloud_sql_datastream_password.secret_id
}

output "app_password_secret_version" {
  description = "Latest secret version for Cloud SQL app password"
  value       = google_secret_manager_secret_version.cloud_sql_app_password_version.id
}

output "datastream_password_secret_version" {
  description = "Latest secret version for Datastream CDC password"
  value       = google_secret_manager_secret_version.cloud_sql_datastream_password_version.id
}
