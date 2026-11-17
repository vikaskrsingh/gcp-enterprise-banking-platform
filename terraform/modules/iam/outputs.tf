output "dataflow_sa_email" {
  value = google_service_account.dataflow_sa.email
}

output "dataproc_sa_email" {
  value = google_service_account.dataproc_sa.email
}

output "function_sa_email" {
  value = google_service_account.function_sa.email
}

