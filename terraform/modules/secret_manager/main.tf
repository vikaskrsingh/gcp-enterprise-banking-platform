# Google Secret Manager - Secure Credential Store for Banking Platform

resource "google_secret_manager_secret" "cloud_sql_app_password" {
  secret_id = "bank-oltp-app-password-${var.environment}"
  project   = var.project_id

  replication {
    auto {}
  }

  labels = {
    environment = var.environment
    service     = "cloud-sql"
    managed_by  = "terraform"
  }
}

resource "google_secret_manager_secret_version" "cloud_sql_app_password_version" {
  secret      = google_secret_manager_secret.cloud_sql_app_password.id
  secret_data = var.cloud_sql_app_password
}

resource "google_secret_manager_secret" "cloud_sql_datastream_password" {
  secret_id = "bank-oltp-datastream-password-${var.environment}"
  project   = var.project_id

  replication {
    auto {}
  }

  labels = {
    environment = var.environment
    service     = "datastream"
    managed_by  = "terraform"
  }
}

resource "google_secret_manager_secret_version" "cloud_sql_datastream_password_version" {
  secret      = google_secret_manager_secret.cloud_sql_datastream_password.id
  secret_data = var.cloud_sql_datastream_password
}

# IAM: Grant Cloud Functions SA access to read application secrets
resource "google_secret_manager_secret_iam_member" "functions_app_password_access" {
  secret_id = google_secret_manager_secret.cloud_sql_app_password.secret_id
  project   = var.project_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${var.functions_service_account_email}"
}

# IAM: Grant Datastream / Dataflow SA access to read CDC credentials
resource "google_secret_manager_secret_iam_member" "datastream_password_access" {
  secret_id = google_secret_manager_secret.cloud_sql_datastream_password.secret_id
  project   = var.project_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${var.datastream_service_account_email}"
}
