resource "google_service_account" "workflows_sa" {
  account_id   = "sa-workflows-orchestrator-${var.environment}"
  display_name = "Cloud Workflows Orchestration Service Account"
  project      = var.project_id
}

# Grant BigQuery, Dataproc, and Logging roles to Workflows Service Account
resource "google_project_iam_member" "workflows_roles" {
  for_each = toset([
    "roles/bigquery.jobUser",
    "roles/bigquery.dataEditor",
    "roles/dataproc.editor",
    "roles/logging.logWriter"
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.workflows_sa.email}"
}

# Deploy Cloud Workflows Pipeline
resource "google_workflows_workflow" "daily_banking_workflow" {
  name            = "daily-banking-pipeline-${var.environment}"
  region          = var.region
  project         = var.project_id
  description     = "Enterprise EOD Banking Orchestration: Datastream -> Dataproc -> BigQuery DQ -> SCD-2"
  service_account = google_service_account.workflows_sa.id

  source_contents = templatefile("${path.module}/../../../orchestration/workflows/daily_banking_pipeline.yaml", {
    project_id = var.project_id
    region     = var.region
  })
}

# Cloud Scheduler: Triggers Daily EOD Batch at 01:00 AM UTC
resource "google_cloud_scheduler_job" "daily_eod_trigger" {
  name             = "daily-eod-banking-trigger-${var.environment}"
  description      = "Nightly trigger for core banking EOD pipeline"
  schedule         = "0 1 * * *" # Daily at 01:00 AM UTC
  time_zone        = "UTC"
  region           = var.region
  project          = var.project_id
  attempt_deadline = "320s"

  http_target {
    http_method = "POST"
    uri         = "https://workflowexecutions.googleapis.com/v1/${google_workflows_workflow.daily_banking_workflow.id}/executions"

    oauth_token {
      service_account_email = google_service_account.workflows_sa.email
    }
  }
}
