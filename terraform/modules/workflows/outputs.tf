output "workflow_id" {
  value       = google_workflows_workflow.daily_banking_workflow.id
  description = "Cloud Workflows pipeline ID"
}

output "scheduler_job_name" {
  value       = google_cloud_scheduler_job.daily_eod_trigger.name
  description = "Cloud Scheduler trigger job name"
}
