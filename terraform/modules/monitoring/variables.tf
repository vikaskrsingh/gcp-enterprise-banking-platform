variable "project_id" {
  description = "GCP Project ID"
  type        = string
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
}

variable "dlq_subscription_name" {
  description = "Pub/Sub Dead Letter Queue Subscription Name for alerting"
  type        = string
}

variable "cloud_sql_instance_name" {
  description = "Cloud SQL Instance Name for monitoring database health"
  type        = string
}

variable "alert_notification_email" {
  description = "Email address for SRE / FinOps alerts"
  type        = string
  default     = "ops-alerts@bank-platform.internal"
}
