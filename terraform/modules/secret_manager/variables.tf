variable "project_id" {
  description = "GCP Project ID"
  type        = string
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
}

variable "cloud_sql_app_password" {
  description = "Password for the Cloud SQL application user"
  type        = string
  sensitive   = true
}

variable "cloud_sql_datastream_password" {
  description = "Password for the Cloud SQL Datastream CDC user"
  type        = string
  sensitive   = true
}

variable "functions_service_account_email" {
  description = "Service account email for Cloud Functions to grant secret access"
  type        = string
  default     = ""
}

variable "datastream_service_account_email" {
  description = "Service account email for Datastream/Dataflow to grant secret access"
  type        = string
  default     = ""
}
