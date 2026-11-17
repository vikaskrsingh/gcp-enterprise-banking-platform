variable "project_id" {
  description = "The GCP Project ID"
  type        = string
  default     = "bank-data-platform-prod"
}

variable "region" {
  description = "The default GCP region for resources"
  type        = string
  default     = "us-central1"
}

variable "zone" {
  description = "The default GCP zone"
  type        = string
  default     = "us-central1-a"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "prod"
}

variable "retention_days_bronze" {
  description = "Lifecycle retention days for raw/bronze storage"
  type        = number
  default     = 365
}

variable "retention_days_landing" {
  description = "Lifecycle retention days for landing bucket files"
  type        = number
  default     = 30
}

variable "cloud_sql_app_password" {
  description = "Password for the Cloud SQL application user"
  type        = string
  sensitive   = true
  default     = "SecureBankAppPassword2026!"
}

variable "cloud_sql_datastream_password" {
  description = "Password for the Cloud SQL Datastream CDC user"
  type        = string
  sensitive   = true
  default     = "SecureDatastreamPassword2026!"
}

