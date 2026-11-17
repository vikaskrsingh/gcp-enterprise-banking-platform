variable "project_id" {
  description = "GCP Project ID"
  type        = string
}

variable "region" {
  description = "GCP Region for Datastream"
  type        = string
}

variable "environment" {
  description = "Environment identifier (dev, staging, prod)"
  type        = string
}

variable "cloud_sql_ip" {
  description = "Public or Private IP address of the Cloud SQL PostgreSQL instance"
  type        = string
}

variable "cloud_sql_database" {
  description = "Core banking database name in Cloud SQL"
  type        = string
  default     = "core_banking"
}

variable "db_username" {
  description = "PostgreSQL user for Datastream logical decoding"
  type        = string
  default     = "datastream_cdc_user"
}

variable "db_password" {
  description = "Password for the Datastream user"
  type        = string
  sensitive   = true
  default     = "SecureDatastreamPassword2026!"
}

variable "bigquery_dataset_id" {
  description = "Target BigQuery raw dataset ID for CDC tables"
  type        = string
}

