variable "project_id" {
  type = string
}

variable "region" {
  type = string
}

variable "environment" {
  type = string
}

variable "cloud_sql_app_password" {
  description = "Password for the banking application Cloud SQL user (sourced from Secret Manager)"
  type        = string
  sensitive   = true
}

variable "cloud_sql_datastream_password" {
  description = "Password for the Datastream CDC Cloud SQL user (sourced from Secret Manager)"
  type        = string
  sensitive   = true
}

