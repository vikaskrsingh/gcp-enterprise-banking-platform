variable "project_id" {
  type = string
}

variable "region" {
  type = string
}

variable "environment" {
  type = string
}

variable "retention_days_bronze" {
  type    = number
  default = 365
}

variable "retention_days_landing" {
  type    = number
  default = 30
}

