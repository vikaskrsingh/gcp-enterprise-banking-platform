# Landing Bucket (Temporary raw drop from external bank channels/SFTP)
resource "google_storage_bucket" "landing" {
  name                        = "${var.project_id}-lake-landing-${var.environment}"
  location                    = var.region
  project                     = var.project_id
  uniform_bucket_level_access = true
  force_destroy               = false

  lifecycle_rule {
    condition {
      age = var.retention_days_landing
    }
    action {
      type = "Delete"
    }
  }
}

# Bronze Bucket (Immutable raw historical logs and transaction streams)
resource "google_storage_bucket" "bronze" {
  name                        = "${var.project_id}-lake-bronze-${var.environment}"
  location                    = var.region
  project                     = var.project_id
  uniform_bucket_level_access = true
  versioning {
    enabled = true
  }

  lifecycle_rule {
    condition {
      age = var.retention_days_bronze
    }
    action {
      type          = "SetStorageClass"
      storage_class = "COLDLINE"
    }
  }
}

# Silver Bucket (Cleaned, validated, deduplicated, enriched data)
resource "google_storage_bucket" "silver" {
  name                        = "${var.project_id}-lake-silver-${var.environment}"
  location                    = var.region
  project                     = var.project_id
  uniform_bucket_level_access = true
}

# Gold Bucket (Curated feature stores, aggregated AML metrics, reconciled ledgers)
resource "google_storage_bucket" "gold" {
  name                        = "${var.project_id}-lake-gold-${var.environment}"
  location                    = var.region
  project                     = var.project_id
  uniform_bucket_level_access = true
}

# Artifacts Bucket (PySpark scripts, Beam templates, DAGs, ML models)
resource "google_storage_bucket" "artifacts" {
  name                        = "${var.project_id}-lake-artifacts-${var.environment}"
  location                    = var.region
  project                     = var.project_id
  uniform_bucket_level_access = true
  versioning {
    enabled = true
  }
}

