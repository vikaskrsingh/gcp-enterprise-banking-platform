# ==============================================================================
# Google Cloud Dataplex & Data Catalog Governance Module
# ==============================================================================

# 1. Dataplex Lake: Centralized Banking Data Governance Domain
resource "google_dataplex_lake" "banking_lake" {
  name         = "banking-lake-${var.environment}"
  location     = var.region
  project      = var.project_id
  display_name = "Banking Enterprise Data Governance Lake"

  labels = {
    environment = var.environment
    domain      = "core-banking-aml"
    compliance  = "pci-dss-fincen"
  }
}

# 2. Dataplex Raw Zone (Bronze Lake Storage Assets)
resource "google_dataplex_zone" "raw_zone" {
  name         = "raw-lake-zone-${var.environment}"
  lake         = google_dataplex_lake.banking_lake.name
  location     = var.region
  project      = var.project_id
  type         = "RAW"
  display_name = "Raw Bronze Storage Zone"

  discovery_spec {
    enabled = true
  }

  resource_spec {
    location_type = "SINGLE_REGION"
  }
}

# 3. Dataplex Curated Zone (BigQuery Clean DWH & Regulatory Marts)
resource "google_dataplex_zone" "curated_zone" {
  name         = "curated-lake-zone-${var.environment}"
  lake         = google_dataplex_lake.banking_lake.name
  location     = var.region
  project      = var.project_id
  type         = "CURATED"
  display_name = "Curated Gold Marts & Serving Zone"

  discovery_spec {
    enabled = true
  }

  resource_spec {
    location_type = "SINGLE_REGION"
  }
}

# 4. Resource Manager Tag Key for Banking Compliance & PCI-DSS Governance
# Attaches governance labels to GCP resources for data classification and audit
resource "google_tags_tag_key" "data_classification" {
  parent      = "projects/${var.project_id}"
  short_name  = "data-classification-${var.environment}"
  description = "Banking data sensitivity classification (PCI-DSS / AML / Internal)"
}
