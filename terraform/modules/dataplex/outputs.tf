output "dataplex_lake_id" {
  description = "Dataplex Lake ID"
  value       = google_dataplex_lake.banking_lake.id
}

output "tag_template_id" {
  description = "Resource Manager Tag Key ID for data classification governance"
  value       = google_tags_tag_key.data_classification.id
}

output "raw_zone_id" {
  description = "Dataplex Raw Storage Zone ID"
  value       = google_dataplex_zone.raw_zone.id
}

output "curated_zone_id" {
  description = "Dataplex Curated Gold Zone ID"
  value       = google_dataplex_zone.curated_zone.id
}
