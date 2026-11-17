output "landing_bucket_name" {
  value = google_storage_bucket.landing.name
}

output "bronze_bucket_name" {
  value = google_storage_bucket.bronze.name
}

output "silver_bucket_name" {
  value = google_storage_bucket.silver.name
}

output "gold_bucket_name" {
  value = google_storage_bucket.gold.name
}

output "artifacts_bucket_name" {
  value = google_storage_bucket.artifacts.name
}

