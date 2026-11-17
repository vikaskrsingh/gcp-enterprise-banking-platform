output "source_profile_id" {
  description = "Datastream PostgreSQL source connection profile ID"
  value       = google_datastream_connection_profile.postgres_source.id
}

output "destination_profile_id" {
  description = "Datastream BigQuery destination connection profile ID"
  value       = google_datastream_connection_profile.bigquery_destination.id
}

# stream_id and stream_name are provisioned post-apply via scripts/datastream_activate.sh
# after PostgreSQL replication slot and publication are created
