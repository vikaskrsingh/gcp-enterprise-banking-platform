output "instance_name" {
  value = google_sql_database_instance.banking_oltp.name
}

output "connection_name" {
  value = google_sql_database_instance.banking_oltp.connection_name
}

output "database_name" {
  value = google_sql_database.banking_db.name
}

output "database_ip" {
  value = google_sql_database_instance.banking_oltp.public_ip_address
}

