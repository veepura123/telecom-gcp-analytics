output "raw_bucket_name" {
  value = google_storage_bucket.raw_bucket.name
}

output "dead_letter_bucket_name" {
  value = google_storage_bucket.dead_letter_bucket.name
}

output "dataflow_temp_bucket_name" {
  value = google_storage_bucket.dataflow_temp_bucket.name
}