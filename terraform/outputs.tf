# Storage
output "raw_bucket_name" {
  description = "GCS bucket for raw CSV input files"
  value       = google_storage_bucket.raw_bucket.name
}

output "dead_letter_bucket_name" {
  description = "GCS bucket for invalid/rejected records"
  value       = google_storage_bucket.dead_letter_bucket.name
}

output "dataflow_temp_bucket_name" {
  description = "GCS bucket for Dataflow temp and staging files"
  value       = google_storage_bucket.dataflow_temp_bucket.name
}

output "tf_state_bucket_name" {
  description = "GCS bucket for Terraform remote state"
  value       = google_storage_bucket.tf_state_bucket.name
}

# BigQuery
output "bq_raw_dataset" {
  description = "BigQuery raw dataset ID"
  value       = google_bigquery_dataset.raw_dataset.dataset_id
}

output "bq_staging_dataset" {
  description = "BigQuery staging dataset ID"
  value       = google_bigquery_dataset.staging_dataset.dataset_id
}

output "bq_mart_dataset" {
  description = "BigQuery mart dataset ID"
  value       = google_bigquery_dataset.mart_dataset.dataset_id
}

# Composer
output "composer_dag_gcs_prefix" {
  description = "GCS prefix where DAG files must be deployed"
  value       = google_composer_environment.telecom_composer.config[0].dag_gcs_prefix
}

output "composer_airflow_uri" {
  description = "Airflow web UI URL"
  value       = google_composer_environment.telecom_composer.config[0].airflow_uri
}

# Service accounts
output "dataflow_sa_email" {
  description = "Dataflow service account email"
  value       = google_service_account.dataflow_sa.email
}

output "composer_sa_email" {
  description = "Composer service account email"
  value       = google_service_account.composer_sa.email
}