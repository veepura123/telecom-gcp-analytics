resource "google_bigquery_dataset" "raw_dataset" {
  dataset_id = "telecom_raw"
  location   = var.region
}

resource "google_bigquery_dataset" "staging_dataset" {
  dataset_id = "telecom_staging"
  location   = var.region
}

resource "google_bigquery_dataset" "mart_dataset" {
  dataset_id = "telecom_mart"
  location   = var.region
}