resource "google_bigquery_dataset" "raw_dataset" {
  dataset_id                 = "telecom_raw"
  friendly_name              = "Telecom Raw"
  description                = "Raw ingested records from Dataflow batch pipelines"
  location                   = var.region
  delete_contents_on_destroy = false

  depends_on = [google_project_service.apis]
}

resource "google_bigquery_dataset" "staging_dataset" {
  dataset_id                 = "telecom_staging"
  friendly_name              = "Telecom Staging"
  description                = "Deduplicated and normalised staging tables"
  location                   = var.region
  delete_contents_on_destroy = false

  depends_on = [google_project_service.apis]
}

resource "google_bigquery_dataset" "mart_dataset" {
  dataset_id                 = "telecom_mart"
  friendly_name              = "Telecom Mart"
  description                = "Dimension and fact tables for analytics"
  location                   = var.region
  delete_contents_on_destroy = false

  depends_on = [google_project_service.apis]
}