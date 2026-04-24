resource "google_project_iam_member" "dataflow_admin" {
  project = var.project_id
  role    = "roles/dataflow.admin"
  member  = "serviceAccount:telecom-dataflow-sa@${var.project_id}.iam.gserviceaccount.com"
}

resource "google_project_iam_member" "storage_admin" {
  project = var.project_id
  role    = "roles/storage.admin"
  member  = "serviceAccount:telecom-dataflow-sa@${var.project_id}.iam.gserviceaccount.com"
}

resource "google_project_iam_member" "bigquery_admin" {
  project = var.project_id
  role    = "roles/bigquery.admin"
  member  = "serviceAccount:telecom-dataflow-sa@${var.project_id}.iam.gserviceaccount.com"
}

resource "google_project_iam_member" "pubsub_admin" {
  project = var.project_id
  role    = "roles/pubsub.admin"
  member  = "serviceAccount:telecom-dataflow-sa@${var.project_id}.iam.gserviceaccount.com"
}