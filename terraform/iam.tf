# ── Service accounts ──────────────────────────────────────────────────────────
resource "google_service_account" "dataflow_sa" {
  account_id   = var.dataflow_sa_name
  display_name = "Telecom Dataflow SA"
  project      = var.project_id
}

resource "google_service_account" "composer_sa" {
  account_id   = var.composer_sa_name
  display_name = "Telecom Composer SA"
  project      = var.project_id
}

# ── Dataflow SA — least-privilege ─────────────────────────────────────────────
locals {
  dataflow_roles = [
    "roles/dataflow.worker",
    "roles/storage.objectAdmin",
    "roles/bigquery.dataEditor",
    "roles/bigquery.jobUser",
    "roles/pubsub.subscriber",
  ]

  composer_roles = [
    "roles/composer.worker",
    "roles/dataflow.admin",
    "roles/storage.objectAdmin",
    "roles/bigquery.dataEditor",
    "roles/bigquery.jobUser",
    "roles/iam.serviceAccountUser",
  ]
}

resource "google_project_iam_member" "dataflow_sa_roles" {
  for_each = toset(local.dataflow_roles)

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.dataflow_sa.email}"
}

resource "google_project_iam_member" "composer_sa_roles" {
  for_each = toset(local.composer_roles)

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.composer_sa.email}"
}