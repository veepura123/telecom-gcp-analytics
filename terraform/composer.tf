resource "google_composer_environment" "telecom_composer" {
  name    = "telecom-composer"
  region  = var.region
  project = var.project_id

  config {
    software_config {
      image_version = var.composer_image_version
    }

    node_config {
      service_account = google_service_account.composer_sa.email
    }

    environment_size = var.environment_size

    workloads_config {
      scheduler {
        cpu        = 0.5
        memory_gb  = 2
        storage_gb = 1
        count      = 1
      }
      web_server {
        cpu       = 1
        memory_gb = 4
        storage_gb = 1
      }
      worker {
        cpu        = 0.5
        memory_gb  = 2
        storage_gb = 1
        min_count  = 1
        max_count  = 3
      }
    }
  }

  depends_on = [
    google_project_service.apis,
    google_project_iam_member.composer_sa_roles,
  ]
}
