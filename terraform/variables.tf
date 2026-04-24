variable "project_id" {
  type        = string
  description = "GCP project ID"
  default     = "telecom-analytics-platform"
}

variable "region" {
  type        = string
  description = "GCP region for all resources"
  default     = "us-central1"
}

variable "composer_image_version" {
  type        = string
  description = "Cloud Composer image version"
  default     = "composer-2.16.11-airflow-2.11.1"
}

variable "environment_size" {
  type        = string
  description = "Composer environment size: ENVIRONMENT_SIZE_SMALL/MEDIUM/LARGE"
  default     = "ENVIRONMENT_SIZE_SMALL"
}

variable "dataflow_sa_name" {
  type        = string
  description = "Dataflow service account name"
  default     = "telecom-dataflow-sa"
}

variable "composer_sa_name" {
  type        = string
  description = "Composer service account name"
  default     = "telecom-composer-sa"
}