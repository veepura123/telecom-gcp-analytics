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

resource "google_bigquery_dataset" "streaming_dataset" {
  dataset_id                 = "telecom_streaming"
  friendly_name              = "Telecom Streaming"
  description                = "Real-time recharge events and windowed aggregates from Dataflow streaming pipeline"
  location                   = var.region
  delete_contents_on_destroy = false

  depends_on = [google_project_service.apis]
}

resource "google_bigquery_table" "streaming_recharge_raw" {
  dataset_id          = google_bigquery_dataset.streaming_dataset.dataset_id
  table_id            = "streaming_recharge_raw"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "ingestion_ts"
  }

  schema = jsonencode([
    { name = "transaction_id", type = "STRING",    mode = "REQUIRED" },
    { name = "customer_id",    type = "STRING",    mode = "REQUIRED" },
    { name = "amount",         type = "FLOAT",     mode = "NULLABLE" },
    { name = "payment_method", type = "STRING",    mode = "NULLABLE" },
    { name = "recharge_date",  type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "status",         type = "STRING",    mode = "NULLABLE" },
    { name = "source",         type = "STRING",    mode = "NULLABLE" },
    { name = "ingestion_ts",   type = "TIMESTAMP", mode = "NULLABLE" },
  ])

  depends_on = [google_bigquery_dataset.streaming_dataset]
}

resource "google_bigquery_table" "streaming_cdr_raw" {
  dataset_id          = google_bigquery_dataset.streaming_dataset.dataset_id
  table_id            = "streaming_cdr_raw"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "ingestion_ts"
  }

  schema = jsonencode([
    { name = "cdr_id",                type = "STRING",    mode = "REQUIRED" },
    { name = "caller_number",         type = "STRING",    mode = "NULLABLE" },
    { name = "receiver_number",       type = "STRING",    mode = "NULLABLE" },
    { name = "call_start_time",       type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "call_duration_seconds", type = "INTEGER",   mode = "NULLABLE" },
    { name = "call_type",             type = "STRING",    mode = "NULLABLE" },
    { name = "cell_tower_id",         type = "STRING",    mode = "NULLABLE" },
    { name = "call_cost",             type = "FLOAT",     mode = "NULLABLE" },
    { name = "source",                type = "STRING",    mode = "NULLABLE" },
    { name = "ingestion_ts",          type = "TIMESTAMP", mode = "NULLABLE" },
  ])

  depends_on = [google_bigquery_dataset.streaming_dataset]
}

resource "google_bigquery_table" "streaming_cdr_agg" {
  dataset_id          = google_bigquery_dataset.streaming_dataset.dataset_id
  table_id            = "streaming_cdr_agg"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "window_start"
  }

  schema = jsonencode([
    { name = "window_start",           type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "window_end",             type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "call_type",              type = "STRING",    mode = "REQUIRED" },
    { name = "cell_tower_id",          type = "STRING",    mode = "NULLABLE" },
    { name = "total_calls",            type = "INTEGER",   mode = "NULLABLE" },
    { name = "total_duration_seconds", type = "INTEGER",   mode = "NULLABLE" },
    { name = "total_cost",             type = "FLOAT",     mode = "NULLABLE" },
    { name = "unique_callers",         type = "INTEGER",   mode = "NULLABLE" },
    { name = "computed_ts",            type = "TIMESTAMP", mode = "NULLABLE" },
  ])

  depends_on = [google_bigquery_dataset.streaming_dataset]
}

resource "google_bigquery_table" "streaming_sms_raw" {
  dataset_id          = google_bigquery_dataset.streaming_dataset.dataset_id
  table_id            = "streaming_sms_raw"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "ingestion_ts"
  }

  schema = jsonencode([
    { name = "sms_id",          type = "STRING",    mode = "REQUIRED" },
    { name = "sender_number",   type = "STRING",    mode = "NULLABLE" },
    { name = "receiver_number", type = "STRING",    mode = "NULLABLE" },
    { name = "sent_at",         type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "message_length",  type = "INTEGER",   mode = "NULLABLE" },
    { name = "sms_type",        type = "STRING",    mode = "NULLABLE" },
    { name = "status",          type = "STRING",    mode = "NULLABLE" },
    { name = "cell_tower_id",   type = "STRING",    mode = "NULLABLE" },
    { name = "source",          type = "STRING",    mode = "NULLABLE" },
    { name = "ingestion_ts",    type = "TIMESTAMP", mode = "NULLABLE" },
  ])

  depends_on = [google_bigquery_dataset.streaming_dataset]
}

resource "google_bigquery_table" "streaming_sms_agg" {
  dataset_id          = google_bigquery_dataset.streaming_dataset.dataset_id
  table_id            = "streaming_sms_agg"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "window_start"
  }

  schema = jsonencode([
    { name = "window_start",       type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "window_end",         type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "sms_type",           type = "STRING",    mode = "REQUIRED" },
    { name = "total_sms",          type = "INTEGER",   mode = "NULLABLE" },
    { name = "delivered_sms",      type = "INTEGER",   mode = "NULLABLE" },
    { name = "failed_sms",         type = "INTEGER",   mode = "NULLABLE" },
    { name = "delivery_rate_pct",  type = "FLOAT",     mode = "NULLABLE" },
    { name = "avg_message_length", type = "FLOAT",     mode = "NULLABLE" },
    { name = "unique_senders",     type = "INTEGER",   mode = "NULLABLE" },
    { name = "computed_ts",        type = "TIMESTAMP", mode = "NULLABLE" },
  ])

  depends_on = [google_bigquery_dataset.streaming_dataset]
}

resource "google_bigquery_table" "streaming_recharge_agg" {
  dataset_id          = google_bigquery_dataset.streaming_dataset.dataset_id
  table_id            = "streaming_recharge_agg"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "window_start"
  }

  schema = jsonencode([
    { name = "window_start",            type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "window_end",              type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "payment_method",          type = "STRING",    mode = "REQUIRED" },
    { name = "total_transactions",      type = "INTEGER",   mode = "NULLABLE" },
    { name = "successful_transactions", type = "INTEGER",   mode = "NULLABLE" },
    { name = "failed_transactions",     type = "INTEGER",   mode = "NULLABLE" },
    { name = "total_revenue",           type = "FLOAT",     mode = "NULLABLE" },
    { name = "computed_ts",             type = "TIMESTAMP", mode = "NULLABLE" },
  ])

  depends_on = [google_bigquery_dataset.streaming_dataset]
}