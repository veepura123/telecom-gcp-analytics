resource "google_pubsub_topic" "usage_events" {
  name                       = "telecom-usage-events"
  message_retention_duration = "86400s"

  depends_on = [google_project_service.apis]
}

resource "google_pubsub_topic" "sms_events" {
  name                       = "telecom-sms-events"
  message_retention_duration = "86400s"

  depends_on = [google_project_service.apis]
}

resource "google_pubsub_topic" "recharge_events" {
  name                       = "telecom-recharge-events"
  message_retention_duration = "86400s"

  depends_on = [google_project_service.apis]
}

resource "google_pubsub_subscription" "usage_events_sub" {
  name  = "telecom-usage-events-sub"
  topic = google_pubsub_topic.usage_events.id

  message_retention_duration = "86400s"
  retain_acked_messages      = false
  ack_deadline_seconds       = 60
}

resource "google_pubsub_subscription" "sms_events_sub" {
  name  = "telecom-sms-events-sub"
  topic = google_pubsub_topic.sms_events.id

  message_retention_duration = "86400s"
  retain_acked_messages      = false
  ack_deadline_seconds       = 60
}

resource "google_pubsub_subscription" "recharge_events_sub" {
  name  = "telecom-recharge-events-sub"
  topic = google_pubsub_topic.recharge_events.id

  message_retention_duration = "86400s"
  retain_acked_messages      = false
  ack_deadline_seconds       = 60
}

# Dead-letter topic for invalid streaming recharge events
resource "google_pubsub_topic" "recharge_dead_letter" {
  name                       = "telecom-recharge-dead-letter"
  message_retention_duration = "604800s"  # 7 days

  depends_on = [google_project_service.apis]
}

resource "google_pubsub_subscription" "recharge_dead_letter_sub" {
  name  = "telecom-recharge-dead-letter-sub"
  topic = google_pubsub_topic.recharge_dead_letter.id

  message_retention_duration = "604800s"
  retain_acked_messages      = true
  ack_deadline_seconds       = 60
}

# Dead-letter topic for invalid streaming CDR events
resource "google_pubsub_topic" "cdr_dead_letter" {
  name                       = "telecom-cdr-dead-letter"
  message_retention_duration = "604800s"

  depends_on = [google_project_service.apis]
}

resource "google_pubsub_subscription" "cdr_dead_letter_sub" {
  name  = "telecom-cdr-dead-letter-sub"
  topic = google_pubsub_topic.cdr_dead_letter.id

  message_retention_duration = "604800s"
  retain_acked_messages      = true
  ack_deadline_seconds       = 60
}

# Dead-letter topic for invalid streaming SMS events
resource "google_pubsub_topic" "sms_dead_letter" {
  name                       = "telecom-sms-dead-letter"
  message_retention_duration = "604800s"

  depends_on = [google_project_service.apis]
}

resource "google_pubsub_subscription" "sms_dead_letter_sub" {
  name  = "telecom-sms-dead-letter-sub"
  topic = google_pubsub_topic.sms_dead_letter.id

  message_retention_duration = "604800s"
  retain_acked_messages      = true
  ack_deadline_seconds       = 60
}