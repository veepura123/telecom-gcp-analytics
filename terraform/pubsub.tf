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