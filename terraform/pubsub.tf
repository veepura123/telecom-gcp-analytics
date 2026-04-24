resource "google_pubsub_topic" "usage_events" {
  name = "telecom-usage-events"
}

resource "google_pubsub_topic" "sms_events" {
  name = "telecom-sms-events"
}

resource "google_pubsub_topic" "recharge_events" {
  name = "telecom-recharge-events"
}