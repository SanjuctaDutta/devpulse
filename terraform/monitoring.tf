# Two alerts on the pipeline itself (separate from the product alerts):
#  1. Messages are piling up in Pub/Sub -> the pipeline is stuck or too slow.
#  2. Dataflow is falling behind (system lag) -> results are no longer "real time".

resource "google_monitoring_notification_channel" "email" {
  count        = var.alert_email == "" ? 0 : 1
  display_name = "DevPulse owner"
  type         = "email"
  labels       = { email_address = var.alert_email }
}

locals {
  channels = [for c in google_monitoring_notification_channel.email : c.id]
}

resource "google_monitoring_alert_policy" "pubsub_backlog" {
  display_name          = "DevPulse: Pub/Sub backlog older than 10 minutes"
  combiner              = "OR"
  notification_channels = local.channels

  conditions {
    display_name = "Oldest unacked message age > 600 s"
    condition_threshold {
      filter          = "resource.type = \"pubsub_subscription\" AND resource.labels.subscription_id = \"${google_pubsub_subscription.raw_events_dataflow.name}\" AND metric.type = \"pubsub.googleapis.com/subscription/oldest_unacked_message_age\""
      comparison      = "COMPARISON_GT"
      threshold_value = 600
      duration        = "300s"
      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }
}

resource "google_monitoring_alert_policy" "dataflow_lag" {
  display_name          = "DevPulse: Dataflow system lag above 5 minutes"
  combiner              = "OR"
  notification_channels = local.channels

  conditions {
    display_name = "System lag > 300 s"
    condition_threshold {
      filter          = "resource.type = \"dataflow_job\" AND metric.type = \"dataflow.googleapis.com/job/system_lag\""
      comparison      = "COMPARISON_GT"
      threshold_value = 300
      duration        = "300s"
      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }
}
