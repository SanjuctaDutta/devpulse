output "input_subscription" {
  value = google_pubsub_subscription.raw_events_dataflow.id
}

output "alerts_topic" {
  value = google_pubsub_topic.alerts.id
}

output "dataflow_bucket" {
  value = google_storage_bucket.dataflow.name
}

output "dataflow_service_account" {
  value = google_service_account.dataflow.email
}

output "bigquery_dataset" {
  value = "${var.project_id}.${google_bigquery_dataset.devpulse.dataset_id}"
}
