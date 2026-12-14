# One service account per component, each with only the roles it needs.

resource "google_service_account" "poller" {
  account_id   = "devpulse-poller"
  display_name = "DevPulse GitHub poller (Cloud Run job)"
}

resource "google_service_account" "dataflow" {
  account_id   = "devpulse-dataflow"
  display_name = "DevPulse Dataflow workers"
}

resource "google_service_account" "scheduler" {
  account_id   = "devpulse-scheduler"
  display_name = "DevPulse Cloud Scheduler"
}

# Poller: publish raw events, read the GitHub token.
resource "google_pubsub_topic_iam_member" "poller_publish" {
  topic  = google_pubsub_topic.raw_events.name
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${google_service_account.poller.email}"
}

resource "google_secret_manager_secret_iam_member" "poller_github_token" {
  secret_id = data.google_secret_manager_secret.github_token.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.poller.email}"
}

# Dataflow: run as a worker, read the subscription, write BigQuery,
# publish alerts, read the Gemini key, use the temp bucket.
resource "google_project_iam_member" "dataflow_roles" {
  for_each = toset([
    "roles/dataflow.worker",
    "roles/bigquery.dataEditor",
    "roles/bigquery.jobUser",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.dataflow.email}"
}

resource "google_pubsub_subscription_iam_member" "dataflow_subscribe" {
  subscription = google_pubsub_subscription.raw_events_dataflow.name
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${google_service_account.dataflow.email}"
}

resource "google_pubsub_topic_iam_member" "dataflow_topic_viewer" {
  topic  = google_pubsub_topic.raw_events.name
  role   = "roles/pubsub.viewer"
  member = "serviceAccount:${google_service_account.dataflow.email}"
}

resource "google_pubsub_topic_iam_member" "dataflow_alerts_publish" {
  topic  = google_pubsub_topic.alerts.name
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${google_service_account.dataflow.email}"
}

resource "google_secret_manager_secret_iam_member" "dataflow_gemini_key" {
  secret_id = data.google_secret_manager_secret.gemini_api_key.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.dataflow.email}"
}

resource "google_storage_bucket_iam_member" "dataflow_bucket" {
  bucket = google_storage_bucket.dataflow.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.dataflow.email}"
}

# Scheduler: allowed to start the poller job.
resource "google_cloud_run_v2_job_iam_member" "scheduler_invoke" {
  name     = google_cloud_run_v2_job.poller.name
  location = var.region
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.scheduler.email}"
}
