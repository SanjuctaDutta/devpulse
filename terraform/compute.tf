# The poller runs as a Cloud Run job for 9 minutes; Cloud Scheduler starts it
# every 10 minutes. Restarts can resend an event — the pipeline dedupes it.

resource "google_cloud_run_v2_job" "poller" {
  name                = "devpulse-poller"
  location            = var.region
  deletion_protection = false
  depends_on          = [google_project_service.apis]

  template {
    template {
      service_account = google_service_account.poller.email
      timeout         = "600s"
      max_retries     = 0

      containers {
        image = var.poller_image

        env {
          name  = "PROJECT_ID"
          value = var.project_id
        }
        env {
          name = "GITHUB_TOKEN"
          value_source {
            secret_key_ref {
              secret  = data.google_secret_manager_secret.github_token.secret_id
              version = "latest"
            }
          }
        }
        resources {
          limits = { cpu = "1", memory = "512Mi" }
        }
      }
    }
  }
}

resource "google_cloud_scheduler_job" "poller_every_10_min" {
  name      = "devpulse-poller-every-10-min"
  region    = var.region
  schedule  = "*/10 * * * *"
  time_zone = "Etc/UTC"
  paused    = var.pause_poller

  http_target {
    http_method = "POST"
    uri         = "https://run.googleapis.com/v2/projects/${var.project_id}/locations/${var.region}/jobs/${google_cloud_run_v2_job.poller.name}:run"
    oauth_token {
      service_account_email = google_service_account.scheduler.email
    }
  }
}
