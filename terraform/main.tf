# DevPulse infrastructure. Creates everything except the two secrets' values
# (added with `make secrets` so no key ever lands in Terraform state or Git).
#
#   cd terraform
#   cp terraform.tfvars.example terraform.tfvars   # set project_id
#   terraform init && terraform apply
#   terraform destroy                              # removes everything again

terraform {
  required_version = ">= 1.5"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 5.30"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

locals {
  apis = [
    "pubsub.googleapis.com",
    "dataflow.googleapis.com",
    "bigquery.googleapis.com",
    "run.googleapis.com",
    "cloudscheduler.googleapis.com",
    "secretmanager.googleapis.com",
    "artifactregistry.googleapis.com",
    "cloudbuild.googleapis.com",
    "cloudfunctions.googleapis.com",
    "eventarc.googleapis.com",
    "monitoring.googleapis.com",
    "compute.googleapis.com",
  ]
  tables = {
    raw_events        = { partition = "created_at", cluster = ["event_type"] }
    enriched_events   = { partition = "created_at", cluster = ["repo_name", "area"] }
    window_aggregates = { partition = "window_end", cluster = ["repo_name", "area"] }
    alerts            = { partition = "window_end", cluster = ["repo_name"] }
    dead_letter       = { partition = "failed_at", cluster = ["error_stage"] }
  }
}

resource "google_project_service" "apis" {
  for_each           = toset(local.apis)
  service            = each.value
  disable_on_destroy = false
}

# --------------------------- Secrets (values via `make secrets`) ----------- #
data "google_secret_manager_secret" "github_token" {
  secret_id  = "github-token"
  depends_on = [google_project_service.apis]
}

data "google_secret_manager_secret" "gemini_api_key" {
  secret_id  = "gemini-api-key"
  depends_on = [google_project_service.apis]
}

# --------------------------- Pub/Sub --------------------------------------- #
resource "google_pubsub_topic" "raw_events" {
  name                       = "raw-events"
  message_retention_duration = "86400s"
  depends_on                 = [google_project_service.apis]
}

resource "google_pubsub_subscription" "raw_events_dataflow" {
  name                       = "raw-events-dataflow"
  topic                      = google_pubsub_topic.raw_events.id
  ack_deadline_seconds       = 60
  message_retention_duration = "86400s"
  expiration_policy {
    ttl = "" # never expire
  }
}

resource "google_pubsub_topic" "alerts" {
  name       = "alerts"
  depends_on = [google_project_service.apis]
}

# --------------------------- BigQuery -------------------------------------- #
resource "google_bigquery_dataset" "devpulse" {
  dataset_id                 = "devpulse"
  location                   = var.bq_location
  delete_contents_on_destroy = true
  depends_on                 = [google_project_service.apis]
}

resource "google_bigquery_table" "tables" {
  for_each            = local.tables
  dataset_id          = google_bigquery_dataset.devpulse.dataset_id
  table_id            = each.key
  schema              = file("${path.module}/../sql/schemas/${each.key}.json")
  clustering          = each.value.cluster
  deletion_protection = false

  time_partitioning {
    type          = "DAY"
    field         = each.value.partition
    expiration_ms = var.partition_expiration_days * 86400000
  }
}

# --------------------------- Storage + images ------------------------------ #
resource "google_storage_bucket" "dataflow" {
  name                        = "${var.project_id}-devpulse-dataflow"
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = true
  lifecycle_rule {
    condition { age = 7 }
    action { type = "Delete" }
  }
}

resource "google_artifact_registry_repository" "images" {
  repository_id = "devpulse"
  location      = var.region
  format        = "DOCKER"
  depends_on    = [google_project_service.apis]
}
