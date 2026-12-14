variable "project_id" {
  description = "Your Google Cloud project id"
  type        = string
}

variable "region" {
  description = "Region for Pub/Sub, Dataflow, Cloud Run (asia-south1 = Mumbai)"
  type        = string
  default     = "asia-south1"
}

variable "bq_location" {
  description = "BigQuery dataset location"
  type        = string
  default     = "asia-south1"
}

variable "poller_image" {
  description = "Container image for the poller (built with `make build-poller`)"
  type        = string
}

variable "pause_poller" {
  description = "Set true to stop polling GitHub without destroying anything"
  type        = bool
  default     = false
}

variable "partition_expiration_days" {
  description = "Delete table partitions older than this, to keep storage free"
  type        = number
  default     = 30
}

variable "alert_email" {
  description = "Where pipeline-health alerts go (empty = no notifications)"
  type        = string
  default     = ""
}
