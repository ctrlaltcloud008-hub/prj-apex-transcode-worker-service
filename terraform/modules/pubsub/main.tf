locals {
  default_labels = {
    team        = "apex"
    environment = var.environment
    managed_by  = "terraform"
  }
}

# Shared transcode topics are provisioned by prj-apex-infrastructure.
data "google_pubsub_topic" "job_requested" {
  project = var.project_id
  name    = "transcode.job.requested"
}

data "google_pubsub_topic" "job_requested_priority" {
  project = var.project_id
  name    = "transcode.job.requested.priority"
}

data "google_pubsub_topic" "job_completed" {
  project = var.project_id
  name    = "transcode.job.completed"
}

# Shared pipeline DLQ owned by prj-apex-ingestion-service.
data "google_pubsub_topic" "dlq" {
  project = var.project_id
  name    = "video.dlq"
}

# Standard work subscription. The ack deadline is the initial lease only — the
# worker extends it throughout multi-hour encodes via the client library.
resource "google_pubsub_subscription" "worker" {
  project = var.project_id
  name    = "sub-transcode-worker"
  topic   = data.google_pubsub_topic.job_requested.id

  ack_deadline_seconds       = var.ack_deadline_seconds
  message_retention_duration = var.message_retention_duration
  retain_acked_messages      = false

  retry_policy {
    minimum_backoff = var.retry_minimum_backoff
    maximum_backoff = var.retry_maximum_backoff
  }

  dead_letter_policy {
    dead_letter_topic     = data.google_pubsub_topic.dlq.id
    max_delivery_attempts = var.dlq_max_delivery_attempts
  }

  labels = local.default_labels
}

# Premium-tier priority subscription; dedicated priority worker pools pull this.
resource "google_pubsub_subscription" "worker_priority" {
  project = var.project_id
  name    = "sub-transcode-worker-priority"
  topic   = data.google_pubsub_topic.job_requested_priority.id

  ack_deadline_seconds       = var.ack_deadline_seconds
  message_retention_duration = var.message_retention_duration
  retain_acked_messages      = false

  retry_policy {
    minimum_backoff = var.retry_minimum_backoff
    maximum_backoff = var.retry_maximum_backoff
  }

  dead_letter_policy {
    dead_letter_topic     = data.google_pubsub_topic.dlq.id
    max_delivery_attempts = var.dlq_max_delivery_attempts
  }

  labels = local.default_labels
}
