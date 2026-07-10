output "job_completed_topic_id" {
  description = "The ID of the centrally managed transcode.job.completed topic."
  value       = data.google_pubsub_topic.job_completed.id
}

output "worker_subscription_name" {
  description = "Name of the standard work subscription."
  value       = google_pubsub_subscription.worker.name
}

output "worker_priority_subscription_name" {
  description = "Name of the premium priority work subscription."
  value       = google_pubsub_subscription.worker_priority.name
}
