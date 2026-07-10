# Apply order: prj-apex-ingestion-service (owns video.dlq) and
# prj-apex-infrastructure (owns the shared transcode topics) must be applied
# before this repo; their topics are referenced via data lookups.
module "pubsub" {
  source         = "../../modules/pubsub"
  project_id     = var.project_id
  project_region = var.project_region
  environment    = var.environment
}
