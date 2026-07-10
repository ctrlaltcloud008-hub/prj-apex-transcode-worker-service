# Temporary Cloud Run deployment for the pull-based transcode worker.
#
# This is deliberately a fixed, continuously billed instance: the worker pulls
# Pub/Sub messages in the background and therefore needs CPU even when it is not
# serving an HTTP request. The long-term target remains a GKE worker pool.

# --- Variables ---

project_id := "apex-494315"
region     := "asia-south1"
registry   := "asia-south1-docker.pkg.dev"
repo       := "prj-apex-artifact-registry"
service    := "transcode-worker"
sa         := "ci-cd-98@apex-494315.iam.gserviceaccount.com"
image      := registry + "/" + project_id + "/" + repo + "/" + service
git_sha    := `git rev-parse --short HEAD`

spanner_db           := "projects/apex-494315/instances/apex-spanner-instance/databases/apex-database"
subscription         := "projects/apex-494315/subscriptions/sub-transcode-worker"
priority_subscription := "projects/apex-494315/subscriptions/sub-transcode-worker-priority"
completion_topic     := "projects/apex-494315/topics/transcode.job.completed"
output_bucket        := "prj-apex-trancoded-data"

# --- Build & Push ---

docker-auth:
  gcloud auth configure-docker {{registry}}

build:
  docker buildx build --platform=linux/amd64 --load \
    -t prj-apex-transcode-worker-service \
    .

push:
  docker buildx build --platform=linux/amd64 --push \
    -t {{image}}:{{git_sha}} \
    -t {{image}}:latest \
    .

# --- Cloud Run Deploy (temporary -- migrate to GKE later) ---

deploy: push
  gcloud run deploy {{service}} \
    --project={{project_id}} \
    --image={{image}}:{{git_sha}} \
    --region={{region}} \
    --platform=managed \
    --execution-environment=gen2 \
    --no-allow-unauthenticated \
    --service-account={{sa}} \
    --cpu=2 \
    --memory=4Gi \
    --concurrency=1 \
    --scaling=1 \
    --no-cpu-throttling \
    --clear-secrets \
    --set-env-vars="APP_ENV=development,SERVICE={{service}},REGION={{region}},PROJECT_ID={{project_id}},SPANNER_DATABASE={{spanner_db}},SUBSCRIPTION={{subscription}},PRIORITY_SUBSCRIPTION={{priority_subscription}},COMPLETION_TOPIC={{completion_topic}},OUTPUT_GCS_BUCKET={{output_bucket}},MAX_RENDITION_ATTEMPTS=3,FFMPEG_PATH=ffmpeg,SEGMENT_DURATION=6,CLAIM_TAKEOVER_MINUTES=15,OTEL_RESOURCE_ATTRIBUTES=gcp.project_id={{project_id}},OTEL_EXPORTER_OTLP_ENDPOINT=https://telemetry.googleapis.com,GOOGLE_CLOUD_QUOTA_PROJECT={{project_id}}"

# --- Code Quality ---

fmt:
  go fmt ./...

vet:
  go vet ./...

test:
  go test ./... -v
