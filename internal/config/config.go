package config

import (
	"strings"

	"github.com/ctrlaltcloud008-hub/prj-apex-core-modules/pkg/config"
	"github.com/spf13/viper"
)

type WorkerConfig struct {
	appEnv               string
	port                 string
	service              string
	region               string
	projectID            string
	spannerDB            string
	subscription         string
	prioritySubscription string
	completionTopic      string
	outputGCSBucket      string
	maxRenditionAttempts int64
	ffmpegPath           string
	segmentDuration      int
	claimTakeoverMinutes int64
}

func LoadWorkerConfig() (*WorkerConfig, error) {
	v := viper.New()
	v.SetDefault("PORT", "8080")
	v.SetDefault("APP_ENV", "local")
	v.SetDefault("SERVICE", "transcode-worker")
	v.SetDefault("REGION", "asia-south1")
	v.SetDefault("PROJECT_ID", "apex-494315")
	v.SetDefault("SPANNER_DATABASE", "projects/test-project/instances/test-instance/databases/test-database")
	v.SetDefault("SUBSCRIPTION", "projects/test-project/subscriptions/sub-transcode-worker")
	v.SetDefault("PRIORITY_SUBSCRIPTION", "projects/test-project/subscriptions/sub-transcode-worker-priority")
	v.SetDefault("COMPLETION_TOPIC", "projects/test-project/topics/transcode.job.completed")
	v.SetDefault("OUTPUT_GCS_BUCKET", "prj-apex-trancoded-data")
	v.SetDefault("MAX_RENDITION_ATTEMPTS", 3)
	v.SetDefault("FFMPEG_PATH", "ffmpeg")
	v.SetDefault("SEGMENT_DURATION", 6)
	// Minutes without a heartbeat before a PROCESSING job may be claimed by a
	// different worker. Must exceed the heartbeat interval (60s) generously.
	v.SetDefault("CLAIM_TAKEOVER_MINUTES", 15)

	if err := config.LoadConfig(v, "config"); err != nil {
		return nil, err
	}

	cfg := &WorkerConfig{
		appEnv:               v.GetString("APP_ENV"),
		port:                 normalizePort(v.GetString("PORT")),
		service:              v.GetString("SERVICE"),
		region:               v.GetString("REGION"),
		projectID:            v.GetString("PROJECT_ID"),
		spannerDB:            v.GetString("SPANNER_DATABASE"),
		subscription:         v.GetString("SUBSCRIPTION"),
		prioritySubscription: v.GetString("PRIORITY_SUBSCRIPTION"),
		completionTopic:      v.GetString("COMPLETION_TOPIC"),
		outputGCSBucket:      v.GetString("OUTPUT_GCS_BUCKET"),
		maxRenditionAttempts: v.GetInt64("MAX_RENDITION_ATTEMPTS"),
		ffmpegPath:           v.GetString("FFMPEG_PATH"),
		segmentDuration:      v.GetInt("SEGMENT_DURATION"),
		claimTakeoverMinutes: v.GetInt64("CLAIM_TAKEOVER_MINUTES"),
	}

	return cfg, nil
}

func normalizePort(port string) string {
	port = strings.TrimSpace(port)
	if port == "" {
		return ":8080"
	}
	if strings.HasPrefix(port, ":") {
		return port
	}
	return ":" + port
}

func (c *WorkerConfig) AppEnv() string               { return c.appEnv }
func (c *WorkerConfig) Port() string                 { return c.port }
func (c *WorkerConfig) Service() string              { return c.service }
func (c *WorkerConfig) Region() string               { return c.region }
func (c *WorkerConfig) ProjectID() string            { return c.projectID }
func (c *WorkerConfig) SpannerDatabase() string      { return c.spannerDB }
func (c *WorkerConfig) Subscription() string         { return c.subscription }
func (c *WorkerConfig) PrioritySubscription() string { return c.prioritySubscription }
func (c *WorkerConfig) CompletionTopic() string      { return c.completionTopic }
func (c *WorkerConfig) OutputGCSBucket() string      { return c.outputGCSBucket }
func (c *WorkerConfig) MaxRenditionAttempts() int64  { return c.maxRenditionAttempts }
func (c *WorkerConfig) FFmpegPath() string           { return c.ffmpegPath }
func (c *WorkerConfig) SegmentDuration() int         { return c.segmentDuration }
func (c *WorkerConfig) ClaimTakeoverMinutes() int64  { return c.claimTakeoverMinutes }
