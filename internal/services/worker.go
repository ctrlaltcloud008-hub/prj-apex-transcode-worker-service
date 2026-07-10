package services

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/ctrlaltcloud008-hub/prj-apex-core-modules/pkg/apperror"
	"github.com/ctrlaltcloud008-hub/prj-apex-core-modules/pkg/logger"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/config"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/ffmpeg"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/gcs"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/models"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/store"
)

const (
	heartbeatInterval = 60 * time.Second
	segmentPollPeriod = 2 * time.Second
	releaseTimeout    = 25 * time.Second
	renditionManifest = "rendition.m3u8"
	initSegmentName   = "init.mp4"
	segmentFilePrefix = "seg_"
	segmentFileSuffix = ".m4s"
)

type Worker struct {
	logger   *logger.Logger
	spanner  *spanner.Client
	gcs      *gcs.Client
	cfg      *config.WorkerConfig
	workerID string
}

func NewWorker(
	log *logger.Logger,
	spannerClient *spanner.Client,
	gcsClient *gcs.Client,
	cfg *config.WorkerConfig,
	workerID string,
) *Worker {
	return &Worker{
		logger:   log,
		spanner:  spannerClient,
		gcs:      gcsClient,
		cfg:      cfg,
		workerID: workerID,
	}
}

// ProcessJob executes a single transcode job from a Pub/Sub message payload.
// Returns nil for cases that should be acked (success, duplicate, ownership
// lost, permanent failure published). Returns a transient error for cases that
// should be nacked (Spanner/GCS errors, preemption) — in those cases the job
// row is reset to PENDING first so the redelivery can re-claim immediately.
func (w *Worker) ProcessJob(ctx context.Context, requestID string, payload *models.TranscodeJobRequestedPayload) error {
	log := w.logger.WithSpanContext(ctx)

	// Reject jobs that have exceeded the retry budget.
	if payload.Attempt > w.cfg.MaxRenditionAttempts() {
		log.Warn(ctx, "worker.max_retries_exceeded", "attempt exceeds max, publishing failed event",
			slog.String("request_id", requestID),
			slog.String("video_id", payload.VideoID),
			slog.String("rendition_name", payload.RenditionName),
			slog.Int64("attempt", payload.Attempt),
			slog.Int64("max_attempts", w.cfg.MaxRenditionAttempts()),
			slog.String("outcome", "skipped"),
			slog.Bool("audit", true),
		)
		return store.PublishJobFailedEvent(ctx, w.spanner,
			payload.VideoID, payload.RenditionName, payload.Attempt,
			w.workerID, "max rendition attempts exceeded",
			w.cfg.CompletionTopic(),
		)
	}

	srcBucket, srcObject, err := parseGCSURI(payload.SourceGCSURI)
	if err != nil {
		// A work item without a usable source URI can never succeed — emit a
		// FAILED completion so the orchestrator owns the retry/failure decision.
		log.Error(ctx, "worker.bad_source_uri", "work item has invalid source GCS URI, publishing failed event",
			slog.String("request_id", requestID),
			slog.String("video_id", payload.VideoID),
			slog.String("rendition_name", payload.RenditionName),
			slog.String("source_gcs_uri", payload.SourceGCSURI),
			slog.String("error", err.Error()),
			slog.Bool("audit", true),
		)
		return store.PublishJobFailedEvent(ctx, w.spanner,
			payload.VideoID, payload.RenditionName, payload.Attempt,
			w.workerID, fmt.Sprintf("invalid source gcs uri: %v", err),
			w.cfg.CompletionTopic(),
		)
	}

	outBucket, outPrefix, err := parseGCSURI(payload.OutputGCSPrefix)
	if err != nil {
		return store.PublishJobFailedEvent(ctx, w.spanner,
			payload.VideoID, payload.RenditionName, payload.Attempt,
			w.workerID, fmt.Sprintf("invalid output gcs prefix: %v", err),
			w.cfg.CompletionTopic(),
		)
	}

	// Claim the job. Allows re-claim by this worker (redelivery after a
	// transient nack) and takeover of stale-heartbeat rows from dead workers.
	claimed, err := store.MarkJobProcessing(ctx, w.spanner,
		payload.VideoID, payload.RenditionName, payload.Attempt, w.workerID,
		w.cfg.ClaimTakeoverMinutes())
	if err != nil {
		return fmt.Errorf("mark job processing: %w", err)
	}
	if !claimed {
		log.Info(ctx, "worker.not_claimed", "job owned by another live worker, skipping",
			slog.String("request_id", requestID),
			slog.String("video_id", payload.VideoID),
			slog.String("rendition_name", payload.RenditionName),
			slog.Int64("attempt", payload.Attempt),
			slog.String("outcome", "skipped"),
			slog.Bool("audit", false),
		)
		return nil
	}

	log.Info(ctx, "worker.encode_start", "starting encode",
		slog.String("request_id", requestID),
		slog.String("video_id", payload.VideoID),
		slog.String("rendition_name", payload.RenditionName),
		slog.Int64("attempt", payload.Attempt),
		slog.String("worker_id", w.workerID),
		slog.Bool("audit", true),
	)

	// encodeCtx is cancelled on SIGTERM (parent ctx) or on ownership loss
	// detected by the heartbeat loop.
	encodeCtx, cancelEncode := context.WithCancel(ctx)
	defer cancelEncode()

	var ownershipLost atomic.Bool
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		w.heartbeatLoop(encodeCtx, payload, &ownershipLost, cancelEncode)
	}()

	// Create temp directory for HLS segments. FFmpeg writes segments here; the
	// uploader streams completed segments to GCS while the encode is running.
	tmpDir, err := os.MkdirTemp("", fmt.Sprintf("transcode-%s-%s-*", payload.VideoID, payload.RenditionName))
	if err != nil {
		w.releaseJob(payload)
		return fmt.Errorf("create temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	// Stream source from GCS directly into FFmpeg stdin.
	srcReader, err := w.gcs.NewReader(encodeCtx, srcBucket, srcObject)
	if err != nil {
		w.releaseJob(payload)
		return fmt.Errorf("open source gcs reader: %w", err)
	}
	defer srcReader.Close()

	// Upload completed segments as FFmpeg produces them. Nothing waits for the
	// full encode: durable progress for long encodes and bounded local disk.
	uploader := newSegmentUploader(w.gcs, w.logger, tmpDir, outBucket, outPrefix)
	uploaderDone := make(chan struct{})
	go func() {
		defer close(uploaderDone)
		uploader.run(encodeCtx, cancelEncode)
	}()

	encodeErr := ffmpeg.Encode(encodeCtx, w.cfg.FFmpegPath(), srcReader, tmpDir, &payload.RenditionSpec, w.cfg.SegmentDuration())

	cancelEncode()
	<-uploaderDone
	<-heartbeatDone

	if ownershipLost.Load() {
		// The stall sweep reassigned this job (heartbeat write found 0 rows).
		// The new attempt writes to its own attempt-scoped prefix; delete ours.
		log.Warn(ctx, "worker.ownership_lost", "job taken over mid-encode, abandoning",
			slog.String("request_id", requestID),
			slog.String("video_id", payload.VideoID),
			slog.String("rendition_name", payload.RenditionName),
			slog.Int64("attempt", payload.Attempt),
			slog.Bool("audit", true),
		)
		w.cleanupPartialSegments(payload.OutputGCSPrefix)
		return nil
	}

	if uploadErr := uploader.err(); uploadErr != nil {
		w.cleanupPartialSegments(payload.OutputGCSPrefix)
		w.releaseJob(payload)
		return fmt.Errorf("stream segments: %w", uploadErr)
	}

	// Context cancellation means spot preemption (SIGTERM). Clean up segments
	// already uploaded, release the claim, and nack so the message redelivers.
	if errors.Is(encodeErr, context.Canceled) || errors.Is(encodeErr, context.DeadlineExceeded) {
		log.Warn(ctx, "worker.preempted", "encode interrupted by SIGTERM, cleaning up partial output",
			slog.String("request_id", requestID),
			slog.String("video_id", payload.VideoID),
			slog.String("rendition_name", payload.RenditionName),
			slog.String("output_prefix", payload.OutputGCSPrefix),
			slog.Bool("audit", true),
		)
		w.cleanupPartialSegments(payload.OutputGCSPrefix)
		w.releaseJob(payload)
		return encodeErr
	}

	if encodeErr != nil {
		errType := apperror.Classify(encodeErr)

		if errType == apperror.Permanent {
			// Unrecoverable encode error (bad video). Publish FAILED so the orchestrator
			// can handle the retry/failure logic, then ack.
			log.Error(ctx, "worker.encode_permanent_failure", "permanent encode error, publishing failed event",
				slog.String("request_id", requestID),
				slog.String("video_id", payload.VideoID),
				slog.String("rendition_name", payload.RenditionName),
				slog.Int64("attempt", payload.Attempt),
				slog.String("error", encodeErr.Error()),
				slog.String("outcome", "failure"),
				slog.Bool("audit", true),
			)
			w.cleanupPartialSegments(payload.OutputGCSPrefix)
			return store.PublishJobFailedEvent(ctx, w.spanner,
				payload.VideoID, payload.RenditionName, payload.Attempt,
				w.workerID, encodeErr.Error(),
				w.cfg.CompletionTopic(),
			)
		}

		// Transient encode error — release the claim and nack for retry.
		w.cleanupPartialSegments(payload.OutputGCSPrefix)
		w.releaseJob(payload)
		return fmt.Errorf("encode: %w", encodeErr)
	}

	// Final pass: the last segment, init.mp4, and rendition.m3u8.
	if err := uploader.uploadRemaining(ctx); err != nil {
		w.cleanupPartialSegments(payload.OutputGCSPrefix)
		w.releaseJob(payload)
		return fmt.Errorf("upload final segments: %w", err)
	}

	// Publish the completion event via the outbox (ownership re-verified in the
	// same transaction) so the orchestrator can mark the rendition COMPLETED.
	published, err := store.PublishJobCompletionEvent(ctx, w.spanner,
		payload.VideoID, payload.RenditionName, payload.Attempt,
		w.workerID, payload.OutputGCSPrefix,
		w.cfg.CompletionTopic(),
	)
	if err != nil {
		w.releaseJob(payload)
		return fmt.Errorf("publish completion: %w", err)
	}
	if !published {
		log.Warn(ctx, "worker.completion_superseded", "ownership lost before completion publish, discarding output",
			slog.String("request_id", requestID),
			slog.String("video_id", payload.VideoID),
			slog.String("rendition_name", payload.RenditionName),
			slog.Int64("attempt", payload.Attempt),
			slog.Bool("audit", true),
		)
		w.cleanupPartialSegments(payload.OutputGCSPrefix)
		return nil
	}

	log.Info(ctx, "worker.encode_complete", "encode completed successfully",
		slog.String("request_id", requestID),
		slog.String("video_id", payload.VideoID),
		slog.String("rendition_name", payload.RenditionName),
		slog.Int64("attempt", payload.Attempt),
		slog.String("output_prefix", payload.OutputGCSPrefix),
		slog.String("outcome", "success"),
		slog.Bool("audit", true),
	)

	return nil
}

// heartbeatLoop refreshes the job's heartbeat until ctx is cancelled. When the
// conditional heartbeat reports the row no longer belongs to this worker, the
// encode is cancelled and ownershipLost is set so ProcessJob abandons the job.
func (w *Worker) heartbeatLoop(ctx context.Context, payload *models.TranscodeJobRequestedPayload, ownershipLost *atomic.Bool, cancelEncode context.CancelFunc) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			owned, err := store.WriteHeartbeat(ctx, w.spanner,
				payload.VideoID, payload.RenditionName, payload.Attempt, w.workerID)
			if err != nil {
				w.logger.WithSpanContext(ctx).Warn(ctx, "worker.heartbeat_failed", "heartbeat write failed",
					slog.String("video_id", payload.VideoID),
					slog.String("rendition_name", payload.RenditionName),
					slog.String("error", err.Error()),
					slog.Bool("audit", false),
				)
				continue
			}
			if !owned {
				ownershipLost.Store(true)
				cancelEncode()
				return
			}
		}
	}
}

// releaseJob resets the claimed row to PENDING (best-effort, conditional on
// ownership) so the redelivered message re-claims instantly instead of waiting
// out the stall sweep. Uses a background context: the caller's context may
// already be cancelled (preemption).
func (w *Worker) releaseJob(payload *models.TranscodeJobRequestedPayload) {
	releaseCtx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()

	if err := store.ResetJobToPending(releaseCtx, w.spanner,
		payload.VideoID, payload.RenditionName, payload.Attempt, w.workerID); err != nil {
		w.logger.WithSpanContext(releaseCtx).Warn(releaseCtx,
			"worker.release_failed", "failed to reset job to PENDING; stall sweep will recover it",
			slog.String("video_id", payload.VideoID),
			slog.String("rendition_name", payload.RenditionName),
			slog.Int64("attempt", payload.Attempt),
			slog.String("error", err.Error()),
			slog.Bool("audit", false),
		)
	}
}

// cleanupPartialSegments deletes any GCS objects already uploaded under outputGCSPrefix.
// Uses a background context because the service context may already be cancelled.
func (w *Worker) cleanupPartialSegments(outputGCSPrefix string) {
	bucket, prefix, err := parseGCSURI(outputGCSPrefix)
	if err != nil {
		w.logger.WithSpanContext(context.Background()).Warn(context.Background(),
			"worker.cleanup_parse_error", "failed to parse output URI for cleanup",
			slog.String("output_prefix", outputGCSPrefix),
			slog.String("error", err.Error()),
			slog.Bool("audit", false),
		)
		return
	}

	cleanupCtx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()

	if err := w.gcs.DeleteWithPrefix(cleanupCtx, bucket, prefix+"/"); err != nil {
		w.logger.WithSpanContext(context.Background()).Warn(context.Background(),
			"worker.cleanup_failed", "failed to delete partial segments",
			slog.String("bucket", bucket),
			slog.String("prefix", prefix),
			slog.String("error", err.Error()),
			slog.Bool("audit", false),
		)
	}
}

// segmentUploader streams completed HLS segments to GCS while FFmpeg is still
// encoding. A seg_NNNN.m4s file is considered final once a higher-numbered
// segment exists. Uploaded segments are deleted locally to bound disk usage.
// init.mp4 and rendition.m3u8 are only uploaded by uploadRemaining, after the
// encode finishes (FFmpeg rewrites the manifest as segments are added).
type segmentUploader struct {
	gcs      *gcs.Client
	logger   *logger.Logger
	tmpDir   string
	bucket   string
	prefix   string
	uploaded map[string]bool
	firstErr error
}

func newSegmentUploader(gcsClient *gcs.Client, log *logger.Logger, tmpDir, bucket, prefix string) *segmentUploader {
	return &segmentUploader{
		gcs:      gcsClient,
		logger:   log,
		tmpDir:   tmpDir,
		bucket:   bucket,
		prefix:   prefix,
		uploaded: make(map[string]bool),
	}
}

// run polls the temp directory until ctx is cancelled (encode finished or
// aborted). On upload failure it records the error and cancels the encode —
// there is no point burning CPU when output can't be persisted.
func (u *segmentUploader) run(ctx context.Context, cancelEncode context.CancelFunc) {
	ticker := time.NewTicker(segmentPollPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := u.uploadFinalizedSegments(ctx); err != nil {
				if ctx.Err() != nil {
					return
				}
				u.firstErr = err
				cancelEncode()
				return
			}
		}
	}
}

// err returns the first upload failure observed by run. Only valid after run
// has returned (ProcessJob waits on the uploader's done channel).
func (u *segmentUploader) err() error {
	return u.firstErr
}

// uploadFinalizedSegments uploads every seg_*.m4s except the highest-numbered
// one, which FFmpeg may still be writing.
func (u *segmentUploader) uploadFinalizedSegments(ctx context.Context) error {
	segments, err := u.listSegments()
	if err != nil {
		return err
	}
	if len(segments) <= 1 {
		return nil
	}

	for _, name := range segments[:len(segments)-1] {
		if err := u.uploadAndRemove(ctx, name); err != nil {
			return err
		}
	}
	return nil
}

// uploadRemaining uploads everything left in the temp directory: the final
// segment, init.mp4, and rendition.m3u8. Called once after a successful encode.
func (u *segmentUploader) uploadRemaining(ctx context.Context) error {
	entries, err := os.ReadDir(u.tmpDir)
	if err != nil {
		return fmt.Errorf("read tmpdir: %w", err)
	}

	for _, entry := range entries {
		if entry.IsDir() || u.uploaded[entry.Name()] {
			continue
		}
		if err := u.uploadAndRemove(ctx, entry.Name()); err != nil {
			return err
		}
	}
	return nil
}

func (u *segmentUploader) uploadAndRemove(ctx context.Context, name string) error {
	if u.uploaded[name] {
		return nil
	}

	localPath := filepath.Join(u.tmpDir, name)
	if err := u.gcs.UploadFile(ctx, u.bucket, u.prefix+"/"+name, localPath); err != nil {
		return fmt.Errorf("upload %s: %w", name, err)
	}
	u.uploaded[name] = true

	// Free local disk for segments; init/manifest are tiny and kept for safety.
	if strings.HasPrefix(name, segmentFilePrefix) {
		if err := os.Remove(localPath); err != nil {
			u.logger.WithSpanContext(ctx).Warn(ctx, "worker.segment_remove_failed", "failed to remove uploaded segment",
				slog.String("segment", name),
				slog.String("error", err.Error()),
				slog.Bool("audit", false),
			)
		}
	}
	return nil
}

// listSegments returns not-yet-uploaded segment file names in ascending order.
func (u *segmentUploader) listSegments() ([]string, error) {
	entries, err := os.ReadDir(u.tmpDir)
	if err != nil {
		return nil, fmt.Errorf("read tmpdir: %w", err)
	}

	var segments []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || u.uploaded[name] {
			continue
		}
		if strings.HasPrefix(name, segmentFilePrefix) && strings.HasSuffix(name, segmentFileSuffix) {
			segments = append(segments, name)
		}
	}
	sort.Strings(segments)
	return segments, nil
}

// parseGCSURI parses "gs://bucket/path/to/object" into (bucket, object).
func parseGCSURI(uri string) (bucket, object string, err error) {
	if !strings.HasPrefix(uri, "gs://") {
		return "", "", fmt.Errorf("invalid gcs URI (must start with gs://): %s", uri)
	}
	trimmed := strings.TrimPrefix(uri, "gs://")
	idx := strings.IndexByte(trimmed, '/')
	if idx < 0 {
		return trimmed, "", nil
	}
	return trimmed[:idx], trimmed[idx+1:], nil
}
