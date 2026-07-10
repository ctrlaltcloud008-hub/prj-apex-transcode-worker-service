package store

import (
	"context"
	"fmt"

	"cloud.google.com/go/spanner"
	"github.com/ctrlaltcloud008-hub/prj-apex-core-modules/pkg/outbox"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/models"
	"google.golang.org/api/iterator"
)

// MarkJobProcessing claims a transcode_jobs row for this worker. The claim
// succeeds when the row is PENDING, or when it is PROCESSING for the same
// attempt and either (a) this worker already owns it (redelivery after a
// transient nack) or (b) the previous owner's heartbeat is stale (takeover
// from a dead/preempted worker). Returns false if another live worker owns it.
func MarkJobProcessing(
	ctx context.Context,
	spannerClient *spanner.Client,
	videoID, renditionName string,
	attempt int64,
	workerID string,
	takeoverStaleMinutes int64,
) (bool, error) {
	var claimed bool

	_, err := spannerClient.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		claimed = false

		rowCount, err := txn.Update(ctx, spanner.Statement{
			SQL: `UPDATE transcode_jobs
				SET status = 'PROCESSING',
				    worker_id = @workerID,
				    started_at = PENDING_COMMIT_TIMESTAMP(),
				    last_heartbeat_at = CURRENT_TIMESTAMP(),
				    updated_at = PENDING_COMMIT_TIMESTAMP()
				WHERE video_id = @vid
				  AND rendition_name = @rend
				  AND attempt = @attempt
				  AND (status = 'PENDING'
				       OR (status = 'PROCESSING'
				           AND (worker_id = @workerID
				                OR last_heartbeat_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @staleMin MINUTE))))`,
			Params: map[string]any{
				"vid":      videoID,
				"rend":     renditionName,
				"attempt":  attempt,
				"workerID": workerID,
				"staleMin": takeoverStaleMinutes,
			},
		})
		if err != nil {
			return fmt.Errorf("mark processing: %w", err)
		}

		claimed = rowCount > 0
		return nil
	})

	return claimed, err
}

// ResetJobToPending releases a job this worker claimed but could not finish
// (transient failure, spot preemption). Conditional on ownership so a job
// already taken over by another worker is left untouched. Resetting to PENDING
// lets the redelivered message re-claim immediately instead of waiting for the
// orchestrator's stall sweep.
func ResetJobToPending(
	ctx context.Context,
	spannerClient *spanner.Client,
	videoID, renditionName string,
	attempt int64,
	workerID string,
) error {
	_, err := spannerClient.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		_, err := txn.Update(ctx, spanner.Statement{
			SQL: `UPDATE transcode_jobs
				SET status = 'PENDING',
				    updated_at = PENDING_COMMIT_TIMESTAMP()
				WHERE video_id = @vid
				  AND rendition_name = @rend
				  AND attempt = @attempt
				  AND status = 'PROCESSING'
				  AND worker_id = @workerID`,
			Params: map[string]any{
				"vid":      videoID,
				"rend":     renditionName,
				"attempt":  attempt,
				"workerID": workerID,
			},
		})
		if err != nil {
			return fmt.Errorf("reset job to pending: %w", err)
		}
		return nil
	})
	return err
}

// WriteHeartbeat refreshes last_heartbeat_at for a job this worker owns.
// Returns owned=false when the row no longer matches (the stall sweep or
// another worker took the job over) — the caller must abandon the encode.
// The update is conditional on attempt/status/worker_id so a zombie worker can
// never resurrect a reassigned job or clobber the attempt counter.
func WriteHeartbeat(
	ctx context.Context,
	spannerClient *spanner.Client,
	videoID, renditionName string,
	attempt int64,
	workerID string,
) (owned bool, err error) {
	_, err = spannerClient.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		owned = false

		rowCount, err := txn.Update(ctx, spanner.Statement{
			SQL: `UPDATE transcode_jobs
				SET last_heartbeat_at = CURRENT_TIMESTAMP()
				WHERE video_id = @vid
				  AND rendition_name = @rend
				  AND attempt = @attempt
				  AND status = 'PROCESSING'
				  AND worker_id = @workerID`,
			Params: map[string]any{
				"vid":      videoID,
				"rend":     renditionName,
				"attempt":  attempt,
				"workerID": workerID,
			},
		})
		if err != nil {
			return fmt.Errorf("write heartbeat: %w", err)
		}

		owned = rowCount > 0
		return nil
	})
	return owned, err
}

// PublishJobCompletionEvent writes a transcode.job.completed outbox entry for a
// successful encode, but only if this worker still owns the PROCESSING row —
// a superseded worker (job taken over after a stale heartbeat) must not emit a
// stale completion pointing at its own output prefix.
// Returns published=false when ownership was lost.
func PublishJobCompletionEvent(
	ctx context.Context,
	spannerClient *spanner.Client,
	videoID, renditionName string,
	attempt int64,
	workerID, outputGCSPrefix, completionTopic string,
) (published bool, err error) {
	_, err = spannerClient.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		published = false

		iter := txn.Query(ctx, spanner.Statement{
			SQL: `SELECT 1 FROM transcode_jobs
				WHERE video_id = @vid
				  AND rendition_name = @rend
				  AND attempt = @attempt
				  AND status = 'PROCESSING'
				  AND worker_id = @workerID`,
			Params: map[string]any{
				"vid":      videoID,
				"rend":     renditionName,
				"attempt":  attempt,
				"workerID": workerID,
			},
		})
		defer iter.Stop()

		if _, err := iter.Next(); err == iterator.Done {
			// Ownership lost — do not publish.
			return nil
		} else if err != nil {
			return fmt.Errorf("verify job ownership: %w", err)
		}

		if err := outbox.Write(ctx, txn, []outbox.Entry{
			{
				VideoID: videoID,
				Topic:   completionTopic,
				Payload: models.TranscodeJobCompletedPayload{
					VideoID:         videoID,
					RenditionName:   renditionName,
					Attempt:         attempt,
					Status:          "COMPLETED",
					WorkerID:        workerID,
					OutputGCSPrefix: outputGCSPrefix,
				},
			},
		}); err != nil {
			return err
		}

		published = true
		return nil
	})
	return published, err
}

// PublishJobFailedEvent writes a transcode.job.completed outbox entry with status FAILED.
// Used when max retries are exceeded or the encode produces an unrecoverable error.
func PublishJobFailedEvent(
	ctx context.Context,
	spannerClient *spanner.Client,
	videoID, renditionName string,
	attempt int64,
	workerID, errorMsg, completionTopic string,
) error {
	_, err := spannerClient.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		return outbox.Write(ctx, txn, []outbox.Entry{
			{
				VideoID: videoID,
				Topic:   completionTopic,
				Payload: models.TranscodeJobCompletedPayload{
					VideoID:       videoID,
					RenditionName: renditionName,
					Attempt:       attempt,
					Status:        "FAILED",
					WorkerID:      workerID,
					ErrorMessage:  errorMsg,
				},
			},
		})
	})
	return err
}
